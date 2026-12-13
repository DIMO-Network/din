package erase

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DIMO-Network/did-directory/pkg/control"
	"github.com/DIMO-Network/din/internal/lake"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func openTestDB(t *testing.T) *sql.DB {
	t.Helper()
	dir := t.TempDir()
	l, err := lake.Open(context.Background(), lake.Config{
		CatalogDSN: filepath.Join(dir, "meta.ducklake"),
		DataPath:   filepath.Join(dir, "data"),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	require.NoError(t, EnsureTables(context.Background(), l.DB()))
	return l.DB()
}

type fakeControl struct {
	mu    sync.Mutex
	state map[string]*control.State
	err   error
	calls int
}

func (f *fakeControl) Control(_ context.Context, did string) (*control.State, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	if s, ok := f.state[did]; ok {
		return s, nil
	}
	return &control.State{DID: did}, nil
}

func (f *fakeControl) setErr(err error) {
	f.mu.Lock()
	f.err = err
	f.mu.Unlock()
}

type dirLine struct {
	seq  int64
	json string
}

func createLine(seq int64, did string) dirLine {
	return dirLine{seq, fmt.Sprintf(`{"seq":%d,"did":%q,"cid":"c","operation":{"type":"create"},"createdAt":"2026-01-01T00:00:00Z"}`, seq, did)}
}

func tombLine(seq int64, did, mode string) dirLine {
	svc := ""
	if mode != "" {
		svc = fmt.Sprintf(`,"services":{"dimo_delete":{"type":"DimoDeleteMode","endpoint":%q}}`, mode)
	}
	return dirLine{seq, fmt.Sprintf(`{"seq":%d,"did":%q,"cid":"c","operation":{"type":"plc_tombstone"%s},"createdAt":"2026-01-01T00:00:00Z"}`, seq, did, svc)}
}

// fakeDirectory serves /export honoring after and limit, and records the
// after values it was asked for.
type fakeDirectory struct {
	mu     sync.Mutex
	lines  []dirLine
	afters []int64
	status int
}

func (d *fakeDirectory) handler(w http.ResponseWriter, r *http.Request) {
	d.mu.Lock()
	defer d.mu.Unlock()
	after, _ := strconv.ParseInt(r.URL.Query().Get("after"), 10, 64)
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	d.afters = append(d.afters, after)
	if d.status != 0 {
		http.Error(w, "boom", d.status)
		return
	}
	var head int64
	for _, l := range d.lines {
		head = max(head, l.seq)
	}
	w.Header().Set("X-Registry-Seq", strconv.FormatInt(head, 10))
	var b strings.Builder
	n := 0
	for _, l := range d.lines {
		if l.seq > after && (limit <= 0 || n < limit) {
			b.WriteString(l.json + "\n")
			n++
		}
	}
	_, _ = w.Write([]byte(b.String()))
}

func newFeed(t *testing.T, db *sql.DB, d *fakeDirectory, c ControlReader) *Feed {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(d.handler))
	t.Cleanup(srv.Close)
	return &Feed{BaseURL: srv.URL, HTTP: srv.Client(), Control: c, DB: db, PageSize: 2,
		Now: func() time.Time { return time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC) }}
}

func cursor(t *testing.T, db *sql.DB) int64 {
	t.Helper()
	c, err := readCursor(context.Background(), db)
	require.NoError(t, err)
	return c
}

func TestFeed_HardTombstoneRecorded(t *testing.T) {
	db := openTestDB(t)
	from := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	d := &fakeDirectory{lines: []dirLine{createLine(1, "did:dimo:aaaa"), tombLine(2, "did:dimo:aaaa", "hard")}}
	f := newFeed(t, db, d, &fakeControl{state: map[string]*control.State{
		"did:dimo:aaaa": {DID: "did:dimo:aaaa", Deactivated: true, HardDeleted: true, HardDeletedFrom: &from},
	}})
	added, err := f.Poll(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 1, added)
	got, err := Pending(context.Background(), db)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "did:dimo:aaaa", got[0].Subject)
	require.NotNil(t, got[0].From)
	assert.True(t, from.Equal(*got[0].From))
	assert.True(t, f.Now().Equal(got[0].ConfirmedAt))
	assert.Equal(t, int64(2), cursor(t, db))
}

func TestFeed_SoftAndUnconfirmedIgnored(t *testing.T) {
	cases := map[string]struct {
		mode  string
		state *control.State
	}{
		"soft":        {"soft", &control.State{Deactivated: true}},
		"unconfirmed": {"hard", &control.State{Deactivated: true, HardDeleted: false}},
		"plain":       {"", &control.State{Deactivated: true}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			db := openTestDB(t)
			d := &fakeDirectory{lines: []dirLine{createLine(1, "did:dimo:bbbb"), tombLine(2, "did:dimo:bbbb", tc.mode)}}
			f := newFeed(t, db, d, &fakeControl{state: map[string]*control.State{"did:dimo:bbbb": tc.state}})
			added, err := f.Poll(context.Background())
			require.NoError(t, err)
			assert.Equal(t, 0, added)
			got, err := Pending(context.Background(), db)
			require.NoError(t, err)
			assert.Empty(t, got)
			assert.Equal(t, int64(2), cursor(t, db))
		})
	}
}

func TestFeed_ControlUnavailableHoldsCursor(t *testing.T) {
	db := openTestDB(t)
	d := &fakeDirectory{lines: []dirLine{createLine(1, "did:dimo:cccc"), tombLine(2, "did:dimo:cccc", "hard")}}
	c := &fakeControl{state: map[string]*control.State{"did:dimo:cccc": {HardDeleted: true}}}
	c.setErr(errors.New("503"))
	f := newFeed(t, db, d, c)
	_, err := f.Poll(context.Background())
	require.Error(t, err)
	assert.Equal(t, int64(1), cursor(t, db))

	c.setErr(nil)
	added, err := f.Poll(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 1, added)
	assert.Equal(t, int64(2), cursor(t, db))
}

func TestFeed_GenesisFromIsNull(t *testing.T) {
	db := openTestDB(t)
	d := &fakeDirectory{lines: []dirLine{tombLine(1, "did:dimo:dddd", "hard")}}
	f := newFeed(t, db, d, &fakeControl{state: map[string]*control.State{"did:dimo:dddd": {HardDeleted: true}}})
	added, err := f.Poll(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 1, added)
	got, err := Pending(context.Background(), db)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Nil(t, got[0].From)
}

func TestFeed_ResumesFromCursor(t *testing.T) {
	db := openTestDB(t)
	d := &fakeDirectory{lines: []dirLine{createLine(1, "did:dimo:eeee"), createLine(2, "did:dimo:eeee")}}
	f := newFeed(t, db, d, &fakeControl{})
	_, err := f.Poll(context.Background())
	require.NoError(t, err)
	_, err = f.Poll(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(2), d.afters[len(d.afters)-1])
}

func TestFeed_PagesUntilHead(t *testing.T) {
	db := openTestDB(t)
	d := &fakeDirectory{}
	for i := int64(1); i <= 5; i++ {
		d.lines = append(d.lines, createLine(i, "did:dimo:ffff"))
	}
	d.lines = append(d.lines, tombLine(6, "did:dimo:gggg", "hard"))
	f := newFeed(t, db, d, &fakeControl{state: map[string]*control.State{"did:dimo:gggg": {HardDeleted: true}}})
	added, err := f.Poll(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 1, added)
	assert.Equal(t, int64(6), cursor(t, db))
}

func TestFeed_ExportErrorHoldsCursor(t *testing.T) {
	db := openTestDB(t)
	d := &fakeDirectory{lines: []dirLine{createLine(1, "did:dimo:hhhh")}, status: 500}
	f := newFeed(t, db, d, &fakeControl{})
	_, err := f.Poll(context.Background())
	require.Error(t, err)
	assert.Equal(t, int64(0), cursor(t, db))
}

func TestFeed_AlreadyRecordedKeepsProgress(t *testing.T) {
	db := openTestDB(t)
	done := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
	require.NoError(t, Save(context.Background(), db, Erasure{
		Subject: "did:dimo:iiii", ConfirmedAt: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), WALDoneAt: &done,
	}))
	d := &fakeDirectory{lines: []dirLine{tombLine(1, "did:dimo:iiii", "hard")}}
	c := &fakeControl{state: map[string]*control.State{"did:dimo:iiii": {HardDeleted: true}}}
	f := newFeed(t, db, d, c)
	added, err := f.Poll(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 0, added)
	got, err := Pending(context.Background(), db)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.NotNil(t, got[0].WALDoneAt)
	assert.True(t, done.Equal(*got[0].WALDoneAt))
}

func TestFeed_ControlLagsExportHoldsCursor(t *testing.T) {
	db := openTestDB(t)
	d := &fakeDirectory{lines: []dirLine{createLine(1, "did:dimo:jjjj"), tombLine(2, "did:dimo:jjjj", "hard")}}
	c := &fakeControl{state: map[string]*control.State{"did:dimo:jjjj": {DID: "did:dimo:jjjj", Deactivated: false}}}
	f := newFeed(t, db, d, c)
	_, err := f.Poll(context.Background())
	require.Error(t, err)
	assert.Equal(t, int64(1), cursor(t, db))

	c.mu.Lock()
	c.state["did:dimo:jjjj"] = &control.State{Deactivated: true, HardDeleted: true}
	c.mu.Unlock()
	added, err := f.Poll(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 1, added)
	assert.Equal(t, int64(2), cursor(t, db))
}
