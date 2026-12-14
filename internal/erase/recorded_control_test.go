package erase

// A contract test on recorded answers. The v2 e2e harness's move-sale run
// (v2-e2e-harness evidence/move-sale-2026-12-13.txt, steps S1 to S3, on
// did-directory da01edc and dauth 5a08c7c) recorded the directory's
// GET /<car>/control answers after two hard deletes:
//
//   - car X, sold B→C protected and hard-deleted by C (S2): the walk stops at
//     C's era, so the erasure starts at the sale, C's era start;
//   - car Y, sold A→B erasable and hard-deleted by B (S3): the walk crosses the
//     sale to the genesis era, so the erasure has no from: the whole history.
//
// testdata/move-sale-2026-12-13-control.json holds them verbatim (dq has the
// same file). The harness recorded each /control body as its eraView, which
// renames two fields and drops the did (the file's "shape" says how);
// directoryBody puts them back, so the real directory client decodes what the
// directory served. The export lines are the recorded sale operations and the
// hard tombstones the recorded deletions committed.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/DIMO-Network/did-directory/pkg/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type recordedDeletion struct {
	Car  string `json:"car"`
	Mode string `json:"mode"`
	CID  string `json:"cid"`
}

type recordedStep struct {
	Car      string           `json:"car"`
	Transfer json.RawMessage  `json:"transfer_operation"`
	Deletion recordedDeletion `json:"deletion"`
	Control  json.RawMessage  `json:"control"`
}

type recordedRun struct {
	Pins map[string]string `json:"pins"`
	S1   recordedStep      `json:"S1"`
	S2   recordedStep      `json:"S2"`
	S3   recordedStep      `json:"S3"`
}

func loadRecordedRun(t *testing.T) *recordedRun {
	t.Helper()
	raw, err := os.ReadFile("testdata/move-sale-2026-12-13-control.json")
	require.NoError(t, err)
	var run recordedRun
	require.NoError(t, json.Unmarshal(raw, &run))
	require.Equal(t, map[string]string{"did-directory": "da01edc", "dauth": "5a08c7c"}, run.Pins)
	return &run
}

// directoryBody turns a recorded eraView back into the /control body the
// directory served for car: each era's n is its number and its commitment its
// controlCommitment, and the did is the car's. Every other field, timestamps
// included, goes through as recorded.
func directoryBody(t *testing.T, car string, view json.RawMessage) []byte {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(view))
	dec.UseNumber()
	var body map[string]any
	require.NoError(t, dec.Decode(&body))
	eras, ok := body["eras"].([]any)
	require.True(t, ok, "eras")
	for _, e := range eras {
		m := e.(map[string]any)
		require.Contains(t, m, "n")
		require.Contains(t, m, "commitment")
		m["number"], m["controlCommitment"] = m["n"], m["commitment"]
		delete(m, "n")
		delete(m, "commitment")
	}
	body["did"] = car
	out, err := json.Marshal(body)
	require.NoError(t, err)
	return out
}

// exportRecord is one line of GET /export for car at seq: the recorded
// operation record (its cid and operation). exportOp is one for op.
func exportRecord(t *testing.T, seq int64, car string, record json.RawMessage) string {
	t.Helper()
	var r struct {
		CID       string          `json:"cid"`
		Operation json.RawMessage `json:"operation"`
	}
	require.NoError(t, json.Unmarshal(record, &r))
	require.NotEmpty(t, r.CID)
	var op bytes.Buffer
	require.NoError(t, json.Compact(&op, r.Operation), "the export is one record per line")
	return exportOp(seq, car, r.CID, op.String())
}

func exportOp(seq int64, car, cid, op string) string {
	return fmt.Sprintf(`{"seq":%d,"did":%q,"cid":%q,"operation":%s,"createdAt":"2026-12-14T04:43:40Z"}`, seq, car, cid, op)
}

// hardTombstone is the tombstone a recorded hard deletion committed: the
// delete marker as its only service.
func hardTombstone(t *testing.T, d recordedDeletion) string {
	t.Helper()
	require.Equal(t, "hard", d.Mode)
	return `{"type":"plc_tombstone","rotationKeys":[],"verificationMethods":{},"alsoKnownAs":[],` +
		`"services":{"dimo_delete":{"type":"DimoDeleteMode","endpoint":"hard"}}}`
}

// The feed confirms each recorded hard delete against the recorded /control,
// read through the real directory client, and records the erasure from where
// the walk stopped: C's era start on the protected chain, nothing (the whole
// history) on the erasable one.
func TestFeed_RecordedControl(t *testing.T) {
	run := loadRecordedRun(t)
	x, y := run.S2.Car, run.S3.Car
	require.Equal(t, x, run.S1.Car)
	require.Equal(t, x, run.S2.Deletion.Car)
	require.Equal(t, y, run.S3.Deletion.Car)

	lines := []string{
		exportRecord(t, 1, x, run.S1.Transfer),
		exportOp(2, x, run.S2.Deletion.CID, hardTombstone(t, run.S2.Deletion)),
		exportRecord(t, 3, y, run.S3.Transfer),
		exportOp(4, y, run.S3.Deletion.CID, hardTombstone(t, run.S3.Deletion)),
	}
	controls := map[string][]byte{
		"/" + x + "/control": directoryBody(t, x, run.S2.Control),
		"/" + y + "/control": directoryBody(t, y, run.S3.Control),
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.NotFound(w, r)
			return
		}
		if body, ok := controls[r.URL.Path]; ok {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(body)
			return
		}
		if r.URL.Path != "/export" {
			http.NotFound(w, r)
			return
		}
		after, _ := strconv.ParseInt(r.URL.Query().Get("after"), 10, 64)
		w.Header().Set("X-Registry-Seq", strconv.Itoa(len(lines)))
		var b strings.Builder
		for i, l := range lines {
			if int64(i+1) > after {
				b.WriteString(l + "\n")
			}
		}
		_, _ = w.Write([]byte(b.String()))
	}))
	t.Cleanup(srv.Close)

	db := openTestDB(t)
	f := &Feed{BaseURL: srv.URL, HTTP: srv.Client(), Control: client.New(srv.URL), DB: db,
		Now: func() time.Time { return time.Date(2026, 12, 14, 4, 44, 10, 0, time.UTC) }}
	added, err := f.Poll(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 2, added)
	assert.Equal(t, int64(len(lines)), cursor(t, db))

	got, err := Pending(context.Background(), db)
	require.NoError(t, err)
	from := map[string]*time.Time{}
	for _, e := range got {
		from[e.Subject] = e.From
	}
	require.Len(t, from, 2)

	sale := time.Date(2026, 12, 14, 4, 42, 40, 0, time.UTC)
	require.Contains(t, from, x)
	require.NotNil(t, from[x], "protected chain: the erasure starts at C's era")
	assert.True(t, sale.Equal(*from[x]), "from %s, want the sale %s", from[x], sale)

	require.Contains(t, from, y)
	assert.Nil(t, from[y], "erasable chain: the walk reached the genesis era, the whole history")
}
