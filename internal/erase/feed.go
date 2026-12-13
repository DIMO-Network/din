package erase

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/DIMO-Network/did-directory/pkg/control"
)

// ControlReader confirms a hard delete against the directory. It is
// client.Client from did-directory/pkg/client.
type ControlReader interface {
	Control(ctx context.Context, did string) (*control.State, error)
}

// Feed tails the directory's GET /export feed and records confirmed hard
// deletes in meta.din_erasures.
type Feed struct {
	BaseURL  string
	HTTP     *http.Client
	Control  ControlReader
	DB       *sql.DB
	PageSize int
	Now      func() time.Time
}

const defaultPageSize = 500

// exportLine is the subset of an export record this feed reads.
type exportLine struct {
	Seq       int64  `json:"seq"`
	DID       string `json:"did"`
	Operation struct {
		Type     string `json:"type"`
		Services map[string]struct {
			Endpoint string `json:"endpoint"`
		} `json:"services"`
	} `json:"operation"`
}

func (l exportLine) hardCandidate() bool {
	if l.Operation.Type != "plc_tombstone" {
		return false
	}
	svc, ok := l.Operation.Services[control.DeleteServiceID]
	return ok && svc.Endpoint == control.DeleteModeHard
}

// Poll reads export pages from the stored cursor until it reaches the head
// seq the directory reported, recording each hard tombstone that /control
// confirms. It returns how many erasures were added. On any error it returns
// it after committing the lines handled so far, so the cursor never passes a
// line that was not fully handled and the next Poll retries it.
func (f *Feed) Poll(ctx context.Context) (added int, err error) {
	cur, err := readCursor(ctx, f.DB)
	if err != nil {
		return 0, err
	}
	for {
		n, last, head, perr := f.page(ctx, cur)
		added += n
		if last > cur {
			cur = last
		}
		if perr != nil {
			return added, perr
		}
		if last == 0 || cur >= head {
			return added, nil
		}
	}
}

// page fetches one page after cursor, handles its lines, and commits the
// erasure rows and the advanced cursor in one meta transaction. last is the
// last seq fully handled (0 when none advanced).
func (f *Feed) page(ctx context.Context, after int64) (added int, last, head int64, err error) {
	size := f.PageSize
	if size <= 0 {
		size = defaultPageSize
	}
	lines, head, err := f.fetch(ctx, after, size)
	if err != nil {
		return 0, 0, 0, err
	}
	var fresh []Erasure
	var handleErr error
	for _, l := range lines {
		if l.hardCandidate() {
			e, ok, herr := f.confirm(ctx, l, fresh)
			if herr != nil {
				handleErr = herr
				break
			}
			if ok {
				fresh = append(fresh, e)
			}
		}
		last = l.Seq
	}
	if last > 0 {
		now := f.now()
		if err := inTxn(ctx, f.DB, func(conn *sql.Conn) error {
			for _, e := range fresh {
				if err := saveOn(ctx, conn, e); err != nil {
					return err
				}
			}
			return saveCursorOn(ctx, conn, last, now)
		}); err != nil {
			return 0, 0, head, err
		}
	}
	return len(fresh), last, head, handleErr
}

// confirm asks /control whether the candidate is really hard-deleted. A subject
// that already has a row (or is already in this page's batch) is skipped so its
// progress columns are never reset.
func (f *Feed) confirm(ctx context.Context, l exportLine, batch []Erasure) (Erasure, bool, error) {
	for _, e := range batch {
		if e.Subject == l.DID {
			return Erasure{}, false, nil
		}
	}
	exists, err := hasErasure(ctx, f.DB, l.DID)
	if err != nil {
		return Erasure{}, false, err
	}
	if exists {
		return Erasure{}, false, nil
	}
	st, err := f.Control.Control(ctx, l.DID)
	if err != nil {
		return Erasure{}, false, fmt.Errorf("control %s (seq %d): %w", l.DID, l.Seq, err)
	}
	if st == nil {
		return Erasure{}, false, fmt.Errorf("control %s (seq %d): empty state", l.DID, l.Seq)
	}
	if !st.HardDeleted {
		if !st.Deactivated {
			// The export shows a tombstone but /control has not caught up
			// (tombstones are irreversible): hold the cursor and retry.
			return Erasure{}, false, fmt.Errorf("control %s (seq %d): not yet deactivated, lagging the export", l.DID, l.Seq)
		}
		return Erasure{}, false, nil
	}
	return Erasure{Subject: l.DID, From: st.HardDeletedFrom, ConfirmedAt: f.now()}, true, nil
}

func (f *Feed) now() time.Time {
	if f.Now != nil {
		return f.Now()
	}
	return time.Now()
}

func (f *Feed) fetch(ctx context.Context, after int64, limit int) ([]exportLine, int64, error) {
	url := fmt.Sprintf("%s/export?after=%d&limit=%d", strings.TrimRight(f.BaseURL, "/"), after, limit)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, 0, err
	}
	hc := f.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	resp, err := hc.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("export: %w", err)
	}
	defer resp.Body.Close() //nolint:errcheck
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, 0, fmt.Errorf("export: status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	head, err := strconv.ParseInt(resp.Header.Get("X-Registry-Seq"), 10, 64)
	if err != nil {
		return nil, 0, fmt.Errorf("export: bad X-Registry-Seq %q: %w", resp.Header.Get("X-Registry-Seq"), err)
	}
	var lines []exportLine
	br := bufio.NewReader(resp.Body)
	for {
		raw, rerr := br.ReadBytes('\n')
		if s := strings.TrimSpace(string(raw)); s != "" {
			var l exportLine
			if err := json.Unmarshal([]byte(s), &l); err != nil {
				return nil, 0, fmt.Errorf("export: decode line: %w", err)
			}
			lines = append(lines, l)
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return nil, 0, fmt.Errorf("export: read: %w", rerr)
		}
	}
	return lines, head, nil
}
