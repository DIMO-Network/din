package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/DIMO-Network/din/internal/documents"
	dt "github.com/DIMO-Network/din/internal/documents/documentstest"
	"github.com/DIMO-Network/din/internal/fsstore"
	"github.com/DIMO-Network/din/internal/handler"
	"github.com/DIMO-Network/din/internal/lake"
	"github.com/DIMO-Network/din/internal/natsembed"
	"github.com/DIMO-Network/din/internal/sink"
	"github.com/DIMO-Network/din/internal/split"
	"github.com/DIMO-Network/din/internal/stream"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A v2 car document written through POST /v2/documents lands in raw_events,
// the table dq reads documents from, as the person's document about the car.
func TestEndToEnd_V2DocumentToDuckLake(t *testing.T) {
	srv, err := natsembed.Run(natsembed.Config{StoreDir: t.TempDir(), MaxStore: 1 << 40})
	require.NoError(t, err)
	t.Cleanup(srv.Shutdown)
	conn, err := natsembed.Connect(srv)
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rawStreams, err := stream.EnsureStreams(ctx, js, stream.DefaultConfig(), zerolog.Nop())
	require.NoError(t, err)
	lk := openTestLake(t)
	blobStore, err := fsstore.New(t.TempDir())
	require.NoError(t, err)

	sinkConsumer, err := rawStreams[0].CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: "parquet-sink", AckPolicy: jetstream.AckExplicitPolicy, AckWait: 5 * time.Minute,
	})
	require.NoError(t, err)
	writer, err := lk.NewWriter(ctx, lake.RawTable)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close() })
	go func() {
		_ = sink.New(sink.Config{MaxAge: 200 * time.Millisecond, MinFlushBytes: 1}, sinkConsumer, writer, zerolog.Nop()).Run(ctx)
	}()

	dauth := dt.NewDauth(t)
	checker, err := documents.New(ctx, documents.Config{
		IssuerURL: dauth.Issuer, JWKSURL: dauth.JWKSURL, Audience: "din", Logger: zerolog.Nop(),
	})
	require.NoError(t, err)
	handlers := &handler.Handlers{
		Splitter:  split.New(blobStore, "cloudevent/blobs/", 1<<20),
		Publisher: stream.NewPublisher(js, 1),
		Log:       zerolog.Nop(),
	}
	httpSrv := httptest.NewServer(handlers.Documents(checker))
	t.Cleanup(httpSrv.Close)
	url := httpSrv.URL + "/v2/documents"

	key := dt.NewKey(t)
	token := dauth.Sign(t, dauth.Claims(key.Thumbprint()))
	ts := time.Now().UTC().Add(-time.Minute).Truncate(time.Millisecond)
	const id = "9a7b3c1d-2e4f-4a6b-8c0d-1e2f3a4b5c6d"
	body, _ := json.Marshal(map[string]any{
		"specversion": "1.0", "id": id, "subject": dt.Car,
		"type": documents.TypeThingDefinition, "time": ts.Format(time.RFC3339Nano),
		"datacontenttype": "application/json",
		"data":            map[string]any{"name": "My F-150", "make": "Ford", "model": "F-150", "year": 2021},
	})
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "DPoP "+token)
	req.Header.Set("DPoP", dt.Proof(t, key, http.MethodPost, url, token))
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close() //nolint:errcheck
	require.Equal(t, http.StatusAccepted, resp.StatusCode, "202 only after JetStream ack")

	require.Eventually(t, func() bool {
		var n int
		err := lk.DB().QueryRowContext(ctx, `SELECT count(*) FROM lake.raw_events`).Scan(&n)
		return err == nil && n == 1
	}, 10*time.Second, 100*time.Millisecond)

	var gotSubject, gotType, gotID, gotSource, gotProducer, gotData string
	require.NoError(t, lk.DB().QueryRowContext(ctx,
		`SELECT subject, type, id, source, producer, data FROM lake.raw_events WHERE subject = ? AND type = ?`,
		dt.Car, documents.TypeThingDefinition).
		Scan(&gotSubject, &gotType, &gotID, &gotSource, &gotProducer, &gotData))
	assert.Equal(t, dt.Car, gotSubject)
	assert.Equal(t, documents.TypeThingDefinition, gotType)
	assert.Equal(t, id, gotID)
	assert.Equal(t, dt.Person, gotSource, "source is the token's subject")
	assert.Equal(t, dt.Person, gotProducer, "producer is the token's subject")
	assert.JSONEq(t, `{"name":"My F-150","make":"Ford","model":"F-150","year":2021}`, gotData)
}
