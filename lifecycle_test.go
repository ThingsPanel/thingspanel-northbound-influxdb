package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func lifecycleCall(t *testing.T, s *sink, path string, q request) map[string]any {
	t.Helper()
	b, err := json.Marshal(q)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("POST", path, bytes.NewReader(b))
	req.Header.Set("Authorization", "Bearer fixture")
	w := httptest.NewRecorder()
	s.ServeHTTP(w, req)
	var out map[string]any
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &out) != nil {
		t.Fatalf("invalid response: %d", w.Code)
	}
	return out
}

func lifecycleRequest(dst, connection, token, bucket string) request {
	c, _ := json.Marshal(config{Endpoint: dst, Org: "test-org", Bucket: bucket, Measurement: "telemetry"})
	return request{Version: contract, ConnectionID: connection, Config: c, Secrets: map[string]string{"token": token}, Items: []item{{DeliveryID: "d", EventID: "event", DeviceID: "sensor", EventType: "telemetry", OccurredAt: time.Now(), Data: json.RawMessage(`{"temp":24.5}`)}}}
}

func lifecycleOpen(t *testing.T, s *sink, q request) string {
	t.Helper()
	res := lifecycleCall(t, s, "/v1/open", q)
	id, ok := res["instanceId"].(string)
	if res["ok"] != true || !ok || id == "" {
		t.Fatalf("open failed: %v", res)
	}
	return id
}

func lifecycleStatus(t *testing.T, s *sink, q request) string {
	t.Helper()
	res := lifecycleCall(t, s, "/v1/write", q)
	return res["results"].([]any)[0].(map[string]any)["status"].(string)
}

func TestStockWorkerRepeatedOpen(t *testing.T) {
	var writes atomic.Int32
	dst := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writes.Add(1)
		w.WriteHeader(204)
	}))
	defer dst.Close()
	s := newSink("fixture", dst.URL)
	q := lifecycleRequest(dst.URL, "connection", "key", "bucket")
	var first string
	for i := 0; i < 300; i++ {
		q.InstanceID = lifecycleOpen(t, s, q)
		if i == 0 {
			first = q.InstanceID
		}
		// Report old capacity failure first; check stable identity after all batches.
		q.Items[0].EventID = fmt.Sprintf("event-%d", i)
		if st := lifecycleStatus(t, s, q); st != "delivered" {
			t.Fatalf("batch %d: %s", i, st)
		}
	}
	if writes.Load() != 300 || len(s.instances) != 1 || q.InstanceID != first {
		t.Fatalf("unexpected lifecycle: writes=%d handles=%d stable=%v", writes.Load(), len(s.instances), q.InstanceID == first)
	}
}

func TestGenerationReplacementAndBoundedConcurrentOpen(t *testing.T) {
	var calls atomic.Int32
	dst := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != "Token new-key" || r.URL.Query().Get("bucket") != "new-bucket" {
			t.Error("stale credentials or destination")
		}
		w.WriteHeader(204)
	}))
	defer dst.Close()
	s := newSink("fixture", dst.URL)
	old := lifecycleRequest(dst.URL, "a", "old-key", "old-bucket")
	old.InstanceID = lifecycleOpen(t, s, old)
	newer := lifecycleRequest(dst.URL, "a", "new-key", "new-bucket")
	newer.InstanceID = lifecycleOpen(t, s, newer)
	if old.InstanceID == newer.InstanceID {
		t.Fatal("rotation reused stale generation")
	}
	other := lifecycleRequest(dst.URL, "b", "other-key", "other")
	other.InstanceID = lifecycleOpen(t, s, other)
	bad := newer
	bad.ConnectionID = "b"
	if lifecycleStatus(t, s, old) != "permanent_failure" || lifecycleStatus(t, s, bad) != "permanent_failure" || calls.Load() != 0 {
		t.Fatal("old/cross connection reached target")
	}
	lifecycleCall(t, s, "/v1/close", old)
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if id := lifecycleOpen(t, s, newer); id != newer.InstanceID {
				t.Error("duplicate handle")
			}
		}()
	}
	wg.Wait()
	if len(s.instances) != 2 || lifecycleStatus(t, s, newer) != "delivered" || calls.Load() != 1 {
		t.Fatal("wrong active generation")
	}
	lifecycleCall(t, s, "/v1/close", bad)
	if lifecycleStatus(t, s, newer) != "delivered" {
		t.Fatal("cross connection close")
	}
	lifecycleCall(t, s, "/v1/close", newer)
	if lifecycleStatus(t, s, newer) != "permanent_failure" || len(s.instances) != 1 {
		t.Fatal("explicit close did not release only its connection")
	}
	newer.InstanceID = lifecycleOpen(t, s, newer)
	if newer.InstanceID == old.InstanceID || len(s.instances) != 2 {
		t.Fatal("reopen failed")
	}
	// Keep cap at 256 distinct active connections; rotation at cap is allowed.
	for i := 0; i < 254; i++ {
		lifecycleOpen(t, s, lifecycleRequest(dst.URL, fmt.Sprintf("distinct-%d", i), "key", "bucket"))
	}
	if lifecycleCall(t, s, "/v1/open", lifecycleRequest(dst.URL, "excess", "key", "bucket"))["ok"] != false {
		t.Fatal("capacity not enforced")
	}
	changed := lifecycleRequest(dst.URL, "b", "rotated", "new")
	if lifecycleOpen(t, s, changed) == other.InstanceID || len(s.instances) != 256 {
		t.Fatal("rotation at capacity failed")
	}
}
