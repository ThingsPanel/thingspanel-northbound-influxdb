package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestValidBatchOverflowIsRetryableNotMalformed(t *testing.T) {
	var calls atomic.Int32
	var lines atomic.Int32
	dst := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, e := io.ReadAll(r.Body)
		if e != nil || len(b) > 1<<20 {
			t.Errorf("oversized target request %d: %v", len(b), e)
		}
		calls.Add(1)
		lines.Add(int32(strings.Count(string(b), "\n") + 1))
		w.WriteHeader(204)
	}))
	defer dst.Close()
	s := newSink("fixture", dst.URL)
	q := lifecycleRequest(dst.URL, "connection", "key", "bucket")
	q.InstanceID = lifecycleOpen(t, s, q)
	tmpl := q.Items[0]
	fields := map[string]string{}
	for i := 0; i < 64; i++ {
		fields[fmt.Sprintf("str%d", i)] = strings.Repeat("a", 1024)
	}
	data, _ := json.Marshal(fields)
	q.Items = nil
	for i := 0; i < 20; i++ {
		v := tmpl
		v.DeliveryID = fmt.Sprintf("delivery-%d", i)
		v.EventID = fmt.Sprintf("event-%d", i)
		v.Data = data
		q.Items = append(q.Items, v)
	}
	out := s.write(context.Background(), q)
	pending := []item{}
	for i, r := range out {
		if r.DeliveryID != q.Items[i].DeliveryID {
			t.Fatal("result ordering")
		}
		if r.Status == "retryable_failure" && r.Safe && r.Code == "capacity_exceeded" {
			pending = append(pending, q.Items[i])
		} else if r.Status != "delivered" {
			t.Fatalf("valid item permanently lost at %d: %v", i, r)
		}
	}
	if len(pending) == 0 || len(pending) == 20 {
		t.Fatal("expected bounded prefix and explicit unsent results")
	}
	q.Items = pending
	for _, r := range s.write(context.Background(), q) {
		if r.Status != "delivered" {
			t.Fatal(r)
		}
	}
	if calls.Load() != 2 || lines.Load() != 20 {
		t.Fatalf("writes %d lines %d", calls.Load(), lines.Load())
	}
}
