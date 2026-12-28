package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestWire(t *testing.T) {
	var code atomic.Int32
	code.Store(204)
	var calls atomic.Int32
	dst := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		b, _ := io.ReadAll(r.Body)
		if r.URL.Path != "/api/v2/write" || r.URL.Query().Get("bucket") != "test-bucket" || r.URL.Query().Get("precision") != "ns" || r.Header.Get("Authorization") != "Token mock-secret" || !strings.Contains(string(b), `temp=24.5,zero=0`) {
			t.Errorf("unexpected destination request %s %s", r.URL.Path, b)
		}
		w.WriteHeader(int(code.Load()))
	}))
	defer dst.Close()
	s := newSink("fixture", dst.URL)
	call := func(method, path string, q any, auth bool) (int, map[string]any) {
		b, _ := json.Marshal(q)
		r := httptest.NewRequest(method, path, bytes.NewReader(b))
		if auth {
			r.Header.Set("Authorization", "Bearer fixture")
		}
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		n := map[string]any{}
		_ = json.Unmarshal(w.Body.Bytes(), &n)
		return w.Code, n
	}
	if c, _ := call("GET", "/v1/health", nil, false); c != 401 {
		t.Fatal(c)
	}
	if _, d := call("GET", "/v1/describe", nil, true); d["id"] != connectorID || d["version"] != "1.0.1" {
		t.Fatal(d)
	}
	cfg, _ := json.Marshal(config{Endpoint: dst.URL, Org: "test-org", Bucket: "test-bucket", Measurement: "telemetry"})
	q := request{Version: contract, Config: cfg, Secrets: map[string]string{"token": "mock-secret"}, ConnectionID: "connection"}
	if _, r := call("POST", "/v1/validate", q, true); r["ok"] != true || calls.Load() != 0 {
		t.Fatal(r)
	}
	_, r := call("POST", "/v1/open", q, true)
	q.InstanceID = r["instanceId"].(string)
	q.Items = []item{{DeliveryID: "d1", EventID: "e1", DeviceID: "sensor", OccurredAt: time.Now(), EventType: "telemetry", Data: json.RawMessage(`{"temp":24.5,"zero":0}`)}, {DeliveryID: "d2", EventID: "e2", DeviceID: "sensor", OccurredAt: time.Now(), EventType: "telemetry", Data: json.RawMessage(`{"nested":{}}`)}}
	for _, v := range []struct {
		code   int
		status string
	}{{204, "delivered"}, {429, "retryable_failure"}, {401, "permanent_failure"}, {422, "unknown"}} {
		code.Store(int32(v.code))
		_, r = call("POST", "/v1/write", q, true)
		a := r["results"].([]any)
		if len(a) != 2 || a[0].(map[string]any)["status"] != v.status || a[1].(map[string]any)["status"] != "permanent_failure" {
			t.Fatal(r)
		}
	}
	call("POST", "/v1/close", q, true)
	_, r = call("POST", "/v1/write", q, true)
	if r["results"].([]any)[0].(map[string]any)["status"] != "permanent_failure" {
		t.Fatal(r)
	}
}
func TestConfigAndPayload(t *testing.T) {
	s := newSink("fixture", "https://authorized.invalid")
	q := request{Config: json.RawMessage(`{"endpoint":"https://other.invalid","org":"test","bucket":"b","measurement":"m"}`), Secrets: map[string]string{"token": "x"}}
	if _, e := s.parse(q); e == nil {
		t.Fatal("unauthorized endpoint")
	}
	_, e := line(instance{c: config{Measurement: "test"}}, item{DeviceID: "a\nb", EventID: "1", EventType: "telemetry", OccurredAt: time.Now(), Data: json.RawMessage(`{"a":1}`)})
	if e == nil {
		t.Fatal("newline")
	}
}

func TestStableFieldEncoding(t *testing.T) {
	cases := []struct {
		input     any
		typ, want string
		ok        bool
	}{
		{json.Number("22"), "", "22", true},
		{json.Number("22.4"), "", "22.4", true},
		{json.Number("22.0"), "float", "22", true},
		{json.Number("2.2e1"), "integer", "22i", true},
		{json.Number("22.4"), "integer", "", false},
		{json.Number("9223372036854775807"), "integer", "9223372036854775807i", true},
		{json.Number("-9223372036854775808"), "integer", "-9223372036854775808i", true},
		{json.Number("9223372036854775808"), "integer", "", false},
		{json.Number("9007199254740993"), "", "", false},
		{json.Number("9007199254740992.1"), "", "", false},
		{json.Number("1e308"), "", "", false},
		{json.Number("1e-324"), "", "", false},
		{json.Number("1e999999999"), "integer", "", false},
		{true, "boolean", "true", true},
		{true, "float", "", false},
		{"abc", "string", `"abc"`, true},
		{"abc", "integer", "", false},
	}
	for _, c := range cases {
		got, ok := value(c.input, c.typ)
		if got != c.want || ok != c.ok {
			t.Errorf("%v %q got %q %v want %q %v", c.input, c.typ, got, ok, c.want, c.ok)
		}
	}
	s := newSink("fixture", "https://authorized.invalid")
	cfg := `{"endpoint":"https://authorized.invalid","org":"test","bucket":"b","measurement":"m","fieldTypes":{"count":"invalid"}}`
	if _, e := s.parse(request{Config: json.RawMessage(cfg), Secrets: map[string]string{"token": "x"}}); e == nil {
		t.Fatal("unexpected invalid field type accepted")
	}
}
