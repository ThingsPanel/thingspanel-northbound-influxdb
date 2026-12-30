package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const contract = "northbound-connector/v1"
const connectorID = "io.thingspanel.sink.influxdb"

type config struct {
	Endpoint    string            `json:"endpoint"`
	Org         string            `json:"org"`
	Bucket      string            `json:"bucket"`
	Measurement string            `json:"measurement"`
	FieldTypes  map[string]string `json:"fieldTypes,omitempty"`
}
type item struct {
	DeliveryID string          `json:"deliveryId"`
	EventID    string          `json:"eventId"`
	DeviceID   string          `json:"deviceId"`
	EventType  string          `json:"eventType"`
	OccurredAt time.Time       `json:"occurredAt"`
	Data       json.RawMessage `json:"data"`
}
type request struct {
	Version      string            `json:"contractVersion"`
	ConnectionID string            `json:"connectionId"`
	InstanceID   string            `json:"instanceId"`
	PipelineID   string            `json:"pipelineId"`
	Config       json.RawMessage   `json:"config"`
	Secrets      map[string]string `json:"secrets"`
	Items        []item            `json:"items"`
}
type result struct {
	DeliveryID string         `json:"deliveryId"`
	Status     string         `json:"status"`
	Ack        string         `json:"ackLevel,omitempty"`
	Code       string         `json:"errorCode,omitempty"`
	Safe       bool           `json:"safeToRetry"`
	Receipt    map[string]int `json:"receipt,omitempty"`
	Retry      int            `json:"retryAfterMs,omitempty"`
}
type instance struct {
	c                 config
	token, connection string
	target            *url.URL
}
type sink struct {
	mu          sync.RWMutex
	instances   map[string]instance
	connections map[string]string // connection ID -> current generation
	endpoint    string
	client      *http.Client
	token       string
	slots       chan struct{}
}

func newSink(token, endpoint string) *sink {
	return &sink{token: token, endpoint: endpoint, instances: map[string]instance{}, connections: map[string]string{}, client: &http.Client{Timeout: 12 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }, Transport: &http.Transport{Proxy: nil}}, slots: make(chan struct{}, 4)}
}
func valid(s string) bool { return len(s) > 0 && len(s) <= 128 && !strings.ContainsAny(s, "\r\n\x00") }
func (s *sink) parse(r request) (instance, error) {
	var c config
	if err := json.Unmarshal(r.Config, &c); err != nil {
		return instance{}, errors.New("invalid config")
	}
	if !valid(c.Org) || !valid(c.Bucket) || !valid(c.Measurement) || !valid(r.Secrets["token"]) {
		return instance{}, errors.New("required fields missing or invalid")
	}
	if len(c.FieldTypes) > 128 {
		return instance{}, errors.New("too many field types")
	}
	for k, t := range c.FieldTypes {
		if !validFieldKey(k) || (t != "float" && t != "integer" && t != "boolean" && t != "string") {
			return instance{}, errors.New("invalid field type declaration")
		}
	}
	u, e := url.Parse(c.Endpoint)
	if e != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") || (u.Scheme != "https" && u.Scheme != "http") || strings.TrimRight(c.Endpoint, "/") != strings.TrimRight(s.endpoint, "/") {
		return instance{}, errors.New("endpoint not operator-allowlisted")
	}
	if u.Scheme == "http" {
		if ip := net.ParseIP(u.Hostname()); ip == nil || !ip.IsLoopback() {
			return instance{}, errors.New("HTTPS required except local loopback")
		}
	}
	u.Path = "/api/v2/write"
	q := url.Values{"org": {c.Org}, "bucket": {c.Bucket}, "precision": {"ns"}}
	u.RawQuery = q.Encode()
	return instance{c: c, token: r.Secrets["token"], connection: r.ConnectionID, target: u}, nil
}
func escape(s string) string {
	return strings.NewReplacer("\\", "\\\\", ",", "\\,", " ", "\\ ", "=", "\\=").Replace(s)
}
func validFieldKey(k string) bool {
	return valid(k) && k != "_field" && k != "_measurement" && k != "time"
}

// Numeric default is float, independent of JSON spelling. Explicit integer fields
// keep signed 64-bit counters exact, including values beyond IEEE754 safe integer range.
func value(v any, declared string) (string, bool) {
	switch x := v.(type) {
	case json.Number:
		if declared != "" && declared != "float" && declared != "integer" {
			return "", false
		}
		// Bound input before arbitrary-precision work (including exponents).
		raw := string(x)
		if len(raw) > 128 {
			return "", false
		}
		if i := strings.IndexAny(raw, "eE"); i >= 0 {
			exp, err := strconv.Atoi(raw[i+1:])
			if err != nil || exp < -324 || exp > 308 {
				return "", false
			}
		}
		if declared == "integer" {
			rat, ok := new(big.Rat).SetString(raw)
			if !ok || !rat.IsInt() || !rat.Num().IsInt64() {
				return "", false
			}
			return rat.Num().String() + "i", true
		}
		f, err := strconv.ParseFloat(raw, 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return "", false
		}
		// Never silently round an ordinary large counter into a different value;
		// callers should declare counters as integer. Floats use binary64 precision.
		rat, ok := new(big.Rat).SetString(raw)
		if !ok || (f == 0 && rat.Sign() != 0) {
			return "", false
		}
		abs := new(big.Rat).Abs(rat)
		if abs.Cmp(new(big.Rat).SetInt64(9007199254740991)) > 0 {
			return "", false
		}
		return strconv.FormatFloat(f, 'g', -1, 64), true
	case bool:
		if declared == "" || declared == "boolean" {
			return strconv.FormatBool(x), true
		}
	case string:
		if (declared == "" || declared == "string") && len(x) <= 1024 && !strings.ContainsAny(x, "\r\n\x00") {
			return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(x) + `"`, true
		}
	}
	return "", false
}
func line(in instance, it item) (string, error) {
	if it.EventType != "telemetry" || !valid(it.DeviceID) || !valid(it.EventID) || it.OccurredAt.IsZero() || it.OccurredAt.Year() < 1970 || it.OccurredAt.Year() > 2261 || len(it.Data) > 262144 {
		return "", errors.New("invalid telemetry identity or timestamp")
	}
	dec := json.NewDecoder(bytes.NewReader(it.Data))
	dec.UseNumber()
	var m map[string]any
	if dec.Decode(&m) != nil || len(m) == 0 || len(m) > 128 {
		return "", errors.New("data must be flat object with 1–128 fields")
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	fields := []string{}
	for _, k := range keys {
		if !validFieldKey(k) {
			return "", errors.New("invalid field key")
		}
		v, ok := value(m[k], in.c.FieldTypes[k])
		if !ok {
			return "", errors.New("unsupported field type")
		}
		fields = append(fields, escape(k)+"="+v)
	}
	return escape(in.c.Measurement) + ",device_id=" + escape(it.DeviceID) + ",event_id=" + escape(it.EventID) + " " + strings.Join(fields, ",") + " " + strconv.FormatInt(it.OccurredAt.UnixNano(), 10), nil
}
func (s *sink) write(ctx context.Context, r request) []result {
	out := make([]result, len(r.Items))
	s.mu.RLock()
	in, ok := s.instances[r.InstanceID]
	s.mu.RUnlock()
	if !ok || in.connection != r.ConnectionID {
		for i, v := range r.Items {
			out[i] = result{DeliveryID: v.DeliveryID, Status: "permanent_failure", Code: "config_invalid"}
		}
		return out
	}
	if len(r.Items) > 100 {
		for i, v := range r.Items {
			out[i] = result{DeliveryID: v.DeliveryID, Status: "permanent_failure", Code: "batch_limit"}
		}
		return out
	}
	var lines []string
	indexes := []int{}
	size := 0
	for i, v := range r.Items {
		out[i].DeliveryID = v.DeliveryID
		l, e := line(in, v)
		if e != nil || len(l) > 1<<20 {
			out[i].Status = "permanent_failure"
			out[i].Code = "invalid_payload"
			continue
		}
		// The aggregate limit is backpressure, not malformed telemetry.
		// These items have not reached the destination and can safely retry.
		n := len(l)
		if len(lines) > 0 {
			n++ // newline separator
		}
		if size+n > 1<<20 {
			out[i].Status = "retryable_failure"
			out[i].Code = "capacity_exceeded"
			out[i].Safe = true
			continue
		}
		size += n
		lines = append(lines, l)
		indexes = append(indexes, i)
	}
	if len(lines) == 0 {
		return out
	}
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	default:
		for _, i := range indexes {
			out[i].Status = "retryable_failure"
			out[i].Safe = true
			out[i].Code = "capacity_exceeded"
		}
		return out
	}
	req, e := http.NewRequestWithContext(ctx, "POST", in.target.String(), strings.NewReader(strings.Join(lines, "\n")))
	if e != nil {
		panic("validated endpoint")
	}
	req.Header.Set("Authorization", "Token "+in.token)
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")
	resp, e := s.client.Do(req)
	if e != nil {
		for _, i := range indexes {
			out[i].Status = "unknown"
			out[i].Code = "target_result_unknown"
		}
		return out
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 8192))
	for _, i := range indexes {
		v := &out[i]
		v.Receipt = map[string]int{"status": resp.StatusCode}
		switch {
		case resp.StatusCode == 204:
			v.Status = "delivered"
			v.Ack = "destination_acked"
		case resp.StatusCode == 401 || resp.StatusCode == 403:
			v.Status = "permanent_failure"
			v.Code = "authentication_failed"
		case resp.StatusCode == 429 || resp.StatusCode == 503:
			v.Status = "retryable_failure"
			v.Safe = true
			v.Code = "target_unavailable"
		case resp.StatusCode == 400 || resp.StatusCode == 422:
			v.Status = "unknown"
			v.Code = "partial_write_possible"
		case resp.StatusCode >= 400 && resp.StatusCode < 500:
			v.Status = "permanent_failure"
			v.Code = "http_4xx"
		default:
			v.Status = "unknown"
			v.Code = "target_result_unknown"
		}
	}
	return out
}
func respond(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func (s *sink) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.token == "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+s.token)) != 1 {
		respond(w, 401, map[string]string{"error": "unauthorized"})
		return
	}
	if r.Method == "GET" {
		switch r.URL.Path {
		case "/v1/health":
			respond(w, 200, map[string]string{"status": "ok"})
		case "/v1/describe":
			respond(w, 200, json.RawMessage(`{"contractVersion":"northbound-connector/v1","id":"io.thingspanel.sink.influxdb","version":"1.0.2","displayName":"InfluxDB v2 telemetry sink","capabilities":{"eventTypes":["telemetry"],"batch":true,"ackLevel":"destination_acked","idempotency":"conditional","verify":false,"maxBatchEvents":100},"configSchema":{"type":"object","required":["endpoint","org","bucket","measurement"],"properties":{"endpoint":{"type":"string"},"org":{"type":"string"},"bucket":{"type":"string"},"measurement":{"type":"string"},"fieldTypes":{"type":"object","additionalProperties":{"type":"string","enum":["float","integer","boolean","string"]},"maxProperties":128}}},"secretFields":["token"],"limits":{"maxBatchEvents":100,"maxPayloadBytes":1048576,"maxInFlight":4}}`))
		default:
			http.NotFound(w, r)
		}
		return
	}
	if r.Method != "POST" {
		w.WriteHeader(405)
		return
	}
	var q request
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2<<20))
	if d.Decode(&q) != nil || q.Version != contract {
		respond(w, 400, map[string]string{"error": "invalid contract request"})
		return
	}
	switch r.URL.Path {
	case "/v1/validate":
		_, e := s.parse(q)
		respond(w, 200, map[string]any{"ok": e == nil, "message": "configuration and credential structure only; no target credential check"})
	case "/v1/open":
		in, e := s.parse(q)
		if e != nil || !valid(q.ConnectionID) {
			respond(w, 200, map[string]any{"ok": false, "message": "invalid configuration"})
			return
		}
		// Stock workers reopen before every batch. Reuse only an identical
		// generation; changed configuration/credentials invalidate its old handle.
		s.mu.Lock()
		previousID, exists := s.connections[q.ConnectionID]
		if exists {
			previous := s.instances[previousID]
			if reflect.DeepEqual(previous.c, in.c) && subtle.ConstantTimeCompare([]byte(previous.token), []byte(in.token)) == 1 {
				s.mu.Unlock()
				respond(w, 200, map[string]any{"ok": true, "instanceId": previousID})
				return
			}
		} else if len(s.instances) >= 256 {
			s.mu.Unlock()
			respond(w, 200, map[string]any{"ok": false, "message": "instance capacity"})
			return
		}
		var b [16]byte
		if _, e = rand.Read(b[:]); e != nil {
			s.mu.Unlock()
			w.WriteHeader(500)
			return
		}
		id := hex.EncodeToString(b[:])
		if _, collision := s.instances[id]; collision {
			s.mu.Unlock()
			w.WriteHeader(500)
			return
		}
		if exists {
			delete(s.instances, previousID)
		}
		s.instances[id] = in
		s.connections[q.ConnectionID] = id
		s.mu.Unlock()
		respond(w, 200, map[string]any{"ok": true, "instanceId": id})
	case "/v1/write":
		respond(w, 200, map[string]any{"contractVersion": contract, "results": s.write(r.Context(), q)})
	case "/v1/close":
		s.mu.Lock()
		if in, ok := s.instances[q.InstanceID]; ok && in.connection == q.ConnectionID {
			delete(s.instances, q.InstanceID)
			delete(s.connections, q.ConnectionID)
		}
		s.mu.Unlock()
		respond(w, 200, map[string]bool{"ok": true})
	default:
		http.NotFound(w, r)
	}
}
func main() {
	token := os.Getenv("NB_PLUGIN_TOKEN")
	endpoint := os.Getenv("INFLUX_OPERATOR_ENDPOINT")
	if token == "" || endpoint == "" {
		log.Fatal("NB_PLUGIN_TOKEN and INFLUX_OPERATOR_ENDPOINT required")
	}
	addr := os.Getenv("NB_LISTEN_ADDR")
	if addr == "" {
		addr = "127.0.0.1:18086"
	}
	s := &http.Server{Addr: addr, Handler: newSink(token, endpoint), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 20 * time.Second, MaxHeaderBytes: 8192}
	if err := s.ListenAndServe(); err != nil {
		log.Fatal(fmt.Errorf("server failed: %w", err))
	}
}
