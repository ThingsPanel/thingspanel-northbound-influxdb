# InfluxDB v1.0.1 validation (2026-12-28)

- `go test -race ./...`: PASS (3 top-level tests, 17 encoding/type cases).
- `go vet ./...`: PASS.
- Real InfluxDB OSS v2.7.11 server binary from official HTTPS download, recorded archive SHA-256 8d7872013cad3524fb728ca8483d0adc30125ad1af262ab826dcf5d1801159cf; upstream adjacent checksum unavailable, no signature verification claim.
- Actual compiled plugin and DB ran together on loopback only in disposable fresh state; DB reporting disabled. `integration-local.py` used real API setup, health/describe, validate, open, write, Flux query. Three writes destination_acked: 22, 22.4 at same timestamp but distinct event IDs, then replay 22. Query returned exactly two logical events: 22 and 22.4; both signed max int64 counter values 9223372036854775807 preserved. Replay did not introduce new logical reading in this test.
- Test input synthetic. Runtime is amd64; full ThingsPanel ingress/registration, actual external destination, TLS in integration fixture, load/cardinality sizing, signed distribution/installation are NOT yet verified.
