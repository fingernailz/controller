package server

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/fingernailz/controller/internal/logging"
	"github.com/fingernailz/controller/internal/logs"
	"github.com/fingernailz/controller/internal/store"
)

func newTestServer(level slog.Level) (http.Handler, *store.Store, *logs.Buffer, *bytes.Buffer) {
	var buf bytes.Buffer
	logger := logging.New(&buf, level)
	edgeStore := store.New(map[string]string{
		"edge1": "http://edge1:8001",
		"edge2": "http://edge2:8002",
		"edge3": "http://edge3:8003",
		"edge4": "http://edge4:8004",
	})
	logBuf := logs.New(1000)
	return New(edgeStore, logBuf, logger), edgeStore, logBuf, &buf
}

func parseLogLines(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	raw := strings.TrimSpace(buf.String())
	if raw == "" {
		return nil
	}
	lines := strings.Split(raw, "\n")
	records := make([]map[string]any, 0, len(lines))
	for _, line := range lines {
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("invalid JSON log line %q: %v", line, err)
		}
		records = append(records, rec)
	}
	return records
}

func TestHealth(t *testing.T) {
	handler, _, _, logBuf := newTestServer(slog.LevelInfo)

	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}

	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("invalid JSON response: %v", err)
	}
	if body["status"] != "ok" || body["service"] != "controller" {
		t.Fatalf("unexpected body: %v", body)
	}

	records := parseLogLines(t, logBuf)
	if len(records) != 1 {
		t.Fatalf("expected 1 request log line, got %d", len(records))
	}
	if records[0]["method"] != "GET" || records[0]["path"] != "/health" || records[0]["status"] != float64(200) {
		t.Fatalf("unexpected request log: %v", records[0])
	}
	if _, ok := records[0]["duration_ms"]; !ok {
		t.Fatalf("missing duration_ms in request log: %v", records[0])
	}
	if _, ok := records[0]["remote_addr"]; !ok {
		t.Fatalf("missing remote_addr in request log: %v", records[0])
	}
}

func TestReportThenState(t *testing.T) {
	handler, edgeStore, _, logBuf := newTestServer(slog.LevelDebug)
	if err := edgeStore.SetAlive("edge1", true); err != nil {
		t.Fatalf("SetAlive failed: %v", err)
	}

	payload := `{"edge_id":"edge1","queue_len":0,"cpu_util":0,"ts":1712345678}`
	req := httptest.NewRequest(http.MethodPost, "/report", strings.NewReader(payload))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("POST /report status = %d, want 202 (body: %s)", rec.Code, rec.Body.String())
	}

	stateReq := httptest.NewRequest(http.MethodGet, "/state", nil)
	stateRec := httptest.NewRecorder()
	handler.ServeHTTP(stateRec, stateReq)

	if stateRec.Code != http.StatusOK {
		t.Fatalf("GET /state status = %d, want 200", stateRec.Code)
	}

	var state map[string]map[string]any
	if err := json.Unmarshal(stateRec.Body.Bytes(), &state); err != nil {
		t.Fatalf("invalid JSON from /state: %v", err)
	}
	if state["edge1"]["url"] != "http://edge1:8001" {
		t.Fatalf("unexpected edge1 url: %v", state["edge1"]["url"])
	}
	if alive, exists := state["edge1"]["alive"]; !exists || alive != true {
		t.Fatalf("expected edge1 alive=true, got exists=%v val=%v", exists, alive)
	}
	if alive, exists := state["edge2"]["alive"]; !exists || alive != false {
		t.Fatalf("expected edge2 alive=false, got exists=%v val=%v", exists, alive)
	}
	rep, ok := state["edge1"]["report"].(map[string]any)
	if !ok {
		t.Fatalf("expected edge1 report object, got %T (%v)", state["edge1"]["report"], state["edge1"]["report"])
	}
	if rep["queue_len"] != float64(0) || rep["cpu_util"] != float64(0) || rep["ts"] != float64(1712345678) {
		t.Fatalf("unexpected edge1 report: %v", rep)
	}
	if val, exists := state["edge2"]["report"]; !exists || val != nil {
		t.Fatalf("expected edge2 report to exist and be null, got exists=%v val=%v", exists, val)
	}

	foundDebug := false
	for _, r := range parseLogLines(t, logBuf) {
		if r["level"] == "DEBUG" && r["msg"] == "report accepted" && r["edge_id"] == "edge1" {
			foundDebug = true
		}
	}
	if !foundDebug {
		t.Fatalf("expected DEBUG report accepted log for edge1, got: %s", logBuf.String())
	}
}

func TestReportValidationErrors(t *testing.T) {
	cases := []struct {
		name       string
		body       string
		wantReason string
		wantEdgeID string
	}{
		{"invalid json", `{not-json`, "invalid JSON", ""},
		{"trailing json", `{"edge_id":"edge1","queue_len":1,"cpu_util":0.1,"ts":1}{"extra":true}`, "invalid JSON", ""},
		{"missing edge_id", `{"queue_len":1,"cpu_util":0.1,"ts":1}`, "missing field", ""},
		{"missing queue_len", `{"edge_id":"edge1","cpu_util":0.1,"ts":1}`, "missing field", "edge1"},
		{"missing cpu_util", `{"edge_id":"edge1","queue_len":1,"ts":1}`, "missing field", "edge1"},
		{"missing ts", `{"edge_id":"edge1","queue_len":1,"cpu_util":0.1}`, "missing field", "edge1"},
		{"unknown edge_id", `{"edge_id":"edge9","queue_len":1,"cpu_util":0.1,"ts":1}`, "unknown edge_id", "edge9"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			handler, _, _, logBuf := newTestServer(slog.LevelInfo)
			req := httptest.NewRequest(http.MethodPost, "/report", strings.NewReader(tc.body))
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400 (body: %s)", rec.Code, rec.Body.String())
			}

			var resp map[string]string
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("invalid JSON error response: %v", err)
			}
			if resp["error"] == "" {
				t.Fatalf("expected non-empty error field, got %v", resp)
			}

			foundWarn := false
			for _, r := range parseLogLines(t, logBuf) {
				if r["level"] == "WARN" && r["reason"] == tc.wantReason {
					if tc.wantEdgeID == "" || r["edge_id"] == tc.wantEdgeID {
						foundWarn = true
					}
				}
			}
			if !foundWarn {
				t.Fatalf("expected WARN log with reason=%q edge_id=%q, got: %s", tc.wantReason, tc.wantEdgeID, logBuf.String())
			}
		})
	}
}

func TestConcurrentReports(t *testing.T) {
	handler, _, _, _ := newTestServer(slog.LevelInfo)
	ids := []string{"edge1", "edge2", "edge3", "edge4"}

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id string, base int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				body := fmt.Sprintf(`{"edge_id":%q,"queue_len":%d,"cpu_util":%.2f,"ts":%d}`, id, i, float64(i)/100.0, base+i)
				req := httptest.NewRequest(http.MethodPost, "/report", strings.NewReader(body))
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)
				if rec.Code != http.StatusAccepted {
					t.Errorf("POST /report status = %d, want 202", rec.Code)
				}

				if i%10 == 0 {
					sReq := httptest.NewRequest(http.MethodGet, "/state", nil)
					sRec := httptest.NewRecorder()
					handler.ServeHTTP(sRec, sReq)
					if sRec.Code != http.StatusOK {
						t.Errorf("GET /state status = %d, want 200", sRec.Code)
					}
				}
			}
		}(ids[g%len(ids)], g*1000)
	}
	wg.Wait()

	req := httptest.NewRequest(http.MethodGet, "/state", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("final GET /state status = %d, want 200", rec.Code)
	}

	var state map[string]store.EdgeState
	if err := json.Unmarshal(rec.Body.Bytes(), &state); err != nil {
		t.Fatalf("invalid final /state JSON: %v", err)
	}
	for _, id := range ids {
		if state[id].Report == nil {
			t.Fatalf("expected report for %s after concurrent requests", id)
		}
	}
}

func TestLogsEndpoint(t *testing.T) {
	handler, _, logBuf, _ := newTestServer(slog.LevelInfo)

	// Empty buffer returns [].
	emptyRec := httptest.NewRecorder()
	handler.ServeHTTP(emptyRec, httptest.NewRequest(http.MethodGet, "/logs", nil))
	if emptyRec.Code != http.StatusOK || strings.TrimSpace(emptyRec.Body.String()) != "[]" {
		t.Fatalf("empty GET /logs = (%d, %q), want (200, [])", emptyRec.Code, emptyRec.Body.String())
	}

	// Report events land in buffer with edge_id when known, "controller" otherwise.
	okReq := httptest.NewRequest(http.MethodPost, "/report", strings.NewReader(`{"edge_id":"edge1","queue_len":4,"cpu_util":0.2,"ts":1}`))
	handler.ServeHTTP(httptest.NewRecorder(), okReq)
	badReq := httptest.NewRequest(http.MethodPost, "/report", strings.NewReader(`{"edge_id":"edge9","queue_len":1,"cpu_util":0.1,"ts":2}`))
	handler.ServeHTTP(httptest.NewRecorder(), badReq)

	// Seed additional entries to test level filtering and limit cap.
	for i := 0; i < 600; i++ {
		logBuf.Append(logs.Entry{TS: int64(100 + i), Level: "info", EdgeID: "edge2", Msg: fmt.Sprintf("info-%d", i)})
	}
	logBuf.Append(logs.Entry{TS: 900, Level: "warn", EdgeID: "edge2", Msg: "w"})
	logBuf.Append(logs.Entry{TS: 901, Level: "error", EdgeID: "edge2", Msg: "e"})

	// Filter by edge_id=controller returns the unknown edge rejection.
	ctrlRec := httptest.NewRecorder()
	handler.ServeHTTP(ctrlRec, httptest.NewRequest(http.MethodGet, "/logs?edge_id=controller", nil))
	if ctrlRec.Code != http.StatusOK {
		t.Fatalf("controller /logs status = %d, want 200", ctrlRec.Code)
	}
	var ctrlEntries []logs.Entry
	if err := json.Unmarshal(ctrlRec.Body.Bytes(), &ctrlEntries); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if len(ctrlEntries) != 1 || ctrlEntries[0].EdgeID != "controller" || ctrlEntries[0].Level != "warn" {
		t.Fatalf("unexpected controller entries: %+v", ctrlEntries)
	}

	// Filter by level=warn returns warn and error, newest last.
	lvlRec := httptest.NewRecorder()
	handler.ServeHTTP(lvlRec, httptest.NewRequest(http.MethodGet, "/logs?edge_id=edge2&level=warn", nil))
	if lvlRec.Code != http.StatusOK {
		t.Fatalf("level filter status = %d, want 200", lvlRec.Code)
	}
	var lvlEntries []logs.Entry
	if err := json.Unmarshal(lvlRec.Body.Bytes(), &lvlEntries); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if len(lvlEntries) != 2 || lvlEntries[0].Msg != "w" || lvlEntries[1].Msg != "e" {
		t.Fatalf("unexpected warn+ entries: %+v", lvlEntries)
	}

	// Limit above 500 is capped at 500.
	capRec := httptest.NewRecorder()
	handler.ServeHTTP(capRec, httptest.NewRequest(http.MethodGet, "/logs?edge_id=edge2&limit=999", nil))
	if capRec.Code != http.StatusOK {
		t.Fatalf("limit cap status = %d, want 200", capRec.Code)
	}
	var capEntries []logs.Entry
	if err := json.Unmarshal(capRec.Body.Bytes(), &capEntries); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if len(capEntries) != logs.MaxLimit {
		t.Fatalf("capped len = %d, want %d", len(capEntries), logs.MaxLimit)
	}
	if capEntries[len(capEntries)-1].Msg != "e" {
		t.Fatalf("expected newest entry last, got %+v", capEntries[len(capEntries)-1])
	}

	// Invalid level and limit return 400.
	for _, target := range []string{"/logs?level=trace", "/logs?limit=0", "/logs?limit=-3", "/logs?limit=abc"} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("GET %s status = %d, want 400", target, rec.Code)
		}
	}
}
