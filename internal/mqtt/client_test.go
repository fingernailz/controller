package mqtt

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/fingernailz/controller/internal/logging"
	"github.com/fingernailz/controller/internal/logs"
	"github.com/fingernailz/controller/internal/store"
)

func newTestHandler(level slog.Level) (*Handler, *store.Store, *logs.Buffer, *bytes.Buffer) {
	var buf bytes.Buffer
	logger := logging.New(&buf, level)
	edgeStore := store.New(map[string]string{
		"edge1": "http://edge1:8001",
		"edge2": "http://edge2:8002",
		"edge3": "http://edge3:8003",
		"edge4": "http://edge4:8004",
	})
	logBuf := logs.New(100)
	return NewHandler(edgeStore, logBuf, logger), edgeStore, logBuf, &buf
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

func TestParseTopic(t *testing.T) {
	valid := []struct {
		topic    string
		wantID   string
		wantKind string
	}{
		{"edges/edge1/report", "edge1", "report"},
		{"edges/edge2/status", "edge2", "status"},
		{"edges/edge3/log", "edge3", "log"},
		{"edges/edge9/report", "edge9", "report"},
	}
	for _, tc := range valid {
		id, kind, ok := ParseTopic(tc.topic)
		if !ok || id != tc.wantID || kind != tc.wantKind {
			t.Fatalf("ParseTopic(%q) = (%q, %q, %v), want (%q, %q, true)", tc.topic, id, kind, ok, tc.wantID, tc.wantKind)
		}
	}

	invalid := []string{
		"",
		"edges/edge1",
		"edges//report",
		"edges/edge1/unknown",
		"other/edge1/report",
		"edges/edge1/report/extra",
	}
	for _, topic := range invalid {
		if _, _, ok := ParseTopic(topic); ok {
			t.Fatalf("ParseTopic(%q) expected ok=false, got true", topic)
		}
	}
}

func TestHandleMessageReportValid(t *testing.T) {
	h, s, logBuf, outBuf := newTestHandler(slog.LevelDebug)

	// edge_id omitted: taken from topic; zero values allowed.
	h.HandleMessage("edges/edge1/report", []byte(`{"queue_len":0,"cpu_util":0,"ts":1712345678}`))

	snap := s.Snapshot()
	if snap["edge1"].Report == nil {
		t.Fatalf("expected edge1 report to be stored")
	}
	want := store.Report{EdgeID: "edge1", QueueLen: 0, CPUUtil: 0, TS: 1712345678}
	if *snap["edge1"].Report != want {
		t.Fatalf("edge1 report = %+v, want %+v", *snap["edge1"].Report, want)
	}

	// matching edge_id in payload is also accepted.
	h.HandleMessage("edges/edge2/report", []byte(`{"edge_id":"edge2","queue_len":12,"cpu_util":0.6,"ts":1712345690}`))
	snap = s.Snapshot()
	if snap["edge2"].Report == nil || snap["edge2"].Report.QueueLen != 12 {
		t.Fatalf("expected edge2 report with queue_len=12, got %+v", snap["edge2"].Report)
	}

	foundDebug := false
	for _, r := range parseLogLines(t, outBuf) {
		if r["level"] == "DEBUG" && r["msg"] == "report accepted" && r["edge_id"] == "edge1" {
			foundDebug = true
		}
	}
	if !foundDebug {
		t.Fatalf("expected DEBUG report accepted log for edge1, got: %s", outBuf.String())
	}

	buffered := logBuf.Query(logs.Query{EdgeID: "edge1"})
	if len(buffered) != 1 || buffered[0].Level != "debug" {
		t.Fatalf("expected buffered debug event for edge1, got %+v", buffered)
	}
}

func TestHandleMessageReportValidationErrors(t *testing.T) {
	cases := []struct {
		name       string
		topic      string
		payload    string
		wantReason string
		wantEdgeID string
	}{
		{"invalid json", "edges/edge1/report", `{bad`, "invalid JSON", "edge1"},
		{"trailing json", "edges/edge1/report", `{"queue_len":1,"cpu_util":0.1,"ts":1}{}`, "invalid JSON", "edge1"},
		{"mismatched edge_id", "edges/edge1/report", `{"edge_id":"edge2","queue_len":1,"cpu_util":0.1,"ts":1}`, "mismatched edge_id", "edge1"},
		{"missing queue_len", "edges/edge1/report", `{"cpu_util":0.1,"ts":1}`, "missing field", "edge1"},
		{"missing cpu_util", "edges/edge1/report", `{"queue_len":1,"ts":1}`, "missing field", "edge1"},
		{"missing ts", "edges/edge1/report", `{"queue_len":1,"cpu_util":0.1}`, "missing field", "edge1"},
		{"unknown edge_id", "edges/edge9/report", `{"queue_len":1,"cpu_util":0.1,"ts":1}`, "unknown edge_id", "edge9"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, s, _, logBuf := newTestHandler(slog.LevelInfo)
			h.HandleMessage(tc.topic, []byte(tc.payload))

			for id, st := range s.Snapshot() {
				if st.Report != nil {
					t.Fatalf("expected no report stored for %s, got %+v", id, st.Report)
				}
			}

			foundWarn := false
			for _, r := range parseLogLines(t, logBuf) {
				if r["level"] == "WARN" && r["reason"] == tc.wantReason && r["edge_id"] == tc.wantEdgeID {
					foundWarn = true
				}
			}
			if !foundWarn {
				t.Fatalf("expected WARN log reason=%q edge_id=%q, got: %s", tc.wantReason, tc.wantEdgeID, logBuf.String())
			}
		})
	}
}

func TestHandleMessageStatus(t *testing.T) {
	h, s, logBuf, outBuf := newTestHandler(slog.LevelInfo)

	if s.Snapshot()["edge1"].Alive {
		t.Fatalf("expected edge1 alive=false initially")
	}

	h.HandleMessage("edges/edge1/status", []byte(" online \n"))
	if !s.Snapshot()["edge1"].Alive {
		t.Fatalf("expected edge1 alive=true after online status")
	}

	h.HandleMessage("edges/edge1/status", []byte("OFFLINE"))
	if s.Snapshot()["edge1"].Alive {
		t.Fatalf("expected edge1 alive=false after offline status")
	}

	h.HandleMessage("edges/edge1/status", []byte("online"))
	h.HandleMessage("edges/edge1/status", []byte("weird"))
	if !s.Snapshot()["edge1"].Alive {
		t.Fatalf("invalid status should not overwrite previous alive state")
	}

	h.HandleMessage("edges/edge9/status", []byte("online"))

	h.HandleMessage("bad/topic", []byte("online"))

	records := parseLogLines(t, outBuf)
	var sawInvalidStatus, sawUnknownEdge, sawInvalidTopic bool
	for _, r := range records {
		if r["level"] == "WARN" && r["reason"] == "invalid status" && r["edge_id"] == "edge1" {
			sawInvalidStatus = true
		}
		if r["level"] == "WARN" && r["reason"] == "unknown edge_id" && r["edge_id"] == "edge9" {
			sawUnknownEdge = true
		}
		if r["level"] == "WARN" && r["reason"] == "invalid topic" {
			sawInvalidTopic = true
		}
	}
	if !sawInvalidStatus || !sawUnknownEdge || !sawInvalidTopic {
		t.Fatalf("missing expected WARN logs (invalidStatus=%v unknownEdge=%v invalidTopic=%v): %s",
			sawInvalidStatus, sawUnknownEdge, sawInvalidTopic, outBuf.String())
	}

	edge1Logs := logBuf.Query(logs.Query{EdgeID: "edge1"})
	if len(edge1Logs) < 3 {
		t.Fatalf("expected edge1 status events in buffer, got %+v", edge1Logs)
	}
	ctrlLogs := logBuf.Query(logs.Query{EdgeID: logs.ControllerEdgeID})
	if len(ctrlLogs) != 1 || ctrlLogs[0].Level != "warn" {
		t.Fatalf("expected unknown edge status rejection under controller, got %+v", ctrlLogs)
	}
}

func TestHandleMessageLog(t *testing.T) {
	h, _, logBuf, outBuf := newTestHandler(slog.LevelInfo)

	h.HandleMessage("edges/edge1/log", []byte(`{"ts":1712345678,"level":"ERROR","msg":"cache write failed"}`))
	entries := logBuf.Query(logs.Query{EdgeID: "edge1"})
	if len(entries) != 1 {
		t.Fatalf("expected 1 buffered log for edge1, got %+v", entries)
	}
	if entries[0].TS != 1712345678 || entries[0].Level != "error" || entries[0].EdgeID != "edge1" || entries[0].Msg != "cache write failed" {
		t.Fatalf("unexpected buffered log entry: %+v", entries[0])
	}

	h.HandleMessage("edges/edge9/log", []byte(`{"ts":1712345679,"level":"warn","msg":"spoofed"}`))
	h.HandleMessage("edges/edge1/log", []byte(`{bad-json`))
	h.HandleMessage("edges/edge1/log", []byte(`{"ts":1712345680,"level":"trace","msg":"bad level"}`))

	if unknown := logBuf.Query(logs.Query{EdgeID: "edge9"}); len(unknown) != 0 {
		t.Fatalf("unknown edge log must not be stored under edge9, got %+v", unknown)
	}
	ctrl := logBuf.Query(logs.Query{EdgeID: logs.ControllerEdgeID})
	if len(ctrl) != 1 {
		t.Fatalf("expected unknown edge rejection recorded under controller, got %+v", ctrl)
	}

	var sawUnknown, sawInvalidJSON, sawInvalidLevel bool
	for _, r := range parseLogLines(t, outBuf) {
		if r["level"] == "WARN" && r["msg"] == "log rejected" {
			switch r["reason"] {
			case "unknown edge_id":
				if r["edge_id"] == "edge9" {
					sawUnknown = true
				}
			case "invalid JSON":
				sawInvalidJSON = true
			case "invalid level":
				sawInvalidLevel = true
			}
		}
	}
	if !sawUnknown || !sawInvalidJSON || !sawInvalidLevel {
		t.Fatalf("missing expected log rejection WARN lines (unknown=%v invalidJSON=%v invalidLevel=%v): %s",
			sawUnknown, sawInvalidJSON, sawInvalidLevel, outBuf.String())
	}
}

func TestHandleMessageConcurrent(t *testing.T) {
	h, s, _, _ := newTestHandler(slog.LevelInfo)
	ids := []string{"edge1", "edge2", "edge3", "edge4"}

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id string, base int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				status := "online"
				if i%2 == 1 {
					status = "offline"
				}
				h.HandleMessage("edges/"+id+"/status", []byte(status))
				payload := fmt.Sprintf(`{"queue_len":%d,"cpu_util":%.2f,"ts":%d}`, i, float64(i)/100.0, base+i)
				h.HandleMessage("edges/"+id+"/report", []byte(payload))
				_ = s.Snapshot()
			}
		}(ids[g%len(ids)], g*1000)
	}
	wg.Wait()

	snap := s.Snapshot()
	for _, id := range ids {
		if snap[id].Report == nil {
			t.Fatalf("expected non-nil report for %s after concurrent messages", id)
		}
	}
}

func TestNewClientValidation(t *testing.T) {
	h, _, _, _ := newTestHandler(slog.LevelInfo)
	invalid := []string{"", "localhost:1883", "http://broker:1883", "tcp://"}
	for _, u := range invalid {
		if _, err := NewClient(u, h, h.logger); err == nil {
			t.Fatalf("NewClient(%q) expected error, got nil", u)
		}
	}
	if _, err := NewClient("tcp://localhost:1883", h, h.logger); err != nil {
		t.Fatalf("NewClient(valid) unexpected error: %v", err)
	}
}
