package logs

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"

	"github.com/fingernailz/controller/internal/logging"
)

const (
	DefaultBufferSize = 1000
	DefaultLimit      = 200
	MaxLimit          = 500
	ControllerEdgeID  = "controller"
)

// Entry is a single structured log record returned by GET /logs.
type Entry struct {
	TS     int64  `json:"ts"`
	Level  string `json:"level"`
	EdgeID string `json:"edge_id"`
	Msg    string `json:"msg"`
}

// Query filters entries returned from Buffer.Query.
type Query struct {
	EdgeID   string
	MinLevel slog.Level
	HasLevel bool
	Limit    int
}

// ValidationError describes a rejected MQTT log payload.
type ValidationError struct {
	Reason string
	Field  string
	Msg    string
}

func (e *ValidationError) Error() string {
	return e.Msg
}

type logPayload struct {
	TS    *int64  `json:"ts"`
	Level *string `json:"level"`
	Msg   *string `json:"msg"`
}

// Buffer is a bounded, mutex-guarded in-memory ring buffer of log entries.
type Buffer struct {
	mu      sync.RWMutex
	entries []Entry
	head    int
	count   int
	cap     int
}

// New returns a Buffer holding up to capacity entries (defaults to DefaultBufferSize if <= 0).
func New(capacity int) *Buffer {
	if capacity <= 0 {
		capacity = DefaultBufferSize
	}
	return &Buffer{
		entries: make([]Entry, capacity),
		cap:     capacity,
	}
}

// ParseBufferSize parses LOGS_BUFFER_SIZE, defaulting to DefaultBufferSize when empty.
func ParseBufferSize(raw string) (int, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return DefaultBufferSize, nil
	}
	n, err := strconv.Atoi(trimmed)
	if err != nil || n < 1 {
		return 0, errors.New("LOGS_BUFFER_SIZE must be a positive integer")
	}
	return n, nil
}

// NormalizeLevel validates and normalizes a log level string to lowercase.
func NormalizeLevel(raw string) (string, slog.Level, error) {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	if trimmed == "" {
		return "", 0, errors.New("level is required")
	}
	lvl, err := logging.ParseLevel(trimmed)
	if err != nil {
		return "", 0, err
	}
	return trimmed, lvl, nil
}

// DecodeLog decodes and validates an MQTT log JSON payload: {"ts","level","msg"}.
func DecodeLog(r io.Reader, edgeID string) (Entry, *ValidationError) {
	var p logPayload
	dec := json.NewDecoder(r)
	if err := dec.Decode(&p); err != nil {
		return Entry{}, &ValidationError{Reason: "invalid JSON", Msg: "invalid JSON"}
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return Entry{}, &ValidationError{Reason: "invalid JSON", Msg: "invalid JSON"}
	}

	if p.TS == nil {
		return Entry{}, &ValidationError{Reason: "missing field", Field: "ts", Msg: "missing field: ts"}
	}
	if p.Level == nil || strings.TrimSpace(*p.Level) == "" {
		return Entry{}, &ValidationError{Reason: "missing field", Field: "level", Msg: "missing field: level"}
	}
	normLevel, _, err := NormalizeLevel(*p.Level)
	if err != nil {
		return Entry{}, &ValidationError{Reason: "invalid level", Field: "level", Msg: err.Error()}
	}
	if p.Msg == nil || strings.TrimSpace(*p.Msg) == "" {
		return Entry{}, &ValidationError{Reason: "missing field", Field: "msg", Msg: "missing field: msg"}
	}

	return Entry{
		TS:     *p.TS,
		Level:  normLevel,
		EdgeID: strings.TrimSpace(edgeID),
		Msg:    *p.Msg,
	}, nil
}

// Append adds an entry to the ring buffer, overwriting the oldest entry when full.
func (b *Buffer) Append(e Entry) {
	normLevel := strings.ToLower(strings.TrimSpace(e.Level))
	if normLevel == "" {
		normLevel = "info"
	}
	e.Level = normLevel
	if strings.TrimSpace(e.EdgeID) == "" {
		e.EdgeID = ControllerEdgeID
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if b.count < b.cap {
		idx := (b.head + b.count) % b.cap
		b.entries[idx] = e
		b.count++
		return
	}

	b.entries[b.head] = e
	b.head = (b.head + 1) % b.cap
}

// Query returns matching entries ordered oldest first (newest last).
func (b *Buffer) Query(q Query) []Entry {
	limit := q.Limit
	if limit <= 0 {
		limit = DefaultLimit
	}
	if limit > MaxLimit {
		limit = MaxLimit
	}

	b.mu.RLock()
	defer b.mu.RUnlock()

	matches := make([]Entry, 0)
	for i := 0; i < b.count; i++ {
		e := b.entries[(b.head+i)%b.cap]
		if q.EdgeID != "" && e.EdgeID != q.EdgeID {
			continue
		}
		if q.HasLevel {
			lvl, err := logging.ParseLevel(e.Level)
			if err != nil || lvl < q.MinLevel {
				continue
			}
		}
		matches = append(matches, e)
	}

	if len(matches) > limit {
		matches = matches[len(matches)-limit:]
	}
	return matches
}
