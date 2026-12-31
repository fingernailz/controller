package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
	"sync"
)

// ErrUnknownEdge is returned when a report or status references an edge_id not in the static edge list.
var ErrUnknownEdge = errors.New("unknown edge_id")

// ValidationError describes a rejected report payload.
type ValidationError struct {
	Reason string
	Field  string
	EdgeID string
	Msg    string
}

func (e *ValidationError) Error() string {
	return e.Msg
}

type reportPayload struct {
	EdgeID   *string  `json:"edge_id"`
	QueueLen *int     `json:"queue_len"`
	CPUUtil  *float64 `json:"cpu_util"`
	TS       *int64   `json:"ts"`
}

// Report holds the latest telemetry payload reported by an edge node.
type Report struct {
	EdgeID   string  `json:"edge_id"`
	QueueLen int     `json:"queue_len"`
	CPUUtil  float64 `json:"cpu_util"`
	TS       int64   `json:"ts"`
}

// EdgeState represents a configured edge node, its online status, and its latest report.
type EdgeState struct {
	URL    string  `json:"url"`
	Alive  bool    `json:"alive"`
	Report *Report `json:"report"`
}

// Store holds the static edge inventory, online status, and latest report per edge, guarded by a mutex.
type Store struct {
	mu    sync.RWMutex
	edges map[string]EdgeState
}

// DecodeReport decodes and validates a report JSON payload.
// When topicEdgeID is non-empty (MQTT), edge_id is taken from the topic and an
// optional payload edge_id must match it. When empty (HTTP), edge_id is required
// in the JSON body.
func DecodeReport(r io.Reader, topicEdgeID string) (Report, *ValidationError) {
	topicEdgeID = strings.TrimSpace(topicEdgeID)

	var p reportPayload
	dec := json.NewDecoder(r)
	if err := dec.Decode(&p); err != nil {
		return Report{}, &ValidationError{
			Reason: "invalid JSON",
			EdgeID: topicEdgeID,
			Msg:    "invalid JSON",
		}
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return Report{}, &ValidationError{
			Reason: "invalid JSON",
			EdgeID: topicEdgeID,
			Msg:    "invalid JSON",
		}
	}

	bodyEdgeID := ""
	if p.EdgeID != nil {
		bodyEdgeID = strings.TrimSpace(*p.EdgeID)
	}

	var edgeID string
	if topicEdgeID != "" {
		if bodyEdgeID != "" && bodyEdgeID != topicEdgeID {
			return Report{}, &ValidationError{
				Reason: "mismatched edge_id",
				EdgeID: topicEdgeID,
				Msg:    "edge_id does not match topic",
			}
		}
		edgeID = topicEdgeID
	} else {
		if bodyEdgeID == "" {
			return Report{}, &ValidationError{
				Reason: "missing field",
				Field:  "edge_id",
				Msg:    "missing field: edge_id",
			}
		}
		edgeID = bodyEdgeID
	}

	if p.QueueLen == nil {
		return Report{}, &ValidationError{
			Reason: "missing field",
			Field:  "queue_len",
			EdgeID: edgeID,
			Msg:    "missing field: queue_len",
		}
	}
	if p.CPUUtil == nil {
		return Report{}, &ValidationError{
			Reason: "missing field",
			Field:  "cpu_util",
			EdgeID: edgeID,
			Msg:    "missing field: cpu_util",
		}
	}
	if p.TS == nil {
		return Report{}, &ValidationError{
			Reason: "missing field",
			Field:  "ts",
			EdgeID: edgeID,
			Msg:    "missing field: ts",
		}
	}

	return Report{
		EdgeID:   edgeID,
		QueueLen: *p.QueueLen,
		CPUUtil:  *p.CPUUtil,
		TS:       *p.TS,
	}, nil
}

// ParseEdges parses a comma-separated EDGES string of the form "edge1=http://edge1:8001,...". env variables
func ParseEdges(raw string) (map[string]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, errors.New("EDGES environment variable is required")
	}

	result := make(map[string]string)
	for _, entry := range strings.Split(trimmed, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			return nil, fmt.Errorf("malformed EDGES value %q: empty entry", raw)
		}

		id, rawURL, ok := strings.Cut(entry, "=")
		if !ok {
			return nil, fmt.Errorf("malformed EDGES entry %q: expected id=url", entry)
		}

		id = strings.TrimSpace(id)
		rawURL = strings.TrimSpace(rawURL)
		if id == "" {
			return nil, fmt.Errorf("malformed EDGES entry %q: empty edge id", entry)
		}
		if rawURL == "" {
			return nil, fmt.Errorf("malformed EDGES entry %q: empty url", entry)
		}
		if _, exists := result[id]; exists {
			return nil, fmt.Errorf("duplicate edge id %q in EDGES", id)
		}

		parsed, err := url.Parse(rawURL)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
			return nil, fmt.Errorf("invalid url %q for edge %q: must be an http or https URL with host", rawURL, id)
		}

		result[id] = rawURL
	}

	return result, nil
}

// New constructs a Store initialized with the given edge ID -> URL map, offline, and with no reports yet.
func New(edges map[string]string) *Store {
	entries := make(map[string]EdgeState, len(edges))
	for id, edgeURL := range edges {
		entries[id] = EdgeState{URL: edgeURL, Alive: false, Report: nil}
	}
	return &Store{edges: entries}
}

// UpdateReport stores the latest report for a known edge, returning ErrUnknownEdge otherwise.
func (s *Store) UpdateReport(r Report) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry, ok := s.edges[r.EdgeID]
	if !ok {
		return ErrUnknownEdge
	}

	copied := r
	entry.Report = &copied
	s.edges[r.EdgeID] = entry
	return nil
}

// SetAlive updates the online/offline status for a known edge, returning ErrUnknownEdge otherwise.
func (s *Store) SetAlive(edgeID string, alive bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry, ok := s.edges[edgeID]
	if !ok {
		return ErrUnknownEdge
	}

	entry.Alive = alive
	s.edges[edgeID] = entry
	return nil
}

// Snapshot returns a copy of the current edge states keyed by edge ID.
func (s *Store) Snapshot() map[string]EdgeState {
	s.mu.RLock()
	defer s.mu.RUnlock()

	snap := make(map[string]EdgeState, len(s.edges))
	for id, entry := range s.edges {
		var reportCopy *Report
		if entry.Report != nil {
			r := *entry.Report
			reportCopy = &r
		}
		snap[id] = EdgeState{
			URL:    entry.URL,
			Alive:  entry.Alive,
			Report: reportCopy,
		}
	}
	return snap
}

// HasEdge reports whether edgeID is in the static edge list.
func (s *Store) HasEdge(edgeID string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()

	_, ok := s.edges[edgeID]
	return ok
}

// EdgeURLs returns a copy of the configured edge ID to URL mapping.
func (s *Store) EdgeURLs() map[string]string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	urls := make(map[string]string, len(s.edges))
	for id, entry := range s.edges {
		urls[id] = entry.URL
	}
	return urls
}
