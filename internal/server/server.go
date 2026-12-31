package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/fingernailz/controller/internal/logging"
	"github.com/fingernailz/controller/internal/logs"
	"github.com/fingernailz/controller/internal/store"
)

const maxReportBodyBytes = 1 << 20

type Server struct {
	store  *store.Store
	logs   *logs.Buffer
	logger *slog.Logger
	mux    *http.ServeMux
}

func New(edgeStore *store.Store, logBuf *logs.Buffer, logger *slog.Logger) http.Handler {
	s := &Server{
		store:  edgeStore,
		logs:   logBuf,
		logger: logger,
		mux:    http.NewServeMux(),
	}

	s.mux.HandleFunc("GET /health", s.handleHealth)
	s.mux.HandleFunc("POST /report", s.handleReport)
	s.mux.HandleFunc("GET /state", s.handleState)
	s.mux.HandleFunc("GET /logs", s.handleLogs)

	return requestLogger(logger, s.mux)
}

func (s *Server) recordEvent(edgeID string, level string, msg string) {
	if s.logs == nil {
		return
	}
	target := logs.ControllerEdgeID
	if edgeID != "" && s.store.HasEdge(edgeID) {
		target = edgeID
	}
	s.logs.Append(logs.Entry{
		TS:     time.Now().Unix(),
		Level:  level,
		EdgeID: target,
		Msg:    msg,
	})
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"status":  "ok",
		"service": "controller",
	})
}

func (s *Server) handleReport(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxReportBodyBytes)

	report, vErr := store.DecodeReport(r.Body, "")
	if vErr != nil {
		attrs := []any{"reason", vErr.Reason}
		if vErr.Field != "" {
			attrs = append(attrs, "field", vErr.Field)
		}
		if vErr.EdgeID != "" {
			attrs = append(attrs, "edge_id", vErr.EdgeID)
		}
		s.logger.Warn("report rejected", attrs...)
		s.recordEvent(vErr.EdgeID, "warn", "report rejected: "+vErr.Msg)
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": vErr.Msg})
		return
	}

	if err := s.store.UpdateReport(report); err != nil {
		if errors.Is(err, store.ErrUnknownEdge) {
			s.logger.Warn("report rejected", "reason", "unknown edge_id", "edge_id", report.EdgeID)
			s.recordEvent(report.EdgeID, "warn", "report rejected: unknown edge_id "+report.EdgeID)
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "unknown edge_id"})
			return
		}
		s.logger.Error("failed to store report", "edge_id", report.EdgeID, "error", err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
		return
	}

	s.logger.Debug("report accepted",
		"edge_id", report.EdgeID,
		"queue_len", report.QueueLen,
		"cpu_util", report.CPUUtil,
	)
	s.recordEvent(report.EdgeID, "debug", fmt.Sprintf("report accepted (queue_len=%d cpu_util=%.2f)", report.QueueLen, report.CPUUtil))
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "accepted"})
}

func (s *Server) handleState(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.store.Snapshot())
}

func (s *Server) handleLogs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	query := logs.Query{
		EdgeID: strings.TrimSpace(q.Get("edge_id")),
		Limit:  logs.DefaultLimit,
	}

	if rawLevel := strings.TrimSpace(q.Get("level")); rawLevel != "" {
		minLevel, err := logging.ParseLevel(rawLevel)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid level: must be one of debug, info, warn, error"})
			return
		}
		query.MinLevel = minLevel
		query.HasLevel = true
	}

	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		n, err := strconv.Atoi(rawLimit)
		if err != nil || n < 1 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid limit: must be a positive integer"})
			return
		}
		if n > logs.MaxLimit {
			n = logs.MaxLimit
		}
		query.Limit = n
	}

	if s.logs == nil {
		writeJSON(w, http.StatusOK, []logs.Entry{})
		return
	}
	writeJSON(w, http.StatusOK, s.logs.Query(query))
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
