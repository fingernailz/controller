package mqtt

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"sync"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"

	"github.com/fingernailz/controller/internal/logs"
	"github.com/fingernailz/controller/internal/store"
)

const (
	TopicReport = "edges/+/report"
	TopicStatus = "edges/+/status"
	TopicLog    = "edges/+/log"

	clientID             = "edge-controller"
	connectRetryInterval = 2 * time.Second
	disconnectQuiesceMS  = 250
)

// ParseTopic extracts edge_id and message kind ("report", "status", or "log") from an MQTT topic.
func ParseTopic(topic string) (edgeID string, kind string, ok bool) {
	parts := strings.Split(topic, "/")
	if len(parts) != 3 || parts[0] != "edges" {
		return "", "", false
	}
	edgeID = strings.TrimSpace(parts[1])
	kind = parts[2]
	if edgeID == "" || (kind != "report" && kind != "status" && kind != "log") {
		return "", "", false
	}
	return edgeID, kind, true
}

// Handler processes incoming edge report, status, and log MQTT messages without requiring a broker.
type Handler struct {
	store  *store.Store
	logs   *logs.Buffer
	logger *slog.Logger
}

// NewHandler creates a Handler backed by edgeStore, logBuf, and logger.
func NewHandler(edgeStore *store.Store, logBuf *logs.Buffer, logger *slog.Logger) *Handler {
	return &Handler{
		store:  edgeStore,
		logs:   logBuf,
		logger: logger,
	}
}

func (h *Handler) recordEvent(edgeID string, level string, msg string) {
	if h.logs == nil {
		return
	}
	target := logs.ControllerEdgeID
	if edgeID != "" && h.store.HasEdge(edgeID) {
		target = edgeID
	}
	h.logs.Append(logs.Entry{
		TS:     time.Now().Unix(),
		Level:  level,
		EdgeID: target,
		Msg:    msg,
	})
}

// HandleMessage routes a single MQTT message to the report, status, or log handler.
func (h *Handler) HandleMessage(topic string, payload []byte) {
	edgeID, kind, ok := ParseTopic(topic)
	if !ok {
		h.logger.Warn("mqtt message rejected", "reason", "invalid topic", "topic", topic)
		return
	}

	switch kind {
	case "report":
		h.handleReport(edgeID, payload)
	case "status":
		h.handleStatus(edgeID, payload)
	case "log":
		h.handleLog(edgeID, payload)
	}
}

func (h *Handler) handleReport(edgeID string, payload []byte) {
	report, vErr := store.DecodeReport(bytes.NewReader(payload), edgeID)
	if vErr != nil {
		attrs := []any{"reason", vErr.Reason, "edge_id", edgeID}
		if vErr.Field != "" {
			attrs = append(attrs, "field", vErr.Field)
		}
		h.logger.Warn("report rejected", attrs...)
		h.recordEvent(edgeID, "warn", "report rejected: "+vErr.Msg)
		return
	}

	if err := h.store.UpdateReport(report); err != nil {
		if errors.Is(err, store.ErrUnknownEdge) {
			h.logger.Warn("report rejected", "reason", "unknown edge_id", "edge_id", report.EdgeID)
			h.recordEvent(report.EdgeID, "warn", "report rejected: unknown edge_id "+report.EdgeID)
			return
		}
		h.logger.Error("failed to store report", "edge_id", report.EdgeID, "error", err.Error())
		return
	}

	h.logger.Debug("report accepted",
		"edge_id", report.EdgeID,
		"queue_len", report.QueueLen,
		"cpu_util", report.CPUUtil,
	)
	h.recordEvent(report.EdgeID, "debug", fmt.Sprintf("report accepted (queue_len=%d cpu_util=%.2f)", report.QueueLen, report.CPUUtil))
}

func (h *Handler) handleStatus(edgeID string, payload []byte) {
	var alive bool
	switch strings.ToLower(strings.TrimSpace(string(payload))) {
	case "online":
		alive = true
	case "offline":
		alive = false
	default:
		h.logger.Warn("status rejected", "reason", "invalid status", "edge_id", edgeID)
		h.recordEvent(edgeID, "warn", "status rejected: invalid status")
		return
	}

	if err := h.store.SetAlive(edgeID, alive); err != nil {
		if errors.Is(err, store.ErrUnknownEdge) {
			h.logger.Warn("status rejected", "reason", "unknown edge_id", "edge_id", edgeID)
			h.recordEvent(edgeID, "warn", "status rejected: unknown edge_id "+edgeID)
			return
		}
		h.logger.Error("failed to update status", "edge_id", edgeID, "error", err.Error())
		return
	}

	h.logger.Info("edge status updated", "edge_id", edgeID, "alive", alive)
	if alive {
		h.recordEvent(edgeID, "info", "edge went online")
	} else {
		h.recordEvent(edgeID, "warn", "edge went offline")
	}
}

func (h *Handler) handleLog(edgeID string, payload []byte) {
	if !h.store.HasEdge(edgeID) {
		h.logger.Warn("log rejected", "reason", "unknown edge_id", "edge_id", edgeID)
		h.recordEvent("", "warn", "log rejected: unknown edge_id "+edgeID)
		return
	}

	entry, vErr := logs.DecodeLog(bytes.NewReader(payload), edgeID)
	if vErr != nil {
		attrs := []any{"reason", vErr.Reason, "edge_id", edgeID}
		if vErr.Field != "" {
			attrs = append(attrs, "field", vErr.Field)
		}
		h.logger.Warn("log rejected", attrs...)
		h.recordEvent(edgeID, "warn", "log rejected: "+vErr.Msg)
		return
	}

	if h.logs != nil {
		h.logs.Append(entry)
	}
}

// Client manages the MQTT broker connection, auto-reconnect, and subscriptions.
type Client struct {
	brokerURL string
	client    paho.Client
	logger    *slog.Logger
	closeOnce sync.Once
	done      chan struct{}
}

// NewClient validates brokerURL and constructs a reconnecting MQTT client wired to handler.
func NewClient(brokerURL string, handler *Handler, logger *slog.Logger) (*Client, error) {
	brokerURL = strings.TrimSpace(brokerURL)
	parsed, err := url.Parse(brokerURL)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, fmt.Errorf("invalid MQTT_BROKER_URL %q: must include scheme and host", brokerURL)
	}
	switch parsed.Scheme {
	case "tcp", "mqtt", "ssl", "tls", "ws", "wss":
	default:
		return nil, fmt.Errorf("invalid MQTT_BROKER_URL %q: unsupported scheme %q", brokerURL, parsed.Scheme)
	}

	c := &Client{
		brokerURL: brokerURL,
		logger:    logger,
		done:      make(chan struct{}),
	}

	msgHandler := func(_ paho.Client, msg paho.Message) {
		handler.HandleMessage(msg.Topic(), msg.Payload())
	}

	opts := paho.NewClientOptions().
		AddBroker(brokerURL).
		SetClientID(clientID).
		SetCleanSession(true).
		SetAutoReconnect(true).
		SetConnectRetry(true).
		SetConnectRetryInterval(connectRetryInterval).
		SetDefaultPublishHandler(msgHandler).
		SetOnConnectHandler(func(pc paho.Client) {
			logger.Info("mqtt connected", "broker", brokerURL)
			for _, topic := range []string{TopicReport, TopicStatus, TopicLog} {
				tok := pc.Subscribe(topic, 1, msgHandler)
				if !tok.WaitTimeout(5 * time.Second) {
					logger.Error("mqtt subscribe timed out", "broker", brokerURL, "topic", topic)
					continue
				}
				if err := tok.Error(); err != nil {
					logger.Error("mqtt subscribe failed", "broker", brokerURL, "topic", topic, "error", err.Error())
					continue
				}
				logger.Info("mqtt subscribed", "broker", brokerURL, "topic", topic)
			}
		}).
		SetConnectionLostHandler(func(_ paho.Client, err error) {
			logger.Warn("mqtt disconnected", "broker", brokerURL, "error", err.Error())
		}).
		SetReconnectingHandler(func(_ paho.Client, _ *paho.ClientOptions) {
			logger.Info("mqtt reconnecting", "broker", brokerURL)
		})

	c.client = paho.NewClient(opts)
	return c, nil
}

// Start initiates the MQTT connection in the background so HTTP serving is not blocked.
func (c *Client) Start() {
	go func() {
		tok := c.client.Connect()
		for !tok.WaitTimeout(time.Second) {
			select {
			case <-c.done:
				return
			default:
			}
		}
		if err := tok.Error(); err != nil {
			c.logger.Error("mqtt connect failed", "broker", c.brokerURL, "error", err.Error())
		}
	}()
}

// Close disconnects cleanly from the broker.
func (c *Client) Close() {
	c.closeOnce.Do(func() {
		close(c.done)
		if c.client.IsConnected() {
			c.client.Disconnect(disconnectQuiesceMS)
			c.logger.Info("mqtt disconnected", "broker", c.brokerURL, "reason", "shutdown")
		}
	})
}
