package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/fingernailz/controller/internal/logging"
	"github.com/fingernailz/controller/internal/logs"
	"github.com/fingernailz/controller/internal/mqtt"
	"github.com/fingernailz/controller/internal/server"
	"github.com/fingernailz/controller/internal/store"
)

const (
	serviceName     = "controller"
	defaultPort     = 8100
	shutdownTimeout = 10 * time.Second
)

func main() {
	rawLevel := strings.ToLower(strings.TrimSpace(os.Getenv("LOG_LEVEL")))
	if rawLevel == "" {
		rawLevel = "info"
	}

	level, err := logging.ParseLevel(rawLevel)
	if err != nil {
		fallback := logging.New(os.Stdout, slog.LevelInfo)
		fallback.Error("startup failed", "service", serviceName, "error", err.Error())
		os.Exit(1)
	}

	logger := logging.New(os.Stdout, level)
	slog.SetDefault(logger)

	port, err := parsePort(os.Getenv("PORT"))
	if err != nil {
		logger.Error("startup failed", "service", serviceName, "error", err.Error())
		os.Exit(1)
	}

	edges, err := store.ParseEdges(os.Getenv("EDGES"))
	if err != nil {
		logger.Error("startup failed", "service", serviceName, "error", err.Error())
		os.Exit(1)
	}

	logsBufferSize, err := logs.ParseBufferSize(os.Getenv("LOGS_BUFFER_SIZE"))
	if err != nil {
		logger.Error("startup failed", "service", serviceName, "error", err.Error())
		os.Exit(1)
	}

	edgeStore := store.New(edges)
	logBuf := logs.New(logsBufferSize)
	handler := server.New(edgeStore, logBuf, logger)

	brokerURL := strings.TrimSpace(os.Getenv("MQTT_BROKER_URL"))
	var mqttClient *mqtt.Client
	if brokerURL != "" {
		mqttHandler := mqtt.NewHandler(edgeStore, logBuf, logger)
		mqttClient, err = mqtt.NewClient(brokerURL, mqttHandler, logger)
		if err != nil {
			logger.Error("startup failed", "service", serviceName, "error", err.Error())
			os.Exit(1)
		}
		mqttClient.Start()
	} else {
		logger.Info("mqtt disabled", "service", serviceName, "reason", "MQTT_BROKER_URL not set")
	}

	srv := &http.Server{
		Addr:              ":" + strconv.Itoa(port),
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
	}

	logger.Info("starting server",
		"service", serviceName,
		"port", port,
		"log_level", rawLevel,
		"edges", edgeStore.EdgeURLs(),
		"mqtt_broker", brokerURL,
		"logs_buffer_size", logsBufferSize,
	)

	errCh := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	select {
	case err := <-errCh:
		if mqttClient != nil {
			mqttClient.Close()
		}
		if err != nil {
			logger.Error("server error", "service", serviceName, "error", err.Error())
			os.Exit(1)
		}
	case <-sigCtx.Done():
		logger.Info("shutting down gracefully", "service", serviceName)
		if mqttClient != nil {
			mqttClient.Close()
		}
		ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()

		if err := srv.Shutdown(ctx); err != nil {
			logger.Error("graceful shutdown failed", "service", serviceName, "error", err.Error())
			os.Exit(1)
		}
		logger.Info("server stopped", "service", serviceName)
	}
}

func parsePort(raw string) (int, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return defaultPort, nil
	}
	port, err := strconv.Atoi(trimmed)
	if err != nil || port < 1 || port > 65535 {
		return 0, errors.New("PORT must be an integer between 1 and 65535")
	}
	return port, nil
}
