package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"ocpp-server/internal/ocpp"
)

type config struct {
	ListenAddr      string
	APIKey          string
	WebhookURL      string
	WebhookSecret   string
	WebhookTimeout  time.Duration
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
	IdleTimeout     time.Duration
	ShutdownTimeout time.Duration
	MaxHeaderBytes  int
}

func main() {
	loadDotEnv(".env")

	cfg, err := loadConfig()
	if err != nil {
		log.Fatalf("configuration error: %v", err)
	}

	server := ocpp.NewServer(cfg.WebhookURL, cfg.WebhookSecret, int(cfg.WebhookTimeout/time.Second))

	mux := http.NewServeMux()

	mux.HandleFunc("/ocpp", func(w http.ResponseWriter, r *http.Request) {
		server.HandleWS(w, r)
	})

	mux.HandleFunc("/ocpp/", func(w http.ResponseWriter, r *http.Request) {
		cpID := strings.TrimPrefix(r.URL.Path, "/ocpp/")
		cpID = strings.Trim(cpID, "/")
		if cpID == "" {
			http.NotFound(w, r)
			return
		}
		q := r.URL.Query()
		q.Set("id", cpID)
		r.URL.RawQuery = q.Encode()
		server.HandleWS(w, r)
	})

	mux.HandleFunc("/v1/chargers/", func(w http.ResponseWriter, r *http.Request) {
		if !authorizeAPIKey(w, r, cfg.APIKey) {
			return
		}
		server.HandleChargerReadAPI(w, r)
	})

	mux.HandleFunc("/v1/commands/remote-start", func(w http.ResponseWriter, r *http.Request) {
		if !authorizeAPIKey(w, r, cfg.APIKey) {
			return
		}
		server.HandleRemoteStart(w, r)
	})

	mux.HandleFunc("/v1/commands/remote-stop", func(w http.ResponseWriter, r *http.Request) {
		if !authorizeAPIKey(w, r, cfg.APIKey) {
			return
		}
		server.HandleRemoteStop(w, r)
	})

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})

	if cfg.APIKey == "" {
		log.Println("warning: OCPP_SERVICE_API_KEY is empty, /v1 endpoints are not protected")
	}
	if cfg.WebhookURL == "" {
		log.Println("warning: BACKEND_OCPP_WEBHOOK_URL is empty, events will not be delivered")
	}
	if cfg.WebhookSecret != "" && cfg.WebhookURL == "" {
		log.Println("warning: OCPP_WEBHOOK_SECRET is set but BACKEND_OCPP_WEBHOOK_URL is empty")
	}

	httpServer := &http.Server{
		Addr:           cfg.ListenAddr,
		Handler:        mux,
		ReadTimeout:    cfg.ReadTimeout,
		WriteTimeout:   cfg.WriteTimeout,
		IdleTimeout:    cfg.IdleTimeout,
		MaxHeaderBytes: cfg.MaxHeaderBytes,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("ocpp-server listening on %s", cfg.ListenAddr)
		if serveErr := httpServer.ListenAndServe(); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			errCh <- serveErr
			return
		}
		close(errCh)
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	select {
	case serveErr := <-errCh:
		if serveErr != nil {
			log.Fatal(serveErr)
		}
		return
	case sig := <-sigCh:
		log.Printf("received signal %s, shutting down", sig)
	}

	ctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	if err := httpServer.Shutdown(ctx); err != nil {
		log.Printf("graceful shutdown failed: %v", err)
		if closeErr := httpServer.Close(); closeErr != nil {
			log.Printf("force close failed: %v", closeErr)
		}
	}
	<-errCh
}

func loadConfig() (config, error) {
	listenAddr := envOrDefault("OCPP_LISTEN_ADDR", ":8090")
	if _, _, err := net.SplitHostPort(listenAddr); err != nil {
		return config{}, fmt.Errorf("OCPP_LISTEN_ADDR must be in host:port format: %w", err)
	}

	webhookTimeoutSec, err := envInt("OCPP_HTTP_TIMEOUT_SEC", 10, 1, 300)
	if err != nil {
		return config{}, err
	}
	readTimeoutSec, err := envInt("OCPP_SERVER_READ_TIMEOUT_SEC", 10, 1, 300)
	if err != nil {
		return config{}, err
	}
	writeTimeoutSec, err := envInt("OCPP_SERVER_WRITE_TIMEOUT_SEC", 15, 1, 300)
	if err != nil {
		return config{}, err
	}
	idleTimeoutSec, err := envInt("OCPP_SERVER_IDLE_TIMEOUT_SEC", 60, 1, 600)
	if err != nil {
		return config{}, err
	}
	shutdownTimeoutSec, err := envInt("OCPP_SERVER_SHUTDOWN_TIMEOUT_SEC", 15, 1, 120)
	if err != nil {
		return config{}, err
	}
	maxHeaderBytes, err := envInt("OCPP_SERVER_MAX_HEADER_BYTES", 1<<20, 1024, 1<<24)
	if err != nil {
		return config{}, err
	}

	webhookURL := strings.TrimSpace(os.Getenv("BACKEND_OCPP_WEBHOOK_URL"))
	if webhookURL != "" {
		parsedURL, parseErr := url.Parse(webhookURL)
		if parseErr != nil || parsedURL.Host == "" {
			return config{}, fmt.Errorf("BACKEND_OCPP_WEBHOOK_URL must be a valid URL")
		}
		if parsedURL.Scheme != "http" && parsedURL.Scheme != "https" {
			return config{}, fmt.Errorf("BACKEND_OCPP_WEBHOOK_URL scheme must be http or https")
		}
	}

	return config{
		ListenAddr:      listenAddr,
		APIKey:          strings.TrimSpace(os.Getenv("OCPP_SERVICE_API_KEY")),
		WebhookURL:      webhookURL,
		WebhookSecret:   os.Getenv("OCPP_WEBHOOK_SECRET"),
		WebhookTimeout:  time.Duration(webhookTimeoutSec) * time.Second,
		ReadTimeout:     time.Duration(readTimeoutSec) * time.Second,
		WriteTimeout:    time.Duration(writeTimeoutSec) * time.Second,
		IdleTimeout:     time.Duration(idleTimeoutSec) * time.Second,
		ShutdownTimeout: time.Duration(shutdownTimeoutSec) * time.Second,
		MaxHeaderBytes:  maxHeaderBytes,
	}, nil
}

func envInt(key string, fallback int, min int, max int) (int, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback, nil
	}

	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer", key)
	}
	if n < min || n > max {
		return 0, fmt.Errorf("%s must be between %d and %d", key, min, max)
	}
	return n, nil
}

func envOrDefault(key string, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func loadDotEnv(path string) {
	file, err := os.Open(path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			log.Printf("warning: failed to open %s: %v", path, err)
		}
		return
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, "export ") {
			line = strings.TrimSpace(strings.TrimPrefix(line, "export "))
		}

		idx := strings.Index(line, "=")
		if idx <= 0 {
			continue
		}

		key := strings.TrimSpace(line[:idx])
		if key == "" {
			continue
		}
		value := strings.TrimSpace(line[idx+1:])
		value = strings.Trim(value, `"'`)

		// Keep explicit environment values as highest priority.
		if _, exists := os.LookupEnv(key); exists {
			continue
		}
		if err := os.Setenv(key, value); err != nil {
			log.Printf("warning: failed setting %s from %s: %v", key, path, err)
		}
	}

	if err := scanner.Err(); err != nil {
		log.Printf("warning: failed reading %s: %v", path, err)
	}
}

func authorizeAPIKey(w http.ResponseWriter, r *http.Request, apiKey string) bool {
	if apiKey == "" {
		return true
	}
	if r.Header.Get("X-API-Key") != apiKey {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return false
	}
	return true
}
