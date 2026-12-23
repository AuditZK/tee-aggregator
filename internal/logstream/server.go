package logstream

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/trackrecord/enclave/internal/attestation"
	"github.com/trackrecord/enclave/internal/errtrack"
	"go.uber.org/zap"
)

const maxBufferedLogs = 1000

// msgMethodNotAllowed is the canonical 405 reason string. QUAL-001:
// extracted to remove a 5-way duplication across handlers.
const msgMethodNotAllowed = "method not allowed"

// LogEntry represents a single log entry for streaming.
type LogEntry struct {
	Timestamp string                 `json:"timestamp"`
	Level     string                 `json:"level"`
	Message   string                 `json:"message"`
	Fields    map[string]interface{} `json:"fields,omitempty"`
}

// Server provides HTTP log streaming via SSE.
type Server struct {
	logger    *zap.Logger
	apiKey    string
	port      int
	attest    AttestationProvider
	clients   map[chan LogEntry]struct{}
	logs      []LogEntry
	mu        sync.RWMutex
	server    *http.Server
	tlsConfig *tls.Config // SEC-008: when set, Start uses ListenAndServeTLS
	corsOrigins string    // CORS-002: allowlist for browser-origin requests

	// errStore, when non-nil, backs the /errors/* endpoints. Wired
	// via SetErrorStore. Reads/writes go through s.mu (RLock for
	// read-mostly access on the hot path).
	errStore *errtrack.Store
}

// SetTLSConfig wires a TLS config for the log-stream listener (SEC-008).
// When nil, the server falls back to plaintext HTTP — only acceptable on
// localhost-only deployments. In production pass the same cert used by the
// REST server.
func (s *Server) SetTLSConfig(cfg *tls.Config) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tlsConfig = cfg
}

// SetCORSOrigins wires a comma-separated CORS allowlist used by
// corsMiddleware. Must be called before Start to take effect. Empty / "*"
// is permissive and only acceptable in development; ValidateCORSConfig in
// internal/server enforces the production constraint.
func (s *Server) SetCORSOrigins(origins string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.corsOrigins = origins
}

// AttestationProvider describes the subset used by the log server.
type AttestationProvider interface {
	GetAttestation(ctx context.Context) (*attestation.AttestationReport, error)
}

// NewServer creates a new log streaming server.
func NewServer(port int, apiKey string, logger *zap.Logger) *Server {
	return &Server{
		logger:  logger,
		apiKey:  apiKey,
		port:    port,
		clients: make(map[chan LogEntry]struct{}),
	}
}

// SetAttestationService configures attestation endpoints backing service.
func (s *Server) SetAttestationService(provider AttestationProvider) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.attest = provider
}

// Start starts the log streaming HTTP server.
func (s *Server) Start(ctx context.Context) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", s.handleHealth)
	mux.HandleFunc("/attestation", s.handleAttestation)
	mux.HandleFunc("/attestation/info", s.handleAttestationInfo)
	mux.HandleFunc("/logs", s.authMiddleware(s.handleLogs))
	mux.HandleFunc("/logs/stream", s.authMiddleware(s.handleStream))
	mux.HandleFunc("/logs/clear", s.authMiddleware(s.handleClear))
	s.registerErrorRoutes(mux)

	s.mu.RLock()
	tlsCfg := s.tlsConfig
	corsOrigins := s.corsOrigins
	s.mu.RUnlock()

	// No ReadTimeout or WriteTimeout: /logs/stream holds its response open.
	s.server = &http.Server{
		Addr:              fmt.Sprintf(":%d", s.port),
		Handler:           corsMiddleware(corsOrigins, mux),
		TLSConfig:         tlsCfg,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
		MaxHeaderBytes:    64 << 10,
	}

	s.logger.Info("log stream server starting",
		zap.Int("port", s.port),
		zap.Bool("tls", tlsCfg != nil),
	)
	go func() {
		var err error
		if tlsCfg != nil {
			// Certificates are already in tlsCfg, so empty strings here.
			err = s.server.ListenAndServeTLS("", "")
		} else {
			err = s.server.ListenAndServe()
		}
		if err != nil && err != http.ErrServerClosed {
			s.logger.Error("log stream server error", zap.Error(err))
		}
	}()

	return nil
}

// Stop gracefully stops the server.
func (s *Server) Stop() error {
	if s.server == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return s.server.Shutdown(ctx)
}

// BufferedLogs returns a defensive copy of the in-memory log buffer.
// Used by tests (notably the LOG-AUDIT-001 regression guard) and any
// future admin tooling that needs to inspect what was broadcast without
// going through the SSE endpoint.
func (s *Server) BufferedLogs() []LogEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]LogEntry, len(s.logs))
	copy(out, s.logs)
	return out
}

// Broadcast sends a log entry to all connected SSE clients and buffers it.
func (s *Server) Broadcast(entry LogEntry) {
	s.mu.Lock()
	s.logs = append(s.logs, entry)
	if len(s.logs) > maxBufferedLogs {
		s.logs = s.logs[len(s.logs)-maxBufferedLogs:]
	}

	// The send stays under the lock: a client that disconnects closes its
	// channel under it, and a send on a closed channel panics the process.
	for ch := range s.clients {
		select {
		case ch <- entry:
		default:
		}
	}
	s.mu.Unlock()
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, msgMethodNotAllowed, http.StatusMethodNotAllowed)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":  "ok",
		"service": "enclave-log-server",
	})
}

func (s *Server) handleAttestation(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, msgMethodNotAllowed, http.StatusMethodNotAllowed)
		return
	}

	s.mu.RLock()
	attest := s.attest
	s.mu.RUnlock()
	if attest == nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{
			"verified":      false,
			"enclave":       false,
			"sevSnpEnabled": false,
			"error":         "Failed to retrieve attestation",
			"timestamp":     time.Now().UTC().Format(time.RFC3339Nano),
		})
		return
	}

	report, err := attest.GetAttestation(r.Context())
	if err != nil {
		s.logger.Error("attestation endpoint failed", zap.Error(err))
		writeJSON(w, http.StatusInternalServerError, map[string]any{
			"verified":      false,
			"enclave":       false,
			"sevSnpEnabled": false,
			"error":         "Failed to retrieve attestation",
			"timestamp":     time.Now().UTC().Format(time.RFC3339Nano),
		})
		return
	}

	att := report.Attestation
	if att == nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"verified":        false,
			"enclave":         false,
			"sevSnpEnabled":   false,
			"measurement":     nil,
			"reportData":      nil,
			"platformVersion": nil,
			"timestamp":       time.Now().UTC().Format(time.RFC3339Nano),
		})
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"verified":        att.Verified,
		"enclave":         report.Platform == "sev-snp",
		"sevSnpEnabled":   att.SevSnpEnabled,
		"measurement":     att.Measurement,
		"reportData":      att.ReportData,
		"platformVersion": att.PlatformVersion,
		"errorMessage":    "",
		"timestamp":       time.Now().UTC().Format(time.RFC3339Nano),
	})
}

func (s *Server) handleAttestationInfo(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, msgMethodNotAllowed, http.StatusMethodNotAllowed)
		return
	}

	s.mu.RLock()
	attest := s.attest
	s.mu.RUnlock()
	if attest == nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{
			"error":     "Failed to retrieve attestation info",
			"timestamp": time.Now().UTC().Format(time.RFC3339Nano),
		})
		return
	}

	report, err := attest.GetAttestation(r.Context())
	if err != nil {
		s.logger.Error("attestation info endpoint failed", zap.Error(err))
		writeJSON(w, http.StatusInternalServerError, map[string]any{
			"error":     "Failed to retrieve attestation info",
			"timestamp": time.Now().UTC().Format(time.RFC3339Nano),
		})
		return
	}

	platform := "unknown"
	attestationMethod := "none"
	if report.Platform == "sev-snp" {
		platform = "AMD SEV-SNP"
		attestationMethod = "hardware"
	}
	sevSnpAvailable := report.Attestation != nil && report.Attestation.SevSnpEnabled

	writeJSON(w, http.StatusOK, map[string]any{
		"platform":          platform,
		"sevSnpAvailable":   sevSnpAvailable,
		"attestationMethod": attestationMethod,
		"timestamp":         time.Now().UTC().Format(time.RFC3339Nano),
	})
}

func (s *Server) handleLogs(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, msgMethodNotAllowed, http.StatusMethodNotAllowed)
		return
	}

	s.mu.RLock()
	logs := make([]LogEntry, len(s.logs))
	copy(logs, s.logs)
	s.mu.RUnlock()

	writeJSON(w, http.StatusOK, map[string]any{
		"logs":  logs,
		"count": len(logs),
	})
}

func (s *Server) handleStream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	// Register client
	ch := make(chan LogEntry, 100)
	s.mu.Lock()
	s.clients[ch] = struct{}{}
	s.mu.Unlock()

	// Cleanup on disconnect
	defer func() {
		s.mu.Lock()
		delete(s.clients, ch)
		s.mu.Unlock()
		close(ch)
	}()

	ctx := r.Context()
	for {
		select {
		case entry := <-ch:
			data, _ := json.Marshal(entry)
			fmt.Fprintf(w, "data: %s\n\n", data)
			flusher.Flush()
		case <-ctx.Done():
			return
		}
	}
}

func (s *Server) handleClear(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, msgMethodNotAllowed, http.StatusMethodNotAllowed)
		return
	}

	s.mu.Lock()
	s.logs = nil
	s.mu.Unlock()

	writeJSON(w, http.StatusOK, map[string]any{
		"success": true,
		"message": "Logs cleared",
	})
}

func (s *Server) authMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.apiKey == "" {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{
				"error": "Log server not configured. Set LOG_STREAM_API_KEY environment variable.",
			})
			return
		}

		// SEC-008: header-only. The query-param form used to leak keys into
		// access logs / browser history. Constant-time compare protects
		// against byte-by-byte timing attacks on a short key.
		key := r.Header.Get("X-Api-Key")
		if len(key) != len(s.apiKey) ||
			subtle.ConstantTimeCompare([]byte(key), []byte(s.apiKey)) != 1 {
			writeJSON(w, http.StatusUnauthorized, map[string]any{
				"error": "Invalid or missing API key. Provide X-Api-Key header.",
			})
			return
		}

		next(w, r)
	}
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}
