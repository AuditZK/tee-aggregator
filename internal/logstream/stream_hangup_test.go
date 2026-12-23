package logstream

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"go.uber.org/zap"
)

// A client that hangs up closes its channel while a log line is being sent:
// the send must not land on the closed channel, which panics the process.
func TestBroadcastSurvivesClientsHangingUp(t *testing.T) {
	s := NewServer(0, "synthetic-key", zap.NewNop())
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				s.Broadcast(LogEntry{Level: "info", Message: "tick"})
			}
		}
	}()
	for i := 0; i < 5000; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		req := httptest.NewRequest(http.MethodGet, "/logs/stream", nil).WithContext(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			s.handleStream(httptest.NewRecorder(), req)
		}()
		cancel()
		<-done
	}
	close(stop)
	wg.Wait()
}

// The listener is public up to the key check: a client that never finishes
// its headers, or idles, must be dropped. A read or write deadline would cut
// /logs/stream, which holds its response open.
func TestStreamListenerDropsSlowClients(t *testing.T) {
	s := NewServer(0, "synthetic-key", zap.NewNop())
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = s.Stop() }()
	if s.server.ReadHeaderTimeout <= 0 || s.server.IdleTimeout <= 0 || s.server.MaxHeaderBytes <= 0 {
		t.Errorf("header timeout %v, idle timeout %v, max header bytes %d", s.server.ReadHeaderTimeout, s.server.IdleTimeout, s.server.MaxHeaderBytes)
	}
	if s.server.ReadTimeout != 0 || s.server.WriteTimeout != 0 {
		t.Errorf("read timeout %v, write timeout %v would cut the stream", s.server.ReadTimeout, s.server.WriteTimeout)
	}
}
