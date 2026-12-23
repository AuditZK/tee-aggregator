package attestation

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"
)

// The attestation route is public: callers that find the cache expired share
// one run of snpguest instead of forking one each, and one of them hanging up
// does not fail the others.
func TestGetAttestationSharesOneRun(t *testing.T) {
	s := NewService(Options{DevMode: true, Logger: zap.NewNop()})
	var runs atomic.Int32
	release := make(chan struct{})
	s.generate = func(ctx context.Context, _ []byte) (*AttestationReport, error) {
		runs.Add(1)
		<-release
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return &AttestationReport{Platform: PlatformUnattestedDev}, nil
	}

	gone, hangUp := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	var failed atomic.Int32
	for i := 0; i < 20; i++ {
		ctx := context.Background()
		if i == 0 {
			ctx = gone
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if r, err := s.GetAttestation(ctx); err != nil || r == nil {
				failed.Add(1)
			}
		}()
	}
	time.Sleep(100 * time.Millisecond)
	hangUp()
	close(release)
	wg.Wait()

	if n := runs.Load(); n != 1 {
		t.Errorf("snpguest ran %d times for 20 concurrent callers, want 1", n)
	}
	if n := failed.Load(); n > 1 {
		t.Errorf("%d callers failed; only the one that hung up may", n)
	}
}
