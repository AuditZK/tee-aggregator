package errtrack

import (
	"sync"
	"testing"
)

// A subscriber that cancels closes its channel while an event is being sent:
// the send must not land on the closed channel, which panics the process.
func TestBroadcastSurvivesSubscribersCancelling(t *testing.T) {
	s := NewStore(0, 0)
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
				s.broadcast(StreamEvent{GroupID: "synthetic"})
			}
		}
	}()
	for i := 0; i < 1000; i++ {
		_, cancel := s.Subscribe(1)
		cancel()
	}
	close(stop)
	wg.Wait()
}
