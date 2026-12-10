package service

import (
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestUserRateLimiterRefills(t *testing.T) {
	l := newUserRateLimiter()
	for i := 0; i < ownershipBurst; i++ {
		if !l.Allow(testOwner, ownershipNow) {
			t.Fatalf("call %d refused inside the burst", i)
		}
	}
	if l.Allow(testOwner, ownershipNow) {
		t.Fatal("call past the burst allowed")
	}
	if !l.Allow(testOwner, ownershipNow.Add(ownershipRefillEvery)) {
		t.Fatal("no token after one refill period")
	}
}

func TestUserRateLimiterBoundsTrackedUsers(t *testing.T) {
	l := newUserRateLimiter()
	l.capacity = 4
	at := ownershipNow
	for i := 0; i < 50; i++ {
		at = at.Add(time.Second)
		l.Allow("user_synthetic_"+strconv.Itoa(i), at)
	}
	if len(l.users) > l.capacity || l.lru.Len() != len(l.users) {
		t.Errorf("tracked %d users (lru %d), cap %d", len(l.users), l.lru.Len(), l.capacity)
	}
}

func TestUserRateLimiterThrottlesNewUsers(t *testing.T) {
	l := newUserRateLimiter()
	admitted := 0
	for i := 0; i < ownershipNewUsersPerSec*3; i++ {
		if l.Allow("user_synthetic_"+strconv.Itoa(i), ownershipNow) {
			admitted++
		}
	}
	if admitted != ownershipNewUsersPerSec {
		t.Errorf("admitted %d new users in one instant, want %d", admitted, ownershipNewUsersPerSec)
	}
}

func TestUserRateLimiterConcurrent(t *testing.T) {
	l := newUserRateLimiter()
	var allowed atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				if l.Allow(testOwner, ownershipNow) {
					allowed.Add(1)
				}
				l.Allow("user_synthetic_"+strconv.Itoa(g), ownershipNow)
			}
		}(g)
	}
	wg.Wait()
	if got := allowed.Load(); got != ownershipBurst {
		t.Errorf("allowed %d calls for one user, want %d", got, ownershipBurst)
	}
}
