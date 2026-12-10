package service

import (
	"container/list"
	"sync"
	"time"
)

const (
	ownershipBurst          = 10
	ownershipRefillEvery    = 30 * time.Second
	ownershipTrackedUsers   = 10_000
	ownershipNewUsersPerSec = 20
)

// userRateLimiter is a token bucket per user, bounded like errtrack's store: a
// hard cap on tracked users, LRU eviction, and a bucket on the admission of
// users it does not track yet so evictions cannot be forced in a loop.
type userRateLimiter struct {
	mu       sync.Mutex
	users    map[string]*list.Element
	lru      *list.List
	capacity int
	burst    float64
	perSec   float64

	newTokens  float64
	newMax     float64
	newPerSec  float64
	newRefresh time.Time
}

type userBucket struct {
	user   string
	tokens float64
	last   time.Time
}

func newUserRateLimiter() *userRateLimiter {
	return &userRateLimiter{
		users:     make(map[string]*list.Element),
		lru:       list.New(),
		capacity:  ownershipTrackedUsers,
		burst:     ownershipBurst,
		perSec:    1 / ownershipRefillEvery.Seconds(),
		newTokens: ownershipNewUsersPerSec,
		newMax:    ownershipNewUsersPerSec,
		newPerSec: ownershipNewUsersPerSec,
	}
}

// Allow takes one token from userUID's bucket.
func (l *userRateLimiter) Allow(userUID string, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	if elem, ok := l.users[userUID]; ok {
		b := elem.Value.(*userBucket)
		b.tokens = refill(b.tokens, l.burst, l.perSec, now.Sub(b.last))
		b.last = now
		l.lru.MoveToFront(elem)
		if b.tokens < 1 {
			return false
		}
		b.tokens--
		return true
	}

	l.newTokens = refill(l.newTokens, l.newMax, l.newPerSec, now.Sub(l.newRefresh))
	l.newRefresh = now
	if l.newTokens < 1 {
		return false
	}
	l.newTokens--

	for len(l.users) >= l.capacity {
		back := l.lru.Back()
		if back == nil {
			break
		}
		l.lru.Remove(back)
		delete(l.users, back.Value.(*userBucket).user)
	}
	l.users[userUID] = l.lru.PushFront(&userBucket{user: userUID, tokens: l.burst - 1, last: now})
	return true
}

func refill(tokens, ceiling, perSec float64, elapsed time.Duration) float64 {
	if elapsed > 0 {
		tokens += elapsed.Seconds() * perSec
	}
	if tokens > ceiling {
		return ceiling
	}
	return tokens
}
