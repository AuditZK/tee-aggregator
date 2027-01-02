package connector

import (
	"regexp"
	"sync"
	"time"
)

const (
	// Long enough for the connections of one query, importing side by side, to
	// reach the same month.
	flexPeriodTTL      = 15 * time.Minute
	flexPeriodMaxBytes = 64 << 20
)

// flexPeriods keeps the past statements that cover several accounts, so the
// connections sharing a query read a year once instead of once each on a token
// IBKR rate-limits.
var flexPeriods = &flexPeriodCache{entries: map[string]flexPeriod{}}

type flexPeriod struct {
	report []byte
	at     time.Time
}

type flexPeriodCache struct {
	mu      sync.Mutex
	entries map[string]flexPeriod
	bytes   int
}

func (c *flexPeriodCache) get(key string, now time.Time) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.expire(now)
	e, ok := c.entries[key]
	return e.report, ok
}

func (c *flexPeriodCache) put(key string, report []byte, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.expire(now)
	c.drop(key)
	if len(report) > flexPeriodMaxBytes {
		return
	}
	for c.bytes+len(report) > flexPeriodMaxBytes {
		oldest := ""
		for k, e := range c.entries {
			if oldest == "" || e.at.Before(c.entries[oldest].at) {
				oldest = k
			}
		}
		c.drop(oldest)
	}
	c.entries[key] = flexPeriod{report: report, at: now}
	c.bytes += len(report)
}

func (c *flexPeriodCache) expire(now time.Time) {
	for k, e := range c.entries {
		if now.Sub(e.at) >= flexPeriodTTL {
			c.drop(k)
		}
	}
}

func (c *flexPeriodCache) drop(key string) {
	c.bytes -= len(c.entries[key].report)
	delete(c.entries, key)
}

var flexStatementAccount = regexp.MustCompile(`<FlexStatement\s[^>]*accountId="([^"]*)"`)

func carriesSeveralAccounts(report []byte) bool {
	first := ""
	for n, m := range flexStatementAccount.FindAllSubmatch(report, -1) {
		if n == 0 {
			first = string(m[1])
		} else if string(m[1]) != first {
			return true
		}
	}
	return false
}
