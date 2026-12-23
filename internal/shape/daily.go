package shape

import (
	"sync"
	"time"
)

// Daily keeps the first position reading of each connection for the UTC day
// and answers every later call that day with it, so repeated calls cannot draw
// an intraday series. Only a successful read is kept, which bounds the map by
// the number of connections. Zero value ready.
type Daily struct {
	mu    sync.Mutex
	day   string
	byKey map[string]*Positions
}

// Get returns the day's reading for key, calling read when there is none yet.
func (d *Daily) Get(key string, now time.Time, read func() (*Positions, error)) (*Positions, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if day := now.UTC().Format("2006-01-02"); day != d.day || d.byKey == nil {
		d.day, d.byKey = day, map[string]*Positions{}
	}
	if p, ok := d.byKey[key]; ok {
		return p, nil
	}
	p, err := read()
	if err != nil {
		return nil, err
	}
	d.byKey[key] = p
	return p, nil
}
