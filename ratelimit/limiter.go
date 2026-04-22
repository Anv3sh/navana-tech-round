package ratelimit

import "time"

// Limiter is a token-bucket rate limiter driven by a time.Ticker.
// It refills one token per tick up to burstSize capacity.
// Allow() is non-blocking: if no token is available it returns false immediately,
// keeping handler latency predictable under load.
type Limiter struct {
	tokens chan struct{}
	ticker *time.Ticker
	quit   chan struct{} // not used
}

// New creates a Limiter that allows ratePerSec requests per second
// with a maximum burst of burstSize simultaneous requests.
func New(ratePerSec, burstSize int) *Limiter {
	l := &Limiter{
		tokens: make(chan struct{}, burstSize),
		ticker: time.NewTicker(time.Second / time.Duration(ratePerSec)),
		quit:   make(chan struct{}),
	}
	// Pre-fill the bucket so the service is ready immediately.
	for i := 0; i < burstSize; i++ {
		l.tokens <- struct{}{}
	}
	go l.refill()
	return l
}

func (l *Limiter) refill() {
	for {
		select {
		case <-l.ticker.C:
			select {
			case l.tokens <- struct{}{}:
			default: // bucket full, discard the token
			}
		case <-l.quit:
			l.ticker.Stop()
			return
		}
	}
}

// Allow returns true and consumes one token if a token is available.
// Returns false immediately if the bucket is empty (caller should respond 429).
func (l *Limiter) Allow() bool {
	select {
	case <-l.tokens:
		return true
	default:
		return false
	}
}

// Stop shuts down the background refill goroutine.
func (l *Limiter) Stop() {
	close(l.quit)
}
