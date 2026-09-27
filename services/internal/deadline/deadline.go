// Package deadline implements deadline propagation across HTTP hops.
//
// The wire format is a RELATIVE budget ("X-Deadline-Budget-Ms: 237"), which
// each hop converts to an absolute local deadline on arrival. This is what
// gRPC does with its grpc-timeout header. (Rejected alternative: an absolute
// Unix timestamp. Simpler, but it silently breaks when clocks are skewed
// between machines. Everything here runs on one machine, but the lab should
// teach the pattern that survives production.)
package deadline

import (
	"net/http"
	"strconv"
	"time"
)

// Header carries the caller's remaining time budget in milliseconds.
const Header = "X-Deadline-Budget-Ms"

// FromRequest returns the absolute deadline implied by the request's budget
// header, or the zero time if the header is absent or malformed.
func FromRequest(r *http.Request, now time.Time) time.Time {
	v := r.Header.Get(Header)
	if v == "" {
		return time.Time{}
	}
	ms, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return time.Time{}
	}
	return now.Add(time.Duration(ms * float64(time.Millisecond)))
}

// Set writes the remaining budget until d onto an outgoing request.
// A non-positive budget is sent as 0 so the receiver drops it immediately.
func Set(req *http.Request, d time.Time, now time.Time) {
	if d.IsZero() {
		return
	}
	ms := float64(d.Sub(now)) / float64(time.Millisecond)
	if ms < 0 {
		ms = 0
	}
	req.Header.Set(Header, strconv.FormatFloat(ms, 'f', 1, 64))
}

// Earliest returns the earlier of two deadlines, treating zero as "none".
func Earliest(a, b time.Time) time.Time {
	switch {
	case a.IsZero():
		return b
	case b.IsZero():
		return a
	case a.Before(b):
		return a
	default:
		return b
	}
}

// Expired reports whether work with deadline d should be dropped because
// less than minBudget remains. Zero deadline means "no deadline".
func Expired(d time.Time, now time.Time, minBudget time.Duration) bool {
	return !d.IsZero() && d.Sub(now) < minBudget
}
