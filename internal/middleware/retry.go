package middleware

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"

	"github.com/MoeForge/moejs"

	"github.com/yetone/magpie/internal/gwmw"
)

// HasRetry reports whether any loaded middleware in this run exports onRetry.
func (r *Run) HasRetry() bool {
	return r != nil && r.set.retried
}

// Retry runs each onRetry(attempt, ctx) in turn, with ctx.provider set to
// attempt.Provider. Returning undefined leaves the decision to magpie's
// default (or an earlier middleware's decision). Explicit fields from later
// middleware override earlier ones; throwing, timing out, returning null or a
// non-object, or returning invalid field values fails open and is counted as
// a failure.
func (r *Run) Retry(a gwmw.RetryAttempt) *gwmw.RetryDecision {
	if r == nil || !r.set.retried {
		return nil
	}
	defer r.letGo()
	attemptBytes, _ := json.Marshal(a)
	provBytes, _ := json.Marshal(a.Provider)
	var merged *gwmw.RetryDecision
	for i, m := range r.set.list {
		if !m.hasRetry {
			continue
		}
		in, ctx, err := r.acquire(i)
		if err == nil {
			var pv moejs.Value
			if pv, err = in.rt.ParseJSON(provBytes); err == nil {
				realm := in.rt.Realm()
				err = realm.SetV(ctx, realm.KeyFromGoString("provider"), pv)
			}
		}
		if err != nil {
			m.fail("onRetry", err)
			continue
		}
		out, err := r.apply(i, m.onRetry, requestLimit, attemptBytes, nil)
		switch {
		case errors.Is(err, errDropped):
			m.fail("onRetry", errors.New("returned null; return undefined to use the default"))
		case err != nil:
			m.fail("onRetry", err)
		case out != nil:
			dec, err := parseRetryDecision(out)
			if err != nil {
				m.fail("onRetry", err)
				continue
			}
			if dec == nil {
				continue
			}
			if merged == nil {
				merged = &gwmw.RetryDecision{}
			}
			mergeRetryDecision(merged, dec, m.name)
		}
	}
	return merged
}

func parseRetryDecision(raw []byte) (*gwmw.RetryDecision, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, fmt.Errorf("invalid retry decision: %w", err)
	}
	var out gwmw.RetryDecision
	hasField := false

	if v, ok := fields["action"]; ok && !isJSONNull(v) {
		var s string
		if err := json.Unmarshal(v, &s); err != nil {
			return nil, errors.New("action must be a string")
		}
		switch s {
		case "", "default":
			// explicit deferral to default
		case "retry", "failover", "abort":
			out.Action = s
			hasField = true
		default:
			return nil, fmt.Errorf("invalid action %q (want retry, failover, abort or default)", s)
		}
	}

	if v, ok := fields["retry"]; ok && !isJSONNull(v) {
		var b bool
		if err := json.Unmarshal(v, &b); err != nil {
			return nil, errors.New("retry must be a boolean")
		}
		out.Retry = &b
		hasField = true
	}

	if v, ok := fields["waitMs"]; ok && !isJSONNull(v) {
		var n float64
		if err := json.Unmarshal(v, &n); err != nil {
			return nil, errors.New("waitMs must be a number")
		}
		if math.IsNaN(n) || math.IsInf(n, 0) || n < 0 || n > float64(math.MaxInt64/2) {
			return nil, fmt.Errorf("invalid waitMs %v (must be >= 0)", n)
		}
		ms := int64(math.Round(n))
		out.WaitMs = &ms
		hasField = true
	}

	if v, ok := fields["status"]; ok && !isJSONNull(v) {
		var n float64
		if err := json.Unmarshal(v, &n); err != nil {
			return nil, errors.New("status must be a number")
		}
		if math.IsNaN(n) || math.IsInf(n, 0) || math.Trunc(n) != n {
			return nil, fmt.Errorf("invalid status %v", n)
		}
		code := int(n)
		if code != 0 {
			if code < http.StatusBadRequest || code > 599 {
				return nil, fmt.Errorf("invalid status %d (want 400..599)", code)
			}
			out.Status = code
			hasField = true
		}
	}

	if v, ok := fields["rest"]; ok && !isJSONNull(v) {
		var b bool
		if err := json.Unmarshal(v, &b); err != nil {
			return nil, errors.New("rest must be a boolean")
		}
		out.Rest = &b
		hasField = true
	}

	if !hasField {
		return nil, nil
	}
	return &out, nil
}

func isJSONNull(v json.RawMessage) bool {
	return len(v) == 4 && string(v) == "null"
}

func mergeRetryDecision(dst, src *gwmw.RetryDecision, by string) {
	if src.Action != "" {
		dst.Action = src.Action
		dst.Retry = nil
		dst.By = by
	} else if src.Retry != nil {
		b := *src.Retry
		dst.Retry = &b
		dst.Action = ""
		dst.By = by
	}
	if src.WaitMs != nil {
		ms := *src.WaitMs
		dst.WaitMs = &ms
		if dst.By == "" {
			dst.By = by
		}
	}
	if src.Status != 0 {
		dst.Status = src.Status
		if dst.By == "" {
			dst.By = by
		}
	}
	if src.Rest != nil {
		b := *src.Rest
		dst.Rest = &b
		if dst.By == "" {
			dst.By = by
		}
	}
}
