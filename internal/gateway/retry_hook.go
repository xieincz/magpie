package gateway

import (
	"context"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/yetone/magpie/internal/gwmw"
	"github.com/yetone/magpie/internal/provider"
)

const (
	// maxRetryWait bounds any single retry wait returned by a middleware hook.
	maxRetryWait = 10 * time.Minute
	// maxHookRetries bounds total middleware-driven retries for one request.
	maxHookRetries = 100
)

// retryTracker tracks per-request retry hook state across all retry layers.
type retryTracker struct {
	runs           []gwmw.Retries
	start          time.Time
	totalAttempts  int
	totalWait      time.Duration
	layerAttempts  map[string]int
	candRetries    map[string]int
	replanPool     []busyTry
	replanDeclined bool
	networkDecided bool
	aborted        bool
	remappedStatus int
}

func newRetryTracker(ctx context.Context, start time.Time) *retryTracker {
	runs := retryRunsOf(ctx)
	if len(runs) == 0 {
		return nil
	}
	return &retryTracker{
		runs:          runs,
		start:         start,
		layerAttempts: map[string]int{},
		candRetries:   map[string]int{},
	}
}

// beginRetryRuns starts onRetry-only middleware runs for paths that bypass
// serveAgent (notably Codex's dedicated backend in codex_backend.go) without
// calling onRequest, onEvent or onResponse. Any middleware without onRetry is
// ended immediately.
func beginRetryRuns(ctx context.Context, info gwmw.Info, start time.Time) (*retryTracker, func()) {
	if runs := retryRunsOf(ctx); len(runs) > 0 {
		return &retryTracker{
			runs:          runs,
			start:         start,
			layerAttempts: map[string]int{},
			candRetries:   map[string]int{},
		}, func() {}
	}
	agents := gwmw.AgentsWanted(middlewareWanted)
	if len(agents) == 0 {
		return nil, func() {}
	}
	var active []gwmw.Retries
	var toEnd []gwmw.Run
	for _, a := range agents {
		run := a.Begin(info)
		if run == nil {
			continue
		}
		if rt, ok := run.(gwmw.Retries); ok && rt.HasRetry() {
			active = append(active, rt)
			toEnd = append(toEnd, run)
			continue
		}
		run.End()
	}
	if len(active) == 0 {
		return nil, func() {}
	}
	end := func() {
		for i := len(toEnd) - 1; i >= 0; i-- {
			toEnd[i].End()
		}
	}
	return &retryTracker{
		runs:          active,
		start:         start,
		layerAttempts: map[string]int{},
		candRetries:   map[string]int{},
	}, end
}

func (rt *retryTracker) active() bool {
	return rt != nil && len(rt.runs) > 0
}

func (rt *retryTracker) atCap() bool {
	return rt != nil && rt.totalAttempts >= maxHookRetries
}

func (rt *retryTracker) ask(a gwmw.RetryAttempt) *gwmw.RetryDecision {
	if !rt.active() {
		return nil
	}
	a.TotalAttempts = rt.totalAttempts
	a.ElapsedMs = time.Since(rt.start).Milliseconds()
	a.TotalWaitMs = rt.totalWait.Milliseconds()
	var merged *gwmw.RetryDecision
	for _, r := range rt.runs {
		d := r.Retry(a)
		if d == nil {
			continue
		}
		if merged == nil {
			cp := *d
			merged = &cp
			continue
		}
		if d.Action != "" {
			merged.Action = d.Action
			merged.Retry = nil
			merged.By = d.By
		} else if d.Retry != nil {
			b := *d.Retry
			merged.Retry = &b
			merged.Action = ""
			merged.By = d.By
		}
		if d.WaitMs != nil {
			ms := *d.WaitMs
			merged.WaitMs = &ms
			if merged.By == "" {
				merged.By = d.By
			}
		}
		if d.Status != 0 {
			merged.Status = d.Status
			if merged.By == "" {
				merged.By = d.By
			}
		}
		if d.Rest != nil {
			b := *d.Rest
			merged.Rest = &b
			if merged.By == "" {
				merged.By = d.By
			}
		}
	}
	if merged != nil && merged.Status >= http.StatusBadRequest && merged.Status <= 599 {
		rt.remappedStatus = merged.Status
	}
	return merged
}

// shouldRetry resolves a binary retry layer ("same", "replan", "network", "codex").
func (rt *retryTracker) shouldRetry(dec *gwmw.RetryDecision, defaultRetry, canRetry bool) (retry bool, abort bool) {
	if dec == nil {
		return defaultRetry && canRetry && !rt.atCap(), false
	}
	switch dec.Action {
	case "abort":
		return false, true
	case "retry":
		return canRetry && !rt.atCap(), false
	case "failover":
		return false, false
	}
	if dec.Retry != nil {
		return *dec.Retry && canRetry && !rt.atCap(), false
	}
	return defaultRetry && canRetry && !rt.atCap(), false
}

// resolveFailoverAction resolves Layer 3 ("failover") into "retry", "failover", or "abort".
func (rt *retryTracker) resolveFailoverAction(dec *gwmw.RetryDecision, defaultAction string, canRetry bool) string {
	if dec == nil {
		return defaultAction
	}
	if dec.Action != "" {
		if dec.Action == "retry" && (!canRetry || rt.atCap()) {
			if defaultAction == "abort" {
				return "abort"
			}
			return "failover"
		}
		return dec.Action
	}
	if dec.Retry != nil {
		if *dec.Retry {
			if canRetry && !rt.atCap() {
				return "retry"
			}
			return "failover"
		}
		if defaultAction == "retry" {
			return "failover"
		}
		return defaultAction
	}
	return defaultAction
}

func (rt *retryTracker) resolveWait(dec *gwmw.RetryDecision, defaultWait time.Duration) time.Duration {
	if dec != nil && dec.WaitMs != nil {
		w := time.Duration(*dec.WaitMs) * time.Millisecond
		return min(max(w, 0), maxRetryWait)
	}
	return min(max(defaultWait, 0), maxRetryWait)
}

func (rt *retryTracker) recordAttempt(layer string, wait time.Duration) {
	if rt == nil {
		return
	}
	rt.totalAttempts++
	rt.totalWait += wait
	rt.layerAttempts[layer]++
}

func (rt *retryTracker) candKey(c candidate) string {
	return c.restKey() + "\x00" + c.effort
}

func (rt *retryTracker) noteReplanPool(c candidate, header http.Header) {
	if rt == nil {
		return
	}
	rt.replanPool = noteBusy(rt.replanPool, c, header)
}

func (rt *retryTracker) replanCandidates(busyNow []busyTry, cur candidate, curHeader http.Header, includeCur bool) []candidate {
	src := busyNow
	if len(rt.replanPool) > len(src) {
		src = rt.replanPool
	}
	pool := append([]busyTry(nil), src...)
	if includeCur {
		pool = noteBusy(pool, cur, curHeader)
	}
	out := make([]candidate, 0, len(pool))
	for _, b := range pool {
		out = append(out, b.c)
	}
	return out
}

func (rt *retryTracker) finalStatus(status int, errText string, header http.Header, to gwmw.To, sem gwmw.RetrySemantic, isGroup, stream, streamStarted, headersSent, routed bool, candIdx, candLen int) int {
	if !rt.active() || status < http.StatusBadRequest || streamStarted {
		return status
	}
	dec := rt.ask(gwmw.RetryAttempt{
		Layer:         "final",
		Status:        status,
		Error:         errText,
		RetryAfterMs:  retryAfterSaid(header, time.Now()).Milliseconds(),
		Attempt:       rt.layerAttempts["final"],
		Candidate:     candIdx,
		Candidates:    candLen,
		Remaining:     max(candLen-1-candIdx, 0),
		IsGroup:       isGroup,
		Stream:        stream,
		StreamStarted: streamStarted,
		HeadersSent:   headersSent,
		RoutedThere:   routed,
		Provider:      to,
		Semantic:      sem,
		DefaultRetry:  false,
		DefaultAction: "none",
	})
	if dec != nil && dec.Status >= http.StatusBadRequest && dec.Status <= 599 {
		return dec.Status
	}
	if rt.remappedStatus >= http.StatusBadRequest && rt.remappedStatus <= 599 {
		return rt.remappedStatus
	}
	return status
}

// isNetworkFailure reports whether status and body represent a connection or
// transport-layer failure before upstream returned an HTTP status.
func isNetworkFailure(status int, body []byte) bool {
	if status == 0 {
		return true
	}
	if noReply(status, body) {
		return true
	}
	return status == http.StatusBadGateway && unansweredWords.Match(wordsOf(body))
}

func toOf(c candidate) gwmw.To {
	return gwmw.To{
		ID:      c.p.ID,
		Name:    c.p.Name,
		Account: accountAgent(c.p),
		Model:   c.model,
		Origin:  c.p.UpstreamOrigin(),
	}
}

func semanticOf(c candidate, status int, header http.Header, body []byte, protected, refused, turnedAway, signInLost, network bool) gwmw.RetrySemantic {
	fail := failureOf(c, status, body)
	restricted := restrictedSaid(status, body) || riskRefused(c, status, header, body)
	prot := protected || protectionRefused(status, body)
	q := queued(body)
	ov := overflowed(status, wordsOf(body))
	w := status == http.StatusTooManyRequests && walled(body)
	cred := fail == failCredit || (status == http.StatusTooManyRequests && moneySaid(body))
	transient := !prot && !refused && !turnedAway && !signInLost && !ov &&
		((busyStatus(status) && !restricted && !bodyHas(body, didNotStream) && !bodyHas(body, cutVoidWords) && !q) ||
			(status == http.StatusTooManyRequests && fail == failRate && !cred && !w) ||
			regionRefused(status, wordsOf(body)))
	return gwmw.RetrySemantic{
		Failure:    fail,
		Retryable:  retryable(status, body),
		Transient:  transient,
		Network:    network,
		Protected:  prot,
		Refused:    refused,
		TurnedAway: turnedAway,
		SignInLost: signInLost || fail == failAuth,
		Quota:      fail == failQuota,
		Credit:     cred,
		Walled:     w,
		Restricted: restricted,
		Queued:     q,
		Overflow:   ov,
	}
}

func codexSemanticOf(status int, header http.Header, body []byte, refused, network bool) gwmw.RetrySemantic {
	if status == 0 {
		return gwmw.RetrySemantic{
			Failure:   failUnreached,
			Retryable: true,
			Transient: true,
			Network:   true,
		}
	}
	fail := failure(status, body)
	restricted := restrictedSaid(status, body)
	prot := protectionRefused(status, body)
	q := queued(body)
	ov := overflowed(status, wordsOf(body))
	w := status == http.StatusTooManyRequests && walled(body)
	cred := fail == failCredit || (status == http.StatusTooManyRequests && moneySaid(body))
	transient := !prot && !refused && !ov && fail != failAuth &&
		(codexBusy(status, body) ||
			(status == http.StatusTooManyRequests && fail == failRate && !cred && !w) ||
			(busyStatus(status) && !restricted && !bodyHas(body, didNotStream) && !bodyHas(body, cutVoidWords) && !q))
	return gwmw.RetrySemantic{
		Failure:    fail,
		Retryable:  retryable(status, body),
		Transient:  transient,
		Network:    network,
		Protected:  prot,
		Refused:    refused,
		SignInLost: fail == failAuth,
		Quota:      fail == failQuota,
		Credit:     cred,
		Walled:     w,
		Restricted: restricted,
		Queued:     q,
		Overflow:   ov,
	}
}

func baseOrigin(u string) string {
	v, err := url.Parse(strings.TrimSpace(u))
	if err != nil || v.Hostname() == "" {
		return ""
	}
	scheme := strings.ToLower(v.Scheme)
	if scheme != "http" && scheme != "https" {
		return ""
	}
	host := strings.ToLower(v.Hostname())
	if port := v.Port(); port != "" {
		return scheme + "://" + net.JoinHostPort(host, port)
	}
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	return scheme + "://" + host
}

func codexToOf(base string, on *provider.Provider, model string) gwmw.To {
	if on != nil {
		return gwmw.To{
			ID:      on.ID,
			Name:    on.Name,
			Account: accountAgent(*on),
			Model:   model,
			Origin:  baseOrigin(base),
		}
	}
	acct := "codex"
	if base == codexAPIBase {
		acct = ""
	}
	return gwmw.To{
		ID:      "openai",
		Name:    "OpenAI",
		Account: acct,
		Model:   model,
		Origin:  baseOrigin(base),
	}
}
