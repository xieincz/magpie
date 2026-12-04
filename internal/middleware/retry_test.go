package middleware

import (
	"slices"
	"testing"
	"time"

	"github.com/yetone/magpie/internal/gwmw"
	"github.com/yetone/magpie/internal/plugin"
)

func TestOnRetry(t *testing.T) {
	e := file(t, `
export function onRetry(attempt, ctx) {
  ctx.state.seen = (ctx.state.seen || 0) + 1;
  if (attempt.provider.id !== ctx.provider.id) {
    throw new Error("provider mismatch");
  }
  if (attempt.status === 429) {
    return { retry: true, waitMs: 250 * ctx.state.seen };
  }
  if (attempt.status === 524) {
    return { retry: false, status: 429 };
  }
  if (attempt.layer === "failover") {
    return { action: "failover", rest: false };
  }
  if (attempt.status === 599) {
    return { action: "abort", status: 503 };
  }
  if (attempt.status === 500) {
    return {};
  }
  return undefined;
}`)
	use(t, e)
	st := States()[e.Spec]
	if st.Error != "" || !slices.Equal(st.Hooks, []string{"onRetry"}) {
		t.Fatalf("unexpected state: %+v", st)
	}

	r := Begin(info())
	if r == nil {
		t.Fatal("expected non-nil Run for onRetry-only middleware")
	}
	defer r.End()
	if !r.HasRetry() {
		t.Fatal("expected HasRetry() == true")
	}

	prov := gwmw.To{ID: "p1", Name: "P1", Model: "m1"}
	d1 := r.Retry(gwmw.RetryAttempt{Layer: "same", Status: 429, Provider: prov})
	if d1 == nil || d1.Retry == nil || !*d1.Retry || d1.WaitMs == nil || *d1.WaitMs != 250 {
		t.Fatalf("first 429 decision = %+v", d1)
	}
	d2 := r.Retry(gwmw.RetryAttempt{Layer: "same", Status: 429, Provider: prov})
	if d2 == nil || d2.WaitMs == nil || *d2.WaitMs != 500 {
		t.Fatalf("second 429 decision (shared ctx.state) = %+v", d2)
	}

	d3 := r.Retry(gwmw.RetryAttempt{Layer: "same", Status: 524, Provider: prov})
	if d3 == nil || d3.Retry == nil || *d3.Retry || d3.Status != 429 {
		t.Fatalf("524 remap decision = %+v", d3)
	}

	d4 := r.Retry(gwmw.RetryAttempt{Layer: "failover", Status: 503, Provider: prov})
	if d4 == nil || d4.Action != "failover" || d4.Rest == nil || *d4.Rest {
		t.Fatalf("failover decision = %+v", d4)
	}

	d5 := r.Retry(gwmw.RetryAttempt{Layer: "same", Status: 599, Provider: prov})
	if d5 == nil || d5.Action != "abort" || d5.Status != 503 {
		t.Fatalf("abort decision = %+v", d5)
	}

	if d6 := r.Retry(gwmw.RetryAttempt{Layer: "same", Status: 500, Provider: prov}); d6 != nil {
		t.Fatalf("empty object should yield nil decision, got %+v", d6)
	}
	if d7 := r.Retry(gwmw.RetryAttempt{Layer: "same", Status: 404, Provider: prov}); d7 != nil {
		t.Fatalf("undefined should yield nil decision, got %+v", d7)
	}
	if st := States()[e.Spec]; st.Failures != 0 {
		t.Fatalf("expected 0 failures, got %+v", st)
	}
}

func TestOnRetryHasRetryFalseWithoutHook(t *testing.T) {
	e := file(t, `export function onRequest(body) { return body; }`)
	use(t, e)
	r := Begin(info())
	if r == nil {
		t.Fatal("expected run")
	}
	defer r.End()
	if r.HasRetry() {
		t.Fatal("expected HasRetry() == false when no middleware exports onRetry")
	}
	if d := r.Retry(gwmw.RetryAttempt{Layer: "same", Status: 503}); d != nil {
		t.Fatalf("expected nil decision, got %+v", d)
	}
}

func TestOnRetryFailOpen(t *testing.T) {
	e := file(t, `
export function onRetry(attempt) {
  switch (attempt.error) {
    case "throw": throw new Error("boom");
    case "null": return null;
    case "primitive": return 42;
    case "badAction": return { action: "explode" };
    case "badWait": return { retry: true, waitMs: -10 };
    case "badStatus": return { status: 200 };
    case "badRetry": return { retry: "yes" };
    case "badRest": return { rest: 1 };
    case "timeout": for (;;) {}
  }
}`)
	use(t, e)
	orig := requestLimit
	requestLimit = 30 * time.Millisecond
	t.Cleanup(func() { requestLimit = orig })

	r := Begin(info())
	defer r.End()

	cases := []string{"throw", "null", "primitive", "badAction", "badWait", "badStatus", "badRetry", "badRest", "timeout"}
	for _, c := range cases {
		if d := r.Retry(gwmw.RetryAttempt{Layer: "same", Status: 503, Error: c}); d != nil {
			t.Fatalf("case %s should fail open (nil), got %+v", c, d)
		}
	}
	if st := States()[e.Spec]; st.Failures != int64(len(cases)) {
		t.Fatalf("expected %d failures, got %+v", len(cases), st)
	}
}

func TestOnRetryChainMergesFields(t *testing.T) {
	a := file(t, `export function onRetry(attempt, ctx) { return { retry: true, waitMs: ctx.options.ms }; }`)
	a.Options = map[string]any{"ms": 150}
	b := file(t, `export function onRetry(attempt) { return { status: 429, rest: false }; }`)
	use(t, a, b)

	r := Begin(info())
	defer r.End()
	d := r.Retry(gwmw.RetryAttempt{Layer: "same", Status: 524})
	if d == nil || d.Retry == nil || !*d.Retry || d.WaitMs == nil || *d.WaitMs != 150 || d.Status != 429 || d.Rest == nil || *d.Rest {
		t.Fatalf("merged decision = %+v", d)
	}
	// default export object style also works
	c := file(t, `export default { onRetry(attempt) { return { action: "abort" }; } };`)
	use(t, plugin.Entry{Spec: c.Spec})
	r2 := Begin(info())
	defer r2.End()
	d2 := r2.Retry(gwmw.RetryAttempt{Layer: "same", Status: 503})
	if d2 == nil || d2.Action != "abort" {
		t.Fatalf("default export onRetry decision = %+v", d2)
	}
}
