package gateway

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yetone/magpie/internal/middleware"
	"github.com/yetone/magpie/internal/plugin"
	"github.com/yetone/magpie/internal/provider"
	"github.com/yetone/magpie/internal/settings"
)

func installRetryMiddleware(t *testing.T, js string, opts map[string]any) string {
	t.Helper()
	t.Cleanup(plugin.Settle)
	path := filepath.Join(t.TempDir(), "retry.middleware.js")
	if err := os.WriteFile(path, []byte(js), 0o644); err != nil {
		t.Fatal(err)
	}
	entry := plugin.Entry{Spec: path, Options: opts}
	b, err := json.Marshal(plugin.List{Plugins: []plugin.Entry{entry}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(settings.Dir(), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(settings.Dir(), "plugins.json"), b, 0o644); err != nil {
		t.Fatal(err)
	}
	middleware.Reload()
	t.Cleanup(func() {
		os.Remove(filepath.Join(settings.Dir(), "plugins.json"))
		middleware.Reload()
	})
	return path
}

func anthropicOK(w http.ResponseWriter, text string) {
	w.Header().Set("Content-Type", "application/json")
	io.WriteString(w, `{"id":"m1","type":"message","role":"assistant","model":"m1","content":[{"type":"text","text":"`+text+`"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)
}

// TestOnRetrySameLayer verifies Layer 1 ("same") can raise maxRetries beyond
// magpie's built-in 3, set custom waitMs, and suppress singlePatience replan.
func TestOnRetrySameLayer(t *testing.T) {
	fresh(t)
	pause := retryPause
	retryPause = time.Millisecond
	t.Cleanup(func() { retryPause = pause })

	var tries atomic.Int64
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.ReadAll(r.Body)
		if tries.Add(1) <= 4 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(524)
			io.WriteString(w, `{"type":"error","error":{"type":"api_error","message":"origin timeout"}}`)
			return
		}
		anthropicOK(w, "recovered")
	}))
	t.Cleanup(up.Close)

	if err := provider.Save(provider.Provider{ID: "p1", Name: "P1", Key: "k", Models: []string{"m1"}, Anthropic: up.URL}); err != nil {
		t.Fatal(err)
	}
	mw := installRetryMiddleware(t, `
export function onRetry(attempt, ctx) {
  if (attempt.layer === "same" && attempt.status === 524) {
    if (attempt.attempt < ctx.options.max) {
      return { retry: true, waitMs: 1 };
    }
    return { retry: false };
  }
  if (attempt.layer === "replan") {
    return { retry: false };
  }
}`, map[string]any{"max": 4})

	code, body := post(t, "/v1/messages", `{"model":"p1/m1","max_tokens":10,"messages":[{"role":"user","content":"hi"}]}`)
	if code != 200 || !strings.Contains(body, "recovered") {
		t.Fatalf("status %d body %s", code, body)
	}
	if n := tries.Load(); n != 5 {
		t.Fatalf("tries = %d, want 5 (1 initial + 4 retries)", n)
	}
	if st := middleware.States()[mw]; st.Failures != 0 {
		t.Fatalf("unexpected middleware failures: %+v", st)
	}

	// Verify suppressing replan prevents singlePatience extra retries after max is reached.
	tries.Store(0)
	upFail := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.ReadAll(r.Body)
		tries.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(524)
		io.WriteString(w, `{"type":"error","error":{"type":"api_error","message":"origin timeout"}}`)
	}))
	t.Cleanup(upFail.Close)
	if err := provider.Save(provider.Provider{ID: "p2", Name: "P2", Key: "k", Models: []string{"m1"}, Anthropic: upFail.URL}); err != nil {
		t.Fatal(err)
	}
	installRetryMiddleware(t, `
export function onRetry(attempt) {
  if (attempt.layer === "same") {
    return attempt.attempt < 2 ? { retry: true, waitMs: 1 } : { retry: false };
  }
  if (attempt.layer === "replan") {
    return { retry: false };
  }
}`, nil)

	code, _ = post(t, "/v1/messages", `{"model":"p2/m1","max_tokens":10,"messages":[{"role":"user","content":"hi"}]}`)
	if code != 524 {
		t.Fatalf("status = %d, want 524", code)
	}
	if n := tries.Load(); n != 3 {
		t.Fatalf("tries = %d, want 3 (1 initial + 2 same retries, no singlePatience replan)", n)
	}
}

// TestOnRetrySemanticPreservedAndOverridden verifies non-transient 429 quota/credit
// metadata is exposed accurately and can be either respected or overridden.
func TestOnRetrySemanticPreservedAndOverridden(t *testing.T) {
	fresh(t)
	pause := retryPause
	retryPause = time.Millisecond
	t.Cleanup(func() { retryPause = pause })

	var tries atomic.Int64
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.ReadAll(r.Body)
		tries.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(429)
		io.WriteString(w, `{"type":"error","error":{"type":"insufficient_quota","message":"Your credit balance is too low to access the API"}}`)
	}))
	t.Cleanup(up.Close)

	if err := provider.Save(provider.Provider{ID: "q1", Name: "Q1", Key: "k", Models: []string{"m1"}, Anthropic: up.URL}); err != nil {
		t.Fatal(err)
	}

	// Respecting semantic checks: credit 429 is NOT transient -> 0 retries.
	installRetryMiddleware(t, `
export function onRetry(attempt) {
  if (attempt.layer === "same") {
    if (!attempt.semantic.credit || attempt.semantic.transient || attempt.defaultRetry) {
      throw new Error("bad semantic: " + JSON.stringify(attempt.semantic));
    }
    if (!attempt.semantic.transient) return { retry: false };
    return { retry: true, waitMs: 1 };
  }
  if (attempt.layer === "replan") return { retry: false };
}`, nil)

	code, _ := post(t, "/v1/messages", `{"model":"q1/m1","max_tokens":10,"messages":[{"role":"user","content":"hi"}]}`)
	if code != 429 {
		t.Fatalf("status = %d, want 429", code)
	}
	if n := tries.Load(); n != 1 {
		t.Fatalf("respect semantic: tries = %d, want 1", n)
	}

	// Overriding semantic checks: force retry 429 twice anyway.
	fresh(t)
	if err := provider.Save(provider.Provider{ID: "q1", Name: "Q1", Key: "k", Models: []string{"m1"}, Anthropic: up.URL}); err != nil {
		t.Fatal(err)
	}
	tries.Store(0)
	installRetryMiddleware(t, `
export function onRetry(attempt) {
  if (attempt.layer === "same" && attempt.status === 429) {
    return attempt.attempt < 2 ? { retry: true, waitMs: 1 } : { retry: false };
  }
  if (attempt.layer === "replan") return { retry: false };
}`, nil)

	code, _ = post(t, "/v1/messages", `{"model":"q1/m1","max_tokens":10,"messages":[{"role":"user","content":"hi"}]}`)
	if code != 429 {
		t.Fatalf("override semantic: status = %d, want 429", code)
	}
	if n := tries.Load(); n != 3 {
		t.Fatalf("override semantic: tries = %d, want 3 (1 initial + 2 forced retries)", n)
	}
}

// TestOnRetryFailoverLayer verifies Layer 3 ("failover"): in-place retries
// before failing over, rest suppression, and immediate abort.
func TestOnRetryFailoverLayer(t *testing.T) {
	t.Run("retry-then-failover-no-rest", func(t *testing.T) {
		fresh(t)
		pause := retryPause
		retryPause = time.Millisecond
		t.Cleanup(func() { retryPause = pause })

		var aTries, bTries atomic.Int64
		upA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.ReadAll(r.Body)
			aTries.Add(1)
			w.WriteHeader(503)
			io.WriteString(w, `{"type":"error","error":{"type":"api_error","message":"busy"}}`)
		}))
		t.Cleanup(upA.Close)
		upB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.ReadAll(r.Body)
			bTries.Add(1)
			anthropicOK(w, "from-b")
		}))
		t.Cleanup(upB.Close)

		if err := provider.Save(provider.Provider{ID: "a", Name: "A", Key: "k", Models: []string{"m1"}, Anthropic: upA.URL}); err != nil {
			t.Fatal(err)
		}
		if err := provider.Save(provider.Provider{ID: "b", Name: "B", Key: "k", Models: []string{"m1"}, Anthropic: upB.URL}); err != nil {
			t.Fatal(err)
		}
		if err := provider.SaveGroup(provider.Group{Name: "G", Members: []string{"a/m1", "b/m1"}, Routing: provider.Ordered}); err != nil {
			t.Fatal(err)
		}

		installRetryMiddleware(t, `
export function onRetry(attempt) {
  if (attempt.layer === "failover") {
    if (attempt.attempt < 2) {
      return { action: "retry", waitMs: 1 };
    }
    return { action: "failover", rest: false };
  }
}`, nil)

		code, body := post(t, "/v1/messages", `{"model":"group/g","max_tokens":10,"messages":[{"role":"user","content":"hi"}]}`)
		if code != 200 || !strings.Contains(body, "from-b") {
			t.Fatalf("status %d body %s", code, body)
		}
		if n := aTries.Load(); n != 3 {
			t.Fatalf("a tries = %d, want 3 (1 initial + 2 in-place retries)", n)
		}
		if n := bTries.Load(); n != 1 {
			t.Fatalf("b tries = %d, want 1", n)
		}
		// Because rest: false was returned, "a" should NOT be resting on a second request.
		aTries.Store(0)
		bTries.Store(0)
		code, _ = post(t, "/v1/messages", `{"model":"group/g","max_tokens":10,"messages":[{"role":"user","content":"hi2"}]}`)
		if code != 200 || aTries.Load() != 3 || bTries.Load() != 1 {
			t.Fatalf("second request (no rest): code=%d a=%d b=%d, want 200/3/1", code, aTries.Load(), bTries.Load())
		}
	})

	t.Run("abort-skips-fallback", func(t *testing.T) {
		fresh(t)
		var aTries, bTries atomic.Int64
		upA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.ReadAll(r.Body)
			aTries.Add(1)
			w.WriteHeader(503)
			io.WriteString(w, `{"type":"error","error":{"type":"api_error","message":"busy"}}`)
		}))
		t.Cleanup(upA.Close)
		upB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.ReadAll(r.Body)
			bTries.Add(1)
			anthropicOK(w, "from-b")
		}))
		t.Cleanup(upB.Close)

		if err := provider.Save(provider.Provider{ID: "a", Name: "A", Key: "k", Models: []string{"m1"}, Anthropic: upA.URL}); err != nil {
			t.Fatal(err)
		}
		if err := provider.Save(provider.Provider{ID: "b", Name: "B", Key: "k", Models: []string{"m1"}, Anthropic: upB.URL}); err != nil {
			t.Fatal(err)
		}
		if err := provider.SaveGroup(provider.Group{Name: "G", Members: []string{"a/m1", "b/m1"}, Routing: provider.Ordered}); err != nil {
			t.Fatal(err)
		}

		installRetryMiddleware(t, `
export function onRetry(attempt) {
  if (attempt.layer === "failover") {
    return { action: "abort" };
  }
}`, nil)

		code, _ := post(t, "/v1/messages", `{"model":"group/g","max_tokens":10,"messages":[{"role":"user","content":"hi"}]}`)
		if code != 503 {
			t.Fatalf("status = %d, want 503", code)
		}
		if aTries.Load() != 1 || bTries.Load() != 0 {
			t.Fatalf("abort: a=%d b=%d, want 1/0", aTries.Load(), bTries.Load())
		}
	})
}

// TestOnRetryReplanLayer verifies Layer 2 ("replan") controls multi-candidate
// replan rounds and waits independently.
func TestOnRetryReplanLayer(t *testing.T) {
	fresh(t)
	pause := retryPause
	retryPause = time.Millisecond
	t.Cleanup(func() { retryPause = pause })

	var aTries, bTries atomic.Int64
	upA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.ReadAll(r.Body)
		if aTries.Add(1) <= 2 {
			w.WriteHeader(503)
			io.WriteString(w, `{"type":"error","error":{"type":"api_error","message":"busy"}}`)
			return
		}
		anthropicOK(w, "a-round-3")
	}))
	t.Cleanup(upA.Close)
	upB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.ReadAll(r.Body)
		bTries.Add(1)
		w.WriteHeader(503)
		io.WriteString(w, `{"type":"error","error":{"type":"api_error","message":"busy"}}`)
	}))
	t.Cleanup(upB.Close)

	if err := provider.Save(provider.Provider{ID: "a", Name: "A", Key: "k", Models: []string{"m1"}, Anthropic: upA.URL}); err != nil {
		t.Fatal(err)
	}
	if err := provider.Save(provider.Provider{ID: "b", Name: "B", Key: "k", Models: []string{"m1"}, Anthropic: upB.URL}); err != nil {
		t.Fatal(err)
	}
	if err := provider.SaveGroup(provider.Group{Name: "G", Members: []string{"a/m1", "b/m1"}, Routing: provider.Ordered}); err != nil {
		t.Fatal(err)
	}

	installRetryMiddleware(t, `
export function onRetry(attempt) {
  if (attempt.layer === "failover") {
    return { action: "failover", rest: false };
  }
  if (attempt.layer === "replan") {
    return attempt.attempt < 2 ? { retry: true, waitMs: 1 } : { retry: false };
  }
  if (attempt.layer === "same") {
    return { retry: false };
  }
}`, nil)

	code, body := post(t, "/v1/messages", `{"model":"group/g","max_tokens":10,"messages":[{"role":"user","content":"hi"}]}`)
	if code != 200 || !strings.Contains(body, "a-round-3") {
		t.Fatalf("status %d body %s", code, body)
	}
	if aTries.Load() != 3 || bTries.Load() != 2 {
		t.Fatalf("replan counts: a=%d b=%d, want 3/2", aTries.Load(), bTries.Load())
	}
}

// TestOnRetryNetworkLayer verifies Layer 4 ("network") controls retries on
// connection-level failures (EOF / dropped connection) without Layer 1 overriding.
func TestOnRetryNetworkLayer(t *testing.T) {
	t.Run("retry-on-eof", func(t *testing.T) {
		fresh(t)
		pause := retryPause
		retryPause = time.Millisecond
		t.Cleanup(func() { retryPause = pause })

		var tries atomic.Int64
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.ReadAll(r.Body)
			if tries.Add(1) <= 2 {
				if hj, ok := w.(http.Hijacker); ok {
					if c, _, err := hj.Hijack(); err == nil {
						c.Close()
					}
				}
				return
			}
			anthropicOK(w, "after-eof")
		}))
		t.Cleanup(up.Close)

		if err := provider.Save(provider.Provider{ID: "net1", Name: "Net1", Key: "k", Models: []string{"m1"}, Anthropic: up.URL}); err != nil {
			t.Fatal(err)
		}
		installRetryMiddleware(t, `
export function onRetry(attempt) {
  if (attempt.layer === "network") {
    if (!attempt.semantic.network) throw new Error("expected semantic.network");
    return attempt.attempt < 2 ? { retry: true, waitMs: 1 } : { retry: false };
  }
  if (attempt.layer === "same" || attempt.layer === "replan") return { retry: false };
}`, nil)

		code, body := post(t, "/v1/messages", `{"model":"net1/m1","max_tokens":10,"messages":[{"role":"user","content":"hi"}]}`)
		if code != 200 || !strings.Contains(body, "after-eof") {
			t.Fatalf("status %d body %s", code, body)
		}
		if tries.Load() != 3 {
			t.Fatalf("tries = %d, want 3", tries.Load())
		}
	})

	t.Run("disable-network-retries", func(t *testing.T) {
		fresh(t)
		pause := retryPause
		retryPause = time.Millisecond
		t.Cleanup(func() { retryPause = pause })

		var tries atomic.Int64
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.ReadAll(r.Body)
			tries.Add(1)
			if hj, ok := w.(http.Hijacker); ok {
				if c, _, err := hj.Hijack(); err == nil {
					c.Close()
				}
			}
		}))
		t.Cleanup(up.Close)

		if err := provider.Save(provider.Provider{ID: "net2", Name: "Net2", Key: "k", Models: []string{"m1"}, Anthropic: up.URL}); err != nil {
			t.Fatal(err)
		}
		installRetryMiddleware(t, `
export function onRetry(attempt) {
  if (attempt.layer === "network") return { retry: false };
  if (attempt.layer === "same") return { retry: true, waitMs: 1 };
  if (attempt.layer === "replan") return { retry: false };
}`, nil)

		code, _ := post(t, "/v1/messages", `{"model":"net2/m1","max_tokens":10,"messages":[{"role":"user","content":"hi"}]}`)
		if code != 502 {
			t.Fatalf("status = %d, want 502", code)
		}
		if tries.Load() != 1 {
			t.Fatalf("network disabled should not be retried by same layer: tries = %d, want 1", tries.Load())
		}
	})
}

// TestOnRetryStreamingGuardAndStatusRemap verifies:
// 1) Pre-stream error is retried and then remapped (524 -> 429) on final failure.
// 2) Mid-stream error after body started streaming is NEVER retried and never remapped.
func TestOnRetryStreamingGuardAndStatusRemap(t *testing.T) {
	t.Run("pre-stream-retry-and-status-remap", func(t *testing.T) {
		fresh(t)
		pause := retryPause
		retryPause = time.Millisecond
		t.Cleanup(func() { retryPause = pause })

		var tries atomic.Int64
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.ReadAll(r.Body)
			tries.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(524)
			io.WriteString(w, `{"type":"error","error":{"type":"api_error","message":"cloudflare timeout"}}`)
		}))
		t.Cleanup(up.Close)

		if err := provider.Save(provider.Provider{ID: "st1", Name: "ST1", Key: "k", Models: []string{"m1"}, Anthropic: up.URL}); err != nil {
			t.Fatal(err)
		}
		installRetryMiddleware(t, `
export function onRetry(attempt) {
  if (attempt.layer === "same") {
    if (!attempt.stream || attempt.streamStarted) throw new Error("unexpected stream state");
    return attempt.attempt < 1 ? { retry: true, waitMs: 1 } : { retry: false };
  }
  if (attempt.layer === "replan") return { retry: false };
  if (attempt.layer === "final" && attempt.status === 524) {
    return { status: 429 };
  }
}`, nil)

		code, body := post(t, "/v1/messages", `{"model":"st1/m1","max_tokens":10,"stream":true,"messages":[{"role":"user","content":"hi"}]}`)
		if code != 429 {
			t.Fatalf("remapped status = %d, want 429; body=%s", code, body)
		}
		if tries.Load() != 2 {
			t.Fatalf("tries = %d, want 2 (1 initial + 1 pre-stream retry)", tries.Load())
		}
		if !strings.Contains(body, "cloudflare timeout") {
			t.Fatalf("expected original error body preserved, got: %s", body)
		}
	})

	t.Run("mid-stream-never-retried", func(t *testing.T) {
		fresh(t)
		pause := retryPause
		retryPause = time.Millisecond
		t.Cleanup(func() { retryPause = pause })

		var tries atomic.Int64
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.ReadAll(r.Body)
			tries.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(200)
			io.WriteString(w, sse(
				`event: message_start`+"\n"+`data: {"type":"message_start","message":{"id":"m1","type":"message","role":"assistant","model":"m1","content":[],"usage":{"input_tokens":1,"output_tokens":0}}}`,
				`event: content_block_start`+"\n"+`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
				`event: content_block_delta`+"\n"+`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"partial"}}`,
			))
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			// Drop connection mid-stream after text already streamed.
			if hj, ok := w.(http.Hijacker); ok {
				if c, _, err := hj.Hijack(); err == nil {
					c.Close()
				}
			}
		}))
		t.Cleanup(up.Close)

		if err := provider.Save(provider.Provider{ID: "st2", Name: "ST2", Key: "k", Models: []string{"m1"}, Anthropic: up.URL}); err != nil {
			t.Fatal(err)
		}
		installRetryMiddleware(t, `
export function onRetry() {
  return { retry: true, waitMs: 1, status: 429 };
}`, nil)

		code, body := post(t, "/v1/messages", `{"model":"st2/m1","max_tokens":10,"stream":true,"messages":[{"role":"user","content":"hi"}]}`)
		if code != 200 {
			t.Fatalf("mid-stream status = %d, want 200", code)
		}
		if !strings.Contains(body, "partial") {
			t.Fatalf("expected streamed partial text, got %s", body)
		}
		if tries.Load() != 1 {
			t.Fatalf("mid-stream failure must not retry: tries = %d, want 1", tries.Load())
		}
	})
}

// TestOnRetryCodexLayer verifies Layer 4 ("codex") and status remapping on
// Codex's dedicated backend path (/codex/responses).
func TestOnRetryCodexLayer(t *testing.T) {
	codexSignedIn(t)
	pause := retryPause
	retryPause = time.Millisecond
	t.Cleanup(func() { retryPause = pause })

	var posts atomic.Int64
	var mode atomic.Int32 // 0 = retry 524 then succeed, 1 = always 524 + remap to 429, 2 = EOF then succeed
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.ReadAll(r.Body)
		n := posts.Add(1)
		switch mode.Load() {
		case 0:
			if n <= 2 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(524)
				io.WriteString(w, `{"error":{"message":"edge timeout"}}`)
				return
			}
		case 1:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(524)
			io.WriteString(w, `{"error":{"message":"edge timeout"}}`)
			return
		case 2:
			if n == 1 {
				if hj, ok := w.(http.Hijacker); ok {
					if c, _, err := hj.Hijack(); err == nil {
						c.Close()
					}
				}
				return
			}
		}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, sse(
			`data: {"type":"response.created","response":{"id":"r1","model":"gpt-6-luna"}}`,
			`data: {"type":"response.output_text.delta","delta":"codex-ok"}`,
			`data: {"type":"response.completed","response":{"id":"r1","usage":{"input_tokens":5,"output_tokens":2}}}`))
	}))
	t.Cleanup(up.Close)
	forgetCodexLists(t)
	was := provider.CodexBase
	provider.CodexBase = up.URL + "/backend-api/codex"
	t.Cleanup(func() { provider.CodexBase = was })

	if err := provider.Save(provider.Provider{ID: "codex", Models: []string{"gpt-6-luna"}}); err != nil {
		t.Fatal(err)
	}

	installRetryMiddleware(t, `
export function onRetry(attempt) {
  if (attempt.layer === "codex") {
    if (attempt.status === 0 || attempt.status === 524) {
      return attempt.attempt < 2 ? { retry: true, waitMs: 1 } : { retry: false };
    }
  }
  if (attempt.layer === "final" && attempt.status === 524) {
    return { status: 429 };
  }
}`, nil)

	s := New()
	callCodex := func() *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest("POST", CodexPath+"/responses", strings.NewReader(`{"model":"gpt-6-luna","stream":true,"input":"ping"}`))
		req.Header.Set("Authorization", "Bearer chatgpt-token")
		req.Header.Set("chatgpt-account-id", "acct-1")
		req.Header.Set("Accept", "text/event-stream")
		s.Handler().ServeHTTP(rec, req)
		return rec
	}

	// Case 0: retry 524 twice then succeed.
	mode.Store(0)
	posts.Store(0)
	rec := callCodex()
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "codex-ok") {
		t.Fatalf("case 0: code=%d body=%s", rec.Code, rec.Body.String())
	}
	if posts.Load() != 3 {
		t.Fatalf("case 0: posts=%d, want 3", posts.Load())
	}

	// Case 1: always 524 -> 2 retries then remapped to 429.
	mode.Store(1)
	posts.Store(0)
	rec = callCodex()
	if rec.Code != 429 {
		t.Fatalf("case 1: code=%d, want 429; body=%s", rec.Code, rec.Body.String())
	}
	if posts.Load() != 3 {
		t.Fatalf("case 1: posts=%d, want 3", posts.Load())
	}

	// Case 2: EOF (status 0) retried by codex layer.
	mode.Store(2)
	posts.Store(0)
	rec = callCodex()
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "codex-ok") {
		t.Fatalf("case 2: code=%d body=%s", rec.Code, rec.Body.String())
	}
	if posts.Load() != 2 {
		t.Fatalf("case 2: posts=%d, want 2", posts.Load())
	}
}

// TestOnRetryFailOpenCancelAndCap verifies fail-open on throw, immediate client
// cancellation during retry wait, and maxHookRetries upper bound.
func TestOnRetryFailOpenCancelAndCap(t *testing.T) {
	t.Run("fail-open-uses-magpie-default", func(t *testing.T) {
		fresh(t)
		pause := retryPause
		retryPause = time.Millisecond
		t.Cleanup(func() { retryPause = pause })

		var tries atomic.Int64
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.ReadAll(r.Body)
			if tries.Add(1) == 1 {
				w.WriteHeader(503)
				io.WriteString(w, `{"type":"error","error":{"type":"api_error","message":"busy"}}`)
				return
			}
			anthropicOK(w, "default-ok")
		}))
		t.Cleanup(up.Close)

		if err := provider.Save(provider.Provider{ID: "fo1", Name: "FO1", Key: "k", Models: []string{"m1"}, Anthropic: up.URL}); err != nil {
			t.Fatal(err)
		}
		mw := installRetryMiddleware(t, `export function onRetry() { throw new Error("boom"); }`, nil)

		code, body := post(t, "/v1/messages", `{"model":"fo1/m1","max_tokens":10,"messages":[{"role":"user","content":"hi"}]}`)
		if code != 200 || !strings.Contains(body, "default-ok") {
			t.Fatalf("fail-open status %d body %s", code, body)
		}
		if tries.Load() != 2 {
			t.Fatalf("fail-open tries = %d, want 2", tries.Load())
		}
		if st := middleware.States()[mw]; st.Failures == 0 {
			t.Fatalf("expected recorded failure, got %+v", st)
		}
	})

	t.Run("client-cancel-wakes-wait", func(t *testing.T) {
		fresh(t)
		var tries atomic.Int64
		firstSeen := make(chan struct{})
		var once sync.Once
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.ReadAll(r.Body)
			tries.Add(1)
			once.Do(func() { close(firstSeen) })
			w.WriteHeader(503)
			io.WriteString(w, `{"type":"error","error":{"type":"api_error","message":"busy"}}`)
		}))
		t.Cleanup(up.Close)

		if err := provider.Save(provider.Provider{ID: "cn1", Name: "CN1", Key: "k", Models: []string{"m1"}, Anthropic: up.URL}); err != nil {
			t.Fatal(err)
		}
		installRetryMiddleware(t, `
export function onRetry(attempt) {
  if (attempt.layer === "same") return { retry: true, waitMs: 30000 };
}`, nil)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		s := New()
		req := httptest.NewRequest("POST", "/v1/messages", strings.NewReader(`{"model":"cn1/m1","max_tokens":10,"messages":[{"role":"user","content":"hi"}]}`)).WithContext(ctx)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		done := make(chan struct{})
		go func() {
			s.Handler().ServeHTTP(rec, req)
			close(done)
		}()
		<-firstSeen
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("handler did not exit promptly after client cancel during retry wait")
		}
		if tries.Load() != 1 {
			t.Fatalf("tries = %d, want 1", tries.Load())
		}
	})

	t.Run("bounded-by-maxHookRetries", func(t *testing.T) {
		fresh(t)
		var tries atomic.Int64
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.ReadAll(r.Body)
			tries.Add(1)
			w.WriteHeader(503)
			io.WriteString(w, `{"type":"error","error":{"type":"api_error","message":"busy"}}`)
		}))
		t.Cleanup(up.Close)

		if err := provider.Save(provider.Provider{ID: "cap1", Name: "CAP1", Key: "k", Models: []string{"m1"}, Anthropic: up.URL}); err != nil {
			t.Fatal(err)
		}
		installRetryMiddleware(t, `
export function onRetry(attempt) {
  if (attempt.layer === "same") return { retry: true, waitMs: 0 };
  if (attempt.layer === "replan") return { retry: false };
}`, nil)

		code, _ := post(t, "/v1/messages", `{"model":"cap1/m1","max_tokens":10,"messages":[{"role":"user","content":"hi"}]}`)
		if code != 503 {
			t.Fatalf("status = %d, want 503", code)
		}
		if n := tries.Load(); n != int64(maxHookRetries+1) {
			t.Fatalf("tries = %d, want %d (1 initial + maxHookRetries)", n, maxHookRetries+1)
		}
	})
}
