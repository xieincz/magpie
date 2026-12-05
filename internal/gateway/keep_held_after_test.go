package gateway

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tidwall/gjson"
	"github.com/yetone/magpie/internal/provider"
)

func TestKeepHeldThresholdParsing(t *testing.T) {
	old := keepHeldAfter
	keepHeldAfter = 3 * time.Second
	t.Cleanup(func() { keepHeldAfter = old })

	cases := []struct {
		env    string
		wantD  time.Duration
		wantOK bool
	}{
		{"", 3 * time.Second, true},
		{"0", 0, false},
		{"off", 0, false},
		{"OFF", 0, false},
		{"false", 0, false},
		{"disabled", 0, false},
		{"none", 0, false},
		{"0s", 0, false},
		{"-5s", 0, false},
		{"-1", 0, false},
		{"300", 300 * time.Second, true},
		{"5m", 5 * time.Minute, true},
		{"1500ms", 1500 * time.Millisecond, true},
		{"not-a-duration", 3 * time.Second, true},
	}
	for _, tc := range cases {
		t.Run("env="+tc.env, func(t *testing.T) {
			t.Setenv("MAGPIE_KEEP_HELD_AFTER", tc.env)
			gotD, gotOK := keepHeldThreshold()
			if gotD != tc.wantD || gotOK != tc.wantOK {
				t.Fatalf("keepHeldThreshold(%q) = (%s, %v), want (%s, %v)", tc.env, gotD, gotOK, tc.wantD, tc.wantOK)
			}
		})
	}
}

func TestKeepHeldAfterEnvControlsEarlyHeaders(t *testing.T) {
	shortKeep := func(t *testing.T) {
		t.Helper()
		oldAfter, oldEvery, oldWatch, oldPause := keepHeldAfter, keepHeldEvery, watchEvery, retryPause
		keepHeldAfter = 20 * time.Millisecond
		keepHeldEvery = 10 * time.Millisecond
		watchEvery = 5 * time.Millisecond
		retryPause = time.Millisecond
		t.Cleanup(func() {
			keepHeldAfter, keepHeldEvery, watchEvery, retryPause = oldAfter, oldEvery, oldWatch, oldPause
		})
	}

	const remap503JS = `
export function onRetry(attempt) {
  if (attempt.layer === "same") {
    return attempt.attempt < 1 ? { retry: true, waitMs: 40 } : { retry: false };
  }
  if (attempt.layer === "replan") return { retry: false };
  if (attempt.layer === "final" && !attempt.headersSent && !attempt.streamStarted && attempt.status === 503) {
    return { status: 429 };
  }
}`

	t.Run("unset-default-sends-early-200", func(t *testing.T) {
		fresh(t)
		shortKeep(t)
		t.Setenv("MAGPIE_KEEP_HELD_AFTER", "")

		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.ReadAll(r.Body)
			select {
			case <-time.After(80 * time.Millisecond):
			case <-r.Context().Done():
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			io.WriteString(w, `{"type":"error","error":{"type":"api_error","message":"upstream busy"}}`)
		}))
		t.Cleanup(up.Close)

		if err := provider.Save(provider.Provider{ID: "kh-def", Name: "KHDef", Key: "k", Models: []string{"m1"}, Anthropic: up.URL}); err != nil {
			t.Fatal(err)
		}
		installRetryMiddleware(t, remap503JS, nil)

		code, body := post(t, "/v1/messages", `{"model":"kh-def/m1","max_tokens":10,"stream":true,"messages":[{"role":"user","content":"hi"}]}`)
		if code != http.StatusOK || !strings.Contains(body, ": keepalive") {
			t.Fatalf("default unset should send early 200 + keepalive; got %d %q", code, body)
		}
	})

	t.Run("disabled-preserves-remapped-429-across-slow-wait-and-retry-pause", func(t *testing.T) {
		fresh(t)
		shortKeep(t)
		t.Setenv("MAGPIE_KEEP_HELD_AFTER", "0")

		var tries atomic.Int64
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.ReadAll(r.Body)
			tries.Add(1)
			select {
			case <-time.After(80 * time.Millisecond):
			case <-r.Context().Done():
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			io.WriteString(w, `{"type":"error","error":{"type":"api_error","message":"upstream busy"}}`)
		}))
		t.Cleanup(up.Close)

		if err := provider.Save(provider.Provider{ID: "kh-off", Name: "KHOff", Key: "k", Models: []string{"m1"}, Anthropic: up.URL}); err != nil {
			t.Fatal(err)
		}
		installRetryMiddleware(t, remap503JS, nil)

		code, body := post(t, "/v1/messages", `{"model":"kh-off/m1","max_tokens":10,"stream":true,"messages":[{"role":"user","content":"hi"}]}`)
		if code != http.StatusTooManyRequests {
			t.Fatalf("status = %d, want 429; body=%q", code, body)
		}
		if strings.Contains(body, ": keepalive") {
			t.Fatalf("unexpected early keepalive in body: %q", body)
		}
		if tries.Load() != 2 {
			t.Fatalf("tries = %d, want 2", tries.Load())
		}
	})

	t.Run("extended-duration-preserves-remapped-429-below-threshold", func(t *testing.T) {
		fresh(t)
		shortKeep(t)
		t.Setenv("MAGPIE_KEEP_HELD_AFTER", "10s")

		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.ReadAll(r.Body)
			select {
			case <-time.After(80 * time.Millisecond):
			case <-r.Context().Done():
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			io.WriteString(w, `{"type":"error","error":{"type":"api_error","message":"upstream busy"}}`)
		}))
		t.Cleanup(up.Close)

		if err := provider.Save(provider.Provider{ID: "kh-ext", Name: "KHExt", Key: "k", Models: []string{"m1"}, Anthropic: up.URL}); err != nil {
			t.Fatal(err)
		}
		installRetryMiddleware(t, remap503JS, nil)

		code, body := post(t, "/v1/messages", `{"model":"kh-ext/m1","max_tokens":10,"stream":true,"messages":[{"role":"user","content":"hi"}]}`)
		if code != http.StatusTooManyRequests {
			t.Fatalf("status = %d, want 429; body=%q", code, body)
		}
		if strings.Contains(body, ": keepalive") {
			t.Fatalf("unexpected early keepalive below threshold: %q", body)
		}
	})

	t.Run("mid-stream-keepalive-still-runs-when-early-keepalive-disabled", func(t *testing.T) {
		fresh(t)
		shortKeep(t)
		keepFast(t, keepaliveGap, 20*time.Millisecond, keepaliveLongest)
		t.Setenv("MAGPIE_KEEP_HELD_AFTER", "0")

		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.ReadAll(r.Body)
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			io.WriteString(w, sse(
				`event: message_start`+"\n"+`data: {"type":"message_start","message":{"id":"m1","type":"message","role":"assistant","model":"m1","content":[],"usage":{"input_tokens":1,"output_tokens":0}}}`,
				`event: content_block_start`+"\n"+`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
				`event: content_block_delta`+"\n"+`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hello"}}`,
			))
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			select {
			case <-time.After(100 * time.Millisecond):
			case <-r.Context().Done():
				return
			}
			io.WriteString(w, sse(
				`event: content_block_stop`+"\n"+`data: {"type":"content_block_stop","index":0}`,
				`event: message_delta`+"\n"+`data: {"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":1}}`,
				`event: message_stop`+"\n"+`data: {"type":"message_stop"}`,
			))
		}))
		t.Cleanup(up.Close)

		if err := provider.Save(provider.Provider{ID: "kh-mid", Name: "KHMid", Key: "k", Models: []string{"m1"}, Anthropic: up.URL}); err != nil {
			t.Fatal(err)
		}

		code, body := post(t, "/v1/messages", `{"model":"kh-mid/m1","max_tokens":10,"stream":true,"messages":[{"role":"user","content":"hi"}]}`)
		if code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body=%q", code, body)
		}
		if !strings.Contains(body, "hello") {
			t.Fatalf("missing streamed text: %q", body)
		}
		if !strings.Contains(body, ": keepalive") {
			t.Fatalf("mid-stream keepalive missing when MAGPIE_KEEP_HELD_AFTER=0: %q", body)
		}
	})
}

func TestAnthropicStreamErrorTypes(t *testing.T) {
	cases := []struct {
		name     string
		status   int
		msg      string
		wantType string
		wantCode string
	}{
		{"rate-limit-429", http.StatusTooManyRequests, "Too many requests", "rate_limit_error", ""},
		{"overloaded-529", 529, "Overloaded", "overloaded_error", ""},
		{"request-too-large-413", http.StatusRequestEntityTooLarge, "Request Entity Too Large", "request_too_large", ""},
		{"overflow-413", http.StatusRequestEntityTooLarge, "prompt is too long: 210000 tokens > 200000 maximum", "api_error", "context_length_exceeded"},
		{"server-error-503", http.StatusServiceUnavailable, "Service temporarily unavailable", "api_error", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			streamError(rec, provider.Anthropic, "claude-opus-5-5", tc.status, tc.msg)
			body := rec.Body.String()
			var data string
			wantNext := false
			for _, line := range strings.Split(body, "\n") {
				if line == "event: error" {
					wantNext = true
					continue
				}
				if wantNext && strings.HasPrefix(line, "data: ") {
					data = strings.TrimPrefix(line, "data: ")
					break
				}
			}
			if data == "" {
				t.Fatalf("no SSE error event data line in %q", body)
			}
			if got := gjson.Get(data, "error.type").String(); got != tc.wantType {
				t.Fatalf("error.type = %q, want %q; body=%q", got, tc.wantType, body)
			}
			if got := gjson.Get(data, "error.code").String(); got != tc.wantCode {
				t.Fatalf("error.code = %q, want %q; body=%q", got, tc.wantCode, body)
			}
		})
	}
}
