package balancer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func waitForProxyMetrics(t *testing.T, b *Balancer, expected ...string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		response := httptest.NewRecorder()
		b.AdminHandler().ServeHTTP(response, httptest.NewRequest("GET", "http://admin/metrics", nil))
		var missing []string
		for _, metric := range expected {
			if !strings.Contains(response.Body.String(), metric+"\n") {
				missing = append(missing, metric)
			}
		}
		if len(missing) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("missing metrics: %v\n%s", missing, response.Body.String())
		}
		time.Sleep(time.Millisecond)
	}
}

func expireBackendCooldown(t *testing.T, b *Balancer) {
	t.Helper()
	b.pool.mu.Lock()
	defer b.pool.mu.Unlock()
	backend := b.pool.backends[0]
	if backend.openUntil.IsZero() || backend.probing || backend.active != 0 {
		t.Fatalf("expected an idle open circuit: %+v", backend)
	}
	backend.openUntil = time.Now().Add(-time.Second)
}

func TestRecoveryProbeStreamsAndReleasesCircuit(t *testing.T) {
	for _, mode := range []string{"success", "truncated", "canceled"} {
		t.Run(mode, func(t *testing.T) {
			var calls atomic.Int64
			release := make(chan struct{})
			var once sync.Once
			finish := func() { once.Do(func() { close(release) }) }
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch calls.Add(1) {
				case 1:
					http.Error(w, "unavailable", http.StatusInternalServerError)
				case 2:
					w.Header().Set("Content-Type", "text/event-stream")
					w.Header().Set("Content-Length", "13")
					io.WriteString(w, "first\n")
					w.(http.Flusher).Flush()
					select {
					case <-release:
						if mode == "success" {
							io.WriteString(w, "second\n")
						}
					case <-r.Context().Done():
					}
				default:
					io.WriteString(w, "recovered")
				}
			}))
			t.Cleanup(upstream.Close)
			b, proxy := testProxy(t, Config{
				Backends: []string{upstream.URL}, Timeout: 5 * time.Second,
				FailureThreshold: 1, Cooldown: time.Hour,
			})
			t.Cleanup(finish)
			client := proxy.Client()
			client.Timeout = 3 * time.Second
			request := func(wantStatus int, wantBody string) {
				t.Helper()
				response, err := client.Get(proxy.URL)
				if err != nil {
					t.Fatal(err)
				}
				defer response.Body.Close()
				body, err := io.ReadAll(response.Body)
				if err != nil || response.StatusCode != wantStatus || !strings.Contains(string(body), wantBody) {
					t.Fatalf("response = %d %q, error = %v; want %d %q", response.StatusCode, body, err, wantStatus, wantBody)
				}
			}
			backendMetric := func(name, value string) string {
				return name + `{backend="` + upstream.URL + `"} ` + value
			}
			requestMetric := func(code, value string) string {
				return `lb_requests_total{backend="` + upstream.URL + `",code="` + code + `"} ` + value
			}

			request(http.StatusInternalServerError, "unavailable")
			waitForProxyMetrics(t, b, requestMetric("500", "1"), backendMetric("lb_backend_circuit_state", "1"), "lb_active_requests 0")
			expireBackendCooldown(t, b)
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			probe, err := http.NewRequestWithContext(ctx, "GET", proxy.URL, nil)
			if err != nil {
				t.Fatal(err)
			}
			response, err := client.Do(probe)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { response.Body.Close() })
			prefix := make([]byte, len("first\n"))
			if _, err := io.ReadFull(response.Body, prefix); err != nil || response.StatusCode != 200 || string(prefix) != "first\n" {
				t.Fatalf("probe response = %d %q, error = %v", response.StatusCode, prefix, err)
			}
			waitForProxyMetrics(t, b,
				backendMetric("lb_backend_circuit_state", "2"),
				backendMetric("lb_backend_active_requests", "1"),
				backendMetric("lb_backend_failures_total", "1"), "lb_active_requests 1",
			)
			request(http.StatusServiceUnavailable, "all backend circuits are open")
			if calls.Load() != 2 {
				t.Fatalf("backend received %d requests while a recovery probe was running, want 2", calls.Load())
			}

			if mode == "canceled" {
				cancel()
			} else {
				finish()
			}
			rest, err := io.ReadAll(response.Body)
			response.Body.Close()
			switch mode {
			case "success":
				if err != nil || string(rest) != "second\n" {
					t.Fatalf("completed probe = %q, error = %v", rest, err)
				}
			case "truncated":
				if !errors.Is(err, io.ErrUnexpectedEOF) || len(rest) != 0 {
					t.Fatalf("truncated probe = %q, error = %v", rest, err)
				}
			case "canceled":
				if !errors.Is(err, context.Canceled) || len(rest) != 0 {
					t.Fatalf("canceled probe = %q, error = %v", rest, err)
				}
			}
			state, failures := "0", "1"
			if mode != "success" {
				state = "1"
			}
			if mode == "truncated" {
				failures = "2"
			}
			waitForProxyMetrics(t, b,
				requestMetric("200", "1"), backendMetric("lb_backend_circuit_state", state),
				backendMetric("lb_backend_active_requests", "0"),
				backendMetric("lb_backend_failures_total", failures), "lb_active_requests 0",
			)
			if mode == "truncated" {
				request(http.StatusServiceUnavailable, "all backend circuits are open")
				if calls.Load() != 2 {
					t.Fatal("failed probe did not restart the cooldown")
				}
				expireBackendCooldown(t, b)
			}
			request(http.StatusOK, "recovered")
			if calls.Load() != 3 {
				t.Fatalf("backend received %d requests, want 3", calls.Load())
			}
			waitForProxyMetrics(t, b,
				requestMetric("200", "2"), backendMetric("lb_backend_circuit_state", "0"),
				backendMetric("lb_backend_active_requests", "0"),
				backendMetric("lb_backend_failures_total", failures), "lb_active_requests 0",
			)
		})
	}
}

func TestNonServerErrorsResetCircuitFailureStreak(t *testing.T) {
	for _, status := range []int{http.StatusNoContent, http.StatusFound, http.StatusNotFound} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			var calls atomic.Int64
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1)%3 == 0 {
					w.WriteHeader(status)
					return
				}
				w.WriteHeader(http.StatusInternalServerError)
			}))
			t.Cleanup(upstream.Close)
			b, _ := testProxy(t, Config{Backends: []string{upstream.URL}, Timeout: time.Second})
			for i, want := range []int{500, 500, status, 500, 500, status} {
				response := httptest.NewRecorder()
				b.ServeHTTP(response, httptest.NewRequest("GET", "http://proxy/", nil))
				if response.Code != want {
					t.Fatalf("request %d: status = %d, want %d", i+1, response.Code, want)
				}
				backend := b.pool.backends[0]
				if backend.failures != (i+1)%3 || !backend.openUntil.IsZero() || backend.active != 0 || len(b.slots) != 0 {
					t.Fatalf("request %d: circuit = %+v, occupied slots = %d", i+1, backend, len(b.slots))
				}
			}
			if calls.Load() != 6 {
				t.Fatalf("backend received %d requests, want 6", calls.Load())
			}
			waitForProxyMetrics(t, b,
				`lb_backend_failures_total{backend="`+upstream.URL+`"} 4`,
				`lb_requests_total{backend="`+upstream.URL+`",code="500"} 4`,
				fmt.Sprintf(`lb_requests_total{backend="%s",code="%d"} 2`, upstream.URL, status),
			)
		})
	}
}
