package balancer

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strconv"
	"time"
)

type Balancer struct {
	pool      *pool
	transport *http.Transport
	timeout   time.Duration
	limiter   *limiter
	slots     chan struct{}
	metrics   *metrics
}

func New(config Config) (*Balancer, error) {
	if config.Algorithm == "" {
		config.Algorithm = "round-robin"
	}
	if config.FailureThreshold == 0 {
		config.FailureThreshold = 3
	}
	if config.Cooldown == 0 {
		config.Cooldown = 10 * time.Second
	}
	if config.Burst == 0 {
		config.Burst = 40
	}
	targets, err := config.targets()
	if err != nil {
		return nil, err
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.MaxIdleConns = 100
	transport.MaxIdleConnsPerHost = 20
	transport.ResponseHeaderTimeout = config.Timeout
	p := &pool{algorithm: config.Algorithm, failureThreshold: config.FailureThreshold, cooldown: config.Cooldown}
	for _, target := range targets {
		p.backends = append(p.backends, &backend{url: target})
	}
	b := &Balancer{
		pool: p, transport: transport, timeout: config.Timeout,
		limiter: newLimiter(config.Rate, config.Burst), slots: make(chan struct{}, 256),
	}
	b.metrics = newMetrics(p, b.slots)
	return b, nil
}

func (b *Balancer) Close() {
	b.transport.CloseIdleConnections()
}

func (b *Balancer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	backendName := "none"
	response := &responseWriter{ResponseWriter: w}
	w = response
	defer func() {
		status := response.status
		if status == 0 {
			status = http.StatusOK
			if r.Context().Err() != nil {
				status = 499
			}
		}
		b.metrics.observe(backendName, status, time.Since(started))
	}()
	if r.Method == http.MethodConnect || r.Header.Get("Upgrade") != "" {
		writeError(w, http.StatusBadRequest, "only ordinary HTTP requests are supported")
		return
	}
	client, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		client = r.RemoteAddr
	}
	if allowed, retry := b.limiter.allow(client, time.Now()); !allowed {
		w.Header().Set("Retry-After", strconv.Itoa(retry))
		writeError(w, http.StatusTooManyRequests, "client request limit reached")
		return
	}
	select {
	case b.slots <- struct{}{}:
		defer func() { <-b.slots }()
	default:
		writeError(w, http.StatusServiceUnavailable, "proxy is at capacity")
		return
	}
	clientContext := r.Context()
	ctx, cancel := context.WithTimeout(clientContext, b.timeout)
	defer cancel()
	body, ok := b.readRequestBody(w, r)
	if !ok {
		return
	}
	r = r.WithContext(ctx)
	r.Body = io.NopCloser(bytes.NewReader(body))
	r.ContentLength = int64(len(body))
	r.TransferEncoding = nil
	if len(body) == 0 {
		r.Body = http.NoBody
	}
	reservation := b.pool.pick(time.Now())
	if reservation == nil {
		writeError(w, http.StatusServiceUnavailable, "all backend circuits are open")
		return
	}
	backendName = reservation.backend.url.String()
	b.forward(w, r, reservation, clientContext)
}

func writeError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]string{"error": message})
}
