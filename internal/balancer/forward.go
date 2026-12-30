package balancer

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httputil"
	"time"
)

func (b *Balancer) forward(w http.ResponseWriter, r *http.Request, reservation *reservation, clientContext context.Context) {
	ctx := r.Context()
	result := healthy
	defer func() {
		panicValue := recover()
		if clientContext.Err() != nil {
			result = canceled
		} else if panicValue != nil || ctx.Err() != nil {
			result = failed
		}
		b.pool.finish(reservation, result, time.Now())
		if result == failed {
			b.metrics.failures.WithLabelValues(reservation.backend.url.String()).Inc()
		}
		if panicValue != nil {
			panic(panicValue)
		}
	}()
	proxy := httputil.ReverseProxy{
		Rewrite: func(req *httputil.ProxyRequest) {
			req.SetURL(reservation.backend.url)
			req.SetXForwarded()
		},
		Transport: b.transport,
		ErrorLog:  log.New(io.Discard, "", 0),
		ModifyResponse: func(response *http.Response) error {
			if response.StatusCode >= 500 {
				result = failed
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, req *http.Request, err error) {
			result = failed
			if clientContext.Err() != nil {
				return
			}
			if errors.Is(err, context.DeadlineExceeded) || ctx.Err() == context.DeadlineExceeded {
				writeError(w, http.StatusGatewayTimeout, "backend timed out")
				return
			}
			writeError(w, http.StatusBadGateway, "backend unavailable")
		},
	}
	proxy.ServeHTTP(w, r)
}
