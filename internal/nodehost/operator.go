package nodehost

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/orivstelq/logmantle/internal/rpcbound"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type operatorServer struct {
	server   *http.Server
	listener net.Listener
	failure  chan error
	done     chan struct{}
}

func prepareOperator(address string) (*operatorServer, error) {
	l, err := net.Listen("tcp", address)
	if err != nil {
		return nil, fmt.Errorf("bind operator listener: %w", err)
	}
	return &operatorServer{
		listener: rpcbound.Limit(l, 8), failure: make(chan error, 1),
		server: &http.Server{
			ReadHeaderTimeout: time.Second, ReadTimeout: 2 * time.Second, WriteTimeout: 2 * time.Second,
			IdleTimeout: 10 * time.Second, MaxHeaderBytes: 8 << 10,
		},
	}, nil
}

func (s *operatorServer) start(h *Host) {
	slots := make(chan struct{}, 2)
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(h.metrics.registry, promhttp.HandlerOpts{MaxRequestsInFlight: 2, Timeout: time.Second}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		if h.Status().Stopped {
			http.Error(w, "stopped", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintln(w, "healthy")
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		state := h.Status()
		if !h.streamEnabled || !state.IsLeader || !state.MutationCapacity {
			http.Error(w, "leader operations unavailable", http.StatusServiceUnavailable)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			http.Error(w, "readiness probes busy", http.StatusServiceUnavailable)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 300*time.Millisecond)
		defer cancel()
		if _, err := h.Read(ctx, 1); err != nil {
			http.Error(w, "quorum barrier unavailable", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintln(w, "ready for linearizable operations")
	})
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(h.Status())
	})
	s.server.Handler = mux
	s.done = make(chan struct{})
	go func() {
		defer close(s.done)
		if err := s.server.Serve(s.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.failure <- fmt.Errorf("serve operator endpoints: %w", err)
		}
	}()
}

func (s *operatorServer) close() {
	if s.done == nil {
		s.listener.Close()
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.server.Shutdown(ctx); err != nil {
		s.server.Close()
	}
	<-s.done
}
