// Package httpx contains the HTTP plumbing shared by all services.
//
// All service-to-service traffic uses HTTP/2 over cleartext ("h2c", prior
// knowledge). Why: in a retry storm, clients abandon thousands of requests
// per second. Over HTTP/1.1, abandoning a request means closing its TCP
// connection, and the resulting connection churn exhausts ephemeral ports
// (especially on Windows), which would add a failure mode that has nothing
// to do with the one we are studying. Over HTTP/2, abandoning a request is a
// cheap RST_STREAM on a long-lived connection.
// (Rejected alternative: gRPC. It also uses HTTP/2, but it propagates
// deadlines automatically, and we want deadline propagation to be an
// explicit, switchable mitigation.)
package httpx

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"syscall"
	"time"
)

// RegisterPprof exposes Go's profiler under /debug/pprof/ on a service's
// admin mux. Ports bind to localhost only, so this is not exposed.
func RegisterPprof(mux *http.ServeMux) {
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
}

// NewServer returns a server that accepts both HTTP/1.1 (for humans, curl
// and the Python tooling) and h2c (for service-to-service traffic).
func NewServer(addr string, h http.Handler) *http.Server {
	var p http.Protocols
	p.SetHTTP1(true)
	p.SetUnencryptedHTTP2(true)
	return &http.Server{
		Addr:              addr,
		Handler:           h,
		Protocols:         &p,
		ReadHeaderTimeout: 5 * time.Second,
		// Allow deep in-flight concurrency on one connection; the whole point
		// of the lab is to let queues grow, not to cap them in the transport.
		HTTP2: &http.HTTP2Config{MaxConcurrentStreams: 4096},
	}
}

// NewClient returns an h2c client. Timeouts are set per request via context,
// never on the client, because each hop has its own timeout policy.
func NewClient() *http.Client {
	var p http.Protocols
	p.SetUnencryptedHTTP2(true)
	tr := &http.Transport{
		Protocols:           &p,
		MaxIdleConnsPerHost: 64,
		IdleConnTimeout:     90 * time.Second,
		DialContext: (&net.Dialer{
			Timeout:   2 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		HTTP2: &http.HTTP2Config{MaxConcurrentStreams: 4096},
	}
	return &http.Client{Transport: tr}
}

// NewHTTP1Client returns a plain HTTP/1.1 client, used for low-rate control
// calls (for example the fault proxy calling admin endpoints).
func NewHTTP1Client(timeout time.Duration) *http.Client {
	return &http.Client{Timeout: timeout}
}

// WriteJSON writes v as a JSON response with the given status.
func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// WriteError writes a small JSON error body. The reason string ends up in
// the load generator's per-attempt log, so keep it short and stable.
func WriteError(w http.ResponseWriter, status int, reason string) {
	WriteJSON(w, status, map[string]string{"error": reason})
}

// ReadJSON decodes a JSON request body into v with a size limit.
func ReadJSON(r *http.Request, v any) error {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		return fmt.Errorf("read body: %w", err)
	}
	if len(body) == 0 {
		return errors.New("empty body")
	}
	if err := json.Unmarshal(body, v); err != nil {
		return fmt.Errorf("decode JSON: %w", err)
	}
	return nil
}

// PostJSON sends a JSON body and returns an error for non-2xx responses.
func PostJSON(ctx context.Context, c *http.Client, url string, v any) error {
	var body io.Reader
	if v != nil {
		raw, err := json.Marshal(v)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("POST %s: status %d", url, resp.StatusCode)
	}
	return nil
}

// Serve runs srv until SIGINT/SIGTERM, then shuts down gracefully.
func Serve(srv *http.Server, log *slog.Logger) {
	go func() {
		log.Info("listening", "addr", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("server failed", "addr", srv.Addr, "err", err)
			os.Exit(1)
		}
	}()
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
	log.Info("stopped")
}
