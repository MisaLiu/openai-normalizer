package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"golang.org/x/net/proxy"
)

type config struct {
	listen, upstream, proxy string
	maxBytes, totalBytes    int64
	maxWait                 time.Duration
}

type gatewayError struct {
	status int
	code   string
	err    error
}

func (e *gatewayError) Error() string { return e.err.Error() }
func (e *gatewayError) Unwrap() error { return e.err }

func main() {
	c := config{}
	flag.StringVar(&c.listen, "listen", "127.0.0.1:8080", "HTTP listen address")
	flag.StringVar(&c.upstream, "upstream", os.Getenv("NORMALIZER_UPSTREAM"), "upstream API prefix, e.g. https://api.openai.com/v1")
	flag.StringVar(&c.proxy, "proxy", os.Getenv("NORMALIZER_PROXY"), "outbound http(s):// or socks5(h):// proxy; empty means direct")
	flag.Int64Var(&c.maxBytes, "max-buffer-bytes", 8<<20, "per-request raw buffer and decoded event limit")
	flag.Int64Var(&c.totalBytes, "max-total-buffer-bytes", 128<<20, "global raw buffer budget")
	flag.DurationVar(&c.maxWait, "max-wait", 0, "maximum wait for effective output; 0 disables")
	flag.Parse()
	if err := run(c); err != nil {
		slog.Error("normalizer stopped", "error", err)
		os.Exit(1)
	}
}

func run(c config) error {
	target, err := url.Parse(c.upstream)
	if err != nil || target == nil || target.Host == "" || (target.Scheme != "http" && target.Scheme != "https") || target.RawQuery != "" || target.Fragment != "" || target.User != nil {
		return errors.New("upstream must be an http(s) API prefix without credentials, query or fragment")
	}
	if c.maxBytes <= 0 || c.totalBytes <= 0 || c.maxWait < 0 {
		return errors.New("buffer limits must be positive and max-wait nonnegative")
	}
	transport, err := makeTransport(c.proxy)
	if err != nil {
		return err
	}
	defer transport.CloseIdleConnections()
	budget := &bufferBudget{limit: c.totalBytes}
	rp := &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(target)
			// Preserve caller-supplied forwarding headers; do not add new ones.
			for _, key := range []string{"Forwarded", "X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Proto"} {
				if values, ok := r.In.Header[key]; ok {
					r.Out.Header[key] = append([]string(nil), values...)
				}
			}
		},
		Transport:      transport,
		FlushInterval:  -1,
		ModifyResponse: func(resp *http.Response) error { return gateResponse(resp, c, budget) },
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if r.Context().Err() != nil {
				return
			}
			status, code := http.StatusBadGateway, "upstream_connection_error"
			var ge *gatewayError
			if errors.As(err, &ge) {
				status, code = ge.status, ge.code
			}
			slog.Warn("request failed", "status", status, "code", code)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"message": errorMessage(code), "type": "proxy_error", "code": code}})
		},
	}
	server := &http.Server{Addr: c.listen, Handler: rp, ReadHeaderTimeout: 15 * time.Second, IdleTimeout: 90 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if server.Shutdown(shutdown) != nil {
			_ = server.Close()
		}
	}()
	slog.Info("normalizer listening", "address", c.listen, "upstream", target.String(), "proxy_enabled", c.proxy != "")
	err = server.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		<-shutdownDone
		return nil
	}
	return err
}

func errorMessage(code string) string {
	switch code {
	case "buffer_limit_exceeded":
		return "Upstream response exceeded the buffering limit before effective output."
	case "output_wait_timeout":
		return "Timed out waiting for effective upstream output."
	case "incomplete_stream":
		return "Upstream stream ended before effective output or a normal completion event."
	case "unsupported_encoding":
		return "Unsupported upstream SSE content encoding."
	default:
		return "Failed to receive a complete upstream response."
	}
}

func makeTransport(proxyURL string) (*http.Transport, error) {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil
	t.DisableCompression = true
	t.ResponseHeaderTimeout = 60 * time.Second
	t.DialContext = (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	if proxyURL == "" {
		return t, nil
	}
	u, err := url.Parse(proxyURL)
	if err != nil || u == nil || u.Host == "" {
		return nil, errors.New("invalid proxy URL")
	}
	if u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return nil, errors.New("proxy URL cannot contain path, query or fragment")
	}
	switch u.Scheme {
	case "http", "https":
		t.Proxy = http.ProxyURL(u)
	case "socks5", "socks5h":
		var auth *proxy.Auth
		if u.User != nil {
			password, _ := u.User.Password()
			auth = &proxy.Auth{User: u.User.Username(), Password: password}
		}
		address := u.Host
		if u.Port() == "" {
			address = net.JoinHostPort(u.Hostname(), "1080")
		}
		d, err := proxy.SOCKS5("tcp", address, auth, &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second})
		if err != nil {
			return nil, fmt.Errorf("configure SOCKS proxy: %w", err)
		}
		cd, ok := d.(proxy.ContextDialer)
		if !ok {
			return nil, errors.New("SOCKS dialer does not support cancellation")
		}
		t.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			if u.Scheme == "socks5" {
				host, port, err := net.SplitHostPort(address)
				if err != nil {
					return nil, err
				}
				if net.ParseIP(host) == nil {
					ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
					if err != nil {
						return nil, err
					}
					if len(ips) == 0 {
						return nil, errors.New("upstream DNS returned no addresses")
					}
					var lastErr error
					for _, ip := range ips {
						conn, err := cd.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
						if err == nil {
							return conn, nil
						}
						lastErr = err
						if ctx.Err() != nil {
							return nil, ctx.Err()
						}
					}
					return nil, lastErr
				}
			}
			return cd.DialContext(ctx, network, address)
		}
	default:
		return nil, errors.New("proxy scheme must be http, https, socks5 or socks5h")
	}
	return t, nil
}

func protocolFor(path string) string {
	path = strings.TrimSuffix(path, "/")
	if strings.HasSuffix(path, "/chat/completions") {
		return "chat"
	}
	if strings.HasSuffix(path, "/responses") {
		return "responses"
	}
	return ""
}
