package bridge

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/Sygmei/LightningBNB/internal/mux"
	"github.com/Sygmei/LightningBNB/internal/traffic"
)

func ServeServer(ctx context.Context, session *mux.Session, target string, dialTimeout time.Duration, logf func(string, ...any)) error {
	return ServeServerWithTraffic(ctx, session, target, dialTimeout, logf, nil)
}

func ServeServerWithTraffic(ctx context.Context, session *mux.Session, target string, dialTimeout time.Duration, logf func(string, ...any), counter *traffic.Counter) error {
	return serveServer(ctx, session, dialTimeout, logf, counter, func(ctx context.Context, dialer *net.Dialer, _ string) (net.Conn, string, error) {
		conn, err := dialer.DialContext(ctx, "tcp", target)
		if err != nil {
			return nil, target, fmt.Errorf("target unavailable: %w", err)
		}
		return conn, target, nil
	})
}

// ServeServerWithServicesWithTraffic serves streams by resolving their
// selector against the advertised service list. A selector may be an alias or
// a numeric port, but numeric ports are valid only when advertised. A
// HOST:PORT or NAME@HOST:PORT selector comes from a client proxy port and is
// authorized against the wildcard rules (and fixed services) before dialing.
func ServeServerWithServicesWithTraffic(ctx context.Context, session *mux.Session, host string, services []mux.Service, dialTimeout time.Duration, logf func(string, ...any), counter *traffic.Counter) error {
	router := newWildcardRouter(host, services)
	return serveServer(ctx, session, dialTimeout, logf, counter, func(ctx context.Context, dialer *net.Dialer, selector string) (net.Conn, string, error) {
		if isDialSelector(selector) {
			request, err := parseDialSelector(selector)
			if err != nil {
				return nil, selector, fmt.Errorf("%s: %v", FailureDenied, err)
			}
			target := net.JoinHostPort(request.Host, strconv.Itoa(request.Port))
			// One budget covers DNS resolution and every address attempt.
			dialCtx, cancel := context.WithTimeout(ctx, dialTimeout)
			defer cancel()
			conn, err := router.dial(dialCtx, dialer, request)
			return conn, target, err
		}
		target, ok := resolveFixedService(host, services, selector)
		if !ok {
			return nil, "", errServiceUnavailable
		}
		conn, err := dialer.DialContext(ctx, "tcp", target)
		if err != nil {
			return nil, target, fmt.Errorf("target unavailable: %w", err)
		}
		return conn, target, nil
	})
}

var errServiceUnavailable = errors.New("service unavailable")

func resolveFixedService(host string, services []mux.Service, selector string) (string, bool) {
	for _, service := range services {
		if service.IsWildcard() {
			continue
		}
		if selector == service.Name || (selector == "" && service.Name == "") || selector == strconv.Itoa(service.Port) {
			targetHost := host
			if service.Host != "" {
				targetHost = service.Host
			}
			return net.JoinHostPort(targetHost, strconv.Itoa(service.Port)), true
		}
	}
	return "", false
}

type streamDialer func(ctx context.Context, dialer *net.Dialer, selector string) (net.Conn, string, error)

func serveServer(ctx context.Context, session *mux.Session, dialTimeout time.Duration, logf func(string, ...any), counter *traffic.Counter, dial streamDialer) error {
	if logf == nil {
		logf = func(string, ...any) {}
	}
	dialer := &net.Dialer{Timeout: dialTimeout}
	for {
		stream, err := session.Accept(ctx)
		if err != nil {
			select {
			case <-ctx.Done():
				return nil
			default:
				return err
			}
		}
		go func() {
			dialStarted := time.Now()
			conn, target, err := dial(ctx, dialer, stream.Service())
			if errors.Is(err, errServiceUnavailable) {
				logf("service %q is not available for stream %d", stream.Service(), stream.ID())
				_ = stream.Reject(fmt.Errorf("service unavailable: %s", stream.Service()))
				return
			}
			if err != nil {
				logf("target connection for stream %d service=%q target=%s failed after %s: %v", stream.ID(), stream.Service(), target, time.Since(dialStarted).Round(time.Millisecond), err)
				_ = stream.Reject(err)
				return
			}
			if elapsed := time.Since(dialStarted); elapsed >= time.Second {
				logf("slow target connection for stream %d service=%q target=%s dial=%s", stream.ID(), stream.Service(), target, elapsed.Round(time.Millisecond))
			}
			if err := stream.Approve(); err != nil {
				_ = conn.Close()
				return
			}
			if err := ProxyWithTraffic(conn, stream, counter); err != nil {
				logf("target connection for stream %d service=%q target=%s ended with error: %v", stream.ID(), stream.Service(), target, err)
			}
		}()
	}
}
