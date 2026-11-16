package bridge

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Sygmei/LightningBNB/internal/traffic"
)

const (
	proxyHandshakeTimeout = 30 * time.Second
	proxyIdleTimeout      = 2 * time.Minute

	socks5Version          = 0x05
	socks4Version          = 0x04
	socksMethodNoAuth      = 0x00
	socksMethodUnavailable = 0xff
	socksCommandConnect    = 0x01
	socksAddressIPv4       = 0x01
	socksAddressDomain     = 0x03
	socksAddressIPv6       = 0x04

	socksReplySucceeded          = 0x00
	socksReplyGeneralFailure     = 0x01
	socksReplyNotAllowed         = 0x02
	socksReplyNetworkUnreachable = 0x03
	socksReplyHostUnreachable    = 0x04
	socksReplyConnectionRefused  = 0x05
	socksReplyCommandUnsupported = 0x07
	socksReplyAddressUnsupported = 0x08
)

// handleProxy serves one local proxy-port connection. The first byte selects
// SOCKS5 (0x05); anything else is parsed as an HTTP proxy request (CONNECT or
// an absolute-form http:// request). rule limits destinations to one server
// rule; empty means any rule.
func (c *Client) handleProxy(ctx context.Context, conn net.Conn, rule string) {
	defer conn.Close()
	reader := bufio.NewReader(conn)
	local := &bufferedConn{Conn: conn, reader: reader}
	_ = conn.SetReadDeadline(time.Now().Add(proxyHandshakeTimeout))
	first, err := reader.Peek(1)
	if err != nil {
		return
	}
	switch first[0] {
	case socks5Version:
		c.serveSOCKS5(ctx, local, rule)
	case socks4Version:
		c.logf("rejecting SOCKS4 proxy request from %s: only SOCKS5 is supported", conn.RemoteAddr())
		// SOCKS4 reply: version 0, status 0x5B (request rejected or failed).
		_, _ = conn.Write([]byte{0x00, 0x5b, 0, 0, 0, 0, 0, 0})
	default:
		c.serveHTTPProxy(ctx, local, reader, rule)
	}
}

func (c *Client) serveSOCKS5(ctx context.Context, local *bufferedConn, rule string) {
	host, port, err := readSOCKS5Request(local)
	if err != nil {
		var socksErr *socksError
		if errors.As(err, &socksErr) {
			_ = writeSOCKS5Reply(local, socksErr.reply)
		}
		c.logf("SOCKS5 proxy request from %s failed: %v", local.RemoteAddr(), err)
		return
	}
	_ = local.SetReadDeadline(time.Time{})
	stream, err := c.openStream(ctx, FormatDialSelector(rule, host, port))
	if err != nil {
		c.logf("proxy %s -> %s: %v", local.RemoteAddr(), net.JoinHostPort(host, strconv.Itoa(port)), err)
		_ = writeSOCKS5Reply(local, socksReplyFor(err))
		return
	}
	if err := writeSOCKS5Reply(local, socksReplySucceeded); err != nil {
		_ = stream.Reset(err)
		return
	}
	if err := ProxyWithTraffic(local, stream, c.traffic); err != nil {
		c.logf("proxied connection %s ended with error: %v", local.RemoteAddr(), err)
	}
}

type socksError struct {
	reply byte
	err   error
}

func (e *socksError) Error() string { return e.err.Error() }

// readSOCKS5Request performs the no-authentication SOCKS5 greeting and reads
// a CONNECT request (RFC 1928). Domain names are returned unresolved so the
// server resolves them.
func readSOCKS5Request(conn io.ReadWriter) (string, int, error) {
	header := make([]byte, 2)
	if _, err := io.ReadFull(conn, header); err != nil {
		return "", 0, err
	}
	methods := make([]byte, int(header[1]))
	if _, err := io.ReadFull(conn, methods); err != nil {
		return "", 0, err
	}
	noAuth := false
	for _, method := range methods {
		noAuth = noAuth || method == socksMethodNoAuth
	}
	if !noAuth {
		_, _ = conn.Write([]byte{socks5Version, socksMethodUnavailable})
		return "", 0, errors.New("client offered no supported authentication method (only no-auth is supported)")
	}
	if _, err := conn.Write([]byte{socks5Version, socksMethodNoAuth}); err != nil {
		return "", 0, err
	}

	request := make([]byte, 4)
	if _, err := io.ReadFull(conn, request); err != nil {
		return "", 0, err
	}
	if request[0] != socks5Version {
		return "", 0, &socksError{reply: socksReplyGeneralFailure, err: fmt.Errorf("unexpected SOCKS version %d", request[0])}
	}
	var host string
	switch request[3] {
	case socksAddressIPv4, socksAddressIPv6:
		size := net.IPv4len
		if request[3] == socksAddressIPv6 {
			size = net.IPv6len
		}
		address := make([]byte, size)
		if _, err := io.ReadFull(conn, address); err != nil {
			return "", 0, err
		}
		host = net.IP(address).String()
	case socksAddressDomain:
		length := make([]byte, 1)
		if _, err := io.ReadFull(conn, length); err != nil {
			return "", 0, err
		}
		name := make([]byte, int(length[0]))
		if _, err := io.ReadFull(conn, name); err != nil {
			return "", 0, err
		}
		host = string(name)
	default:
		return "", 0, &socksError{reply: socksReplyAddressUnsupported, err: fmt.Errorf("unsupported SOCKS address type %d", request[3])}
	}
	portBytes := make([]byte, 2)
	if _, err := io.ReadFull(conn, portBytes); err != nil {
		return "", 0, err
	}
	port := int(binary.BigEndian.Uint16(portBytes))
	if request[1] != socksCommandConnect {
		return "", 0, &socksError{reply: socksReplyCommandUnsupported, err: fmt.Errorf("unsupported SOCKS command %d (only CONNECT is supported)", request[1])}
	}
	if host == "" || port == 0 {
		return "", 0, &socksError{reply: socksReplyAddressUnsupported, err: errors.New("empty SOCKS destination")}
	}
	return host, port, nil
}

func writeSOCKS5Reply(w io.Writer, reply byte) error {
	// The bound address is not meaningful across the bridge; report 0.0.0.0:0.
	_, err := w.Write([]byte{socks5Version, reply, 0x00, socksAddressIPv4, 0, 0, 0, 0, 0, 0})
	return err
}

func socksReplyFor(err error) byte {
	switch DialFailure(err) {
	case FailureDenied:
		return socksReplyNotAllowed
	case FailureRefused:
		return socksReplyConnectionRefused
	case FailureDNS, FailureTimeout:
		return socksReplyHostUnreachable
	case FailureUnreachable:
		return socksReplyNetworkUnreachable
	}
	return socksReplyGeneralFailure
}

func httpStatusFor(err error) int {
	switch DialFailure(err) {
	case FailureDenied:
		return http.StatusForbidden
	case FailureTimeout:
		return http.StatusGatewayTimeout
	}
	if errors.Is(err, errLinkUnavailable) {
		return http.StatusServiceUnavailable
	}
	return http.StatusBadGateway
}

// serveHTTPProxy handles HTTP proxy requests on one local connection until it
// is closed or switched to a CONNECT tunnel.
func (c *Client) serveHTTPProxy(ctx context.Context, local *bufferedConn, reader *bufio.Reader, rule string) {
	for {
		request, err := http.ReadRequest(reader)
		if err != nil {
			if !errors.Is(err, io.EOF) && !isExpectedNetworkClose(err) && !isTimeout(err) {
				writeHTTPError(local, http.StatusBadRequest, "malformed proxy request")
			}
			return
		}
		_ = local.SetReadDeadline(time.Time{})
		if request.Method == http.MethodConnect {
			c.serveHTTPConnect(ctx, local, request, rule)
			return
		}
		if !c.forwardHTTPRequest(ctx, local, request, rule) {
			return
		}
		_ = local.SetReadDeadline(time.Now().Add(proxyIdleTimeout))
	}
}

func (c *Client) serveHTTPConnect(ctx context.Context, local *bufferedConn, request *http.Request, rule string) {
	host, port, err := splitProxyTarget(request.Host, 0)
	if err != nil {
		writeHTTPError(local, http.StatusBadRequest, err.Error())
		return
	}
	stream, err := c.openStream(ctx, FormatDialSelector(rule, host, port))
	if err != nil {
		c.logf("proxy %s -> %s: %v", local.RemoteAddr(), request.Host, err)
		writeHTTPError(local, httpStatusFor(err), err.Error())
		return
	}
	if _, err := io.WriteString(local, "HTTP/1.1 200 Connection established\r\n\r\n"); err != nil {
		_ = stream.Reset(err)
		return
	}
	// Bytes the client sent after the CONNECT headers (for example an early
	// TLS ClientHello) are still buffered in local and are forwarded first.
	if err := ProxyWithTraffic(local, stream, c.traffic); err != nil {
		c.logf("proxied connection %s ended with error: %v", local.RemoteAddr(), err)
	}
}

// forwardHTTPRequest relays one absolute-form request (GET http://host/...).
// It reports whether the local connection may carry another request.
func (c *Client) forwardHTTPRequest(ctx context.Context, local *bufferedConn, request *http.Request, rule string) bool {
	if !request.URL.IsAbs() || request.URL.Host == "" {
		writeHTTPError(local, http.StatusBadRequest, "this is a LightningBNB proxy port; send absolute-form proxy requests or CONNECT")
		return false
	}
	if request.URL.Scheme != "http" && request.URL.Scheme != "https" {
		writeHTTPError(local, http.StatusBadRequest, "unsupported URL scheme "+request.URL.Scheme)
		return false
	}
	if strings.EqualFold(request.Header.Get("Expect"), "100-continue") {
		// The upstream transport sends the body immediately, so release a
		// client waiting for permission to send it.
		if _, err := io.WriteString(local, "HTTP/1.1 100 Continue\r\n\r\n"); err != nil {
			return false
		}
		request.Header.Del("Expect")
	}
	outgoing := request.Clone(ctx)
	outgoing.RequestURI = ""
	outgoing.Close = false
	removeHopByHopHeaders(outgoing.Header)

	response, err := c.httpTransport(rule).RoundTrip(outgoing)
	if err != nil {
		c.logf("proxy %s -> %s: %v", local.RemoteAddr(), request.URL.Host, err)
		writeHTTPError(local, httpStatusFor(err), err.Error())
		return false
	}
	defer response.Body.Close()
	removeHopByHopHeaders(response.Header)
	keepAlive := !request.Close && !response.Close && request.ProtoAtLeast(1, 1)
	response.Close = !keepAlive
	if err := response.Write(local); err != nil {
		return false
	}
	return keepAlive
}

// httpTransport returns the pooled transport for one proxy rule. Its dialer
// opens multiplexed streams, so keep-alive connections are bridged streams.
func (c *Client) httpTransport(rule string) *http.Transport {
	c.transportsMu.Lock()
	defer c.transportsMu.Unlock()
	if c.transports == nil {
		c.transports = make(map[string]*http.Transport)
	}
	if transport := c.transports[rule]; transport != nil {
		return transport
	}
	transport := &http.Transport{
		Proxy: nil,
		DialContext: func(ctx context.Context, _, address string) (net.Conn, error) {
			host, port, err := splitProxyTarget(address, 80)
			if err != nil {
				return nil, err
			}
			stream, err := c.openStream(ctx, FormatDialSelector(rule, host, port))
			if err != nil {
				return nil, err
			}
			return &countingConn{Conn: stream, counter: c.traffic}, nil
		},
		DisableCompression:  true,
		IdleConnTimeout:     30 * time.Second,
		MaxIdleConnsPerHost: 2,
		ForceAttemptHTTP2:   false,
	}
	c.transports[rule] = transport
	return transport
}

func splitProxyTarget(address string, defaultPort int) (string, int, error) {
	host, portText, err := net.SplitHostPort(address)
	if err != nil {
		if defaultPort == 0 {
			return "", 0, fmt.Errorf("proxy target %q must be HOST:PORT", address)
		}
		host, portText = address, strconv.Itoa(defaultPort)
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 || host == "" {
		return "", 0, fmt.Errorf("invalid proxy target %q", address)
	}
	return host, port, nil
}

var hopByHopHeaders = []string{
	"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate",
	"Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade",
}

func removeHopByHopHeaders(header http.Header) {
	for _, field := range header.Values("Connection") {
		for _, name := range strings.Split(field, ",") {
			if name = strings.TrimSpace(name); name != "" {
				header.Del(name)
			}
		}
	}
	for _, name := range hopByHopHeaders {
		header.Del(name)
	}
}

func writeHTTPError(w io.Writer, status int, message string) {
	body := message + "\n"
	_, _ = fmt.Fprintf(w, "HTTP/1.1 %d %s\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s",
		status, http.StatusText(status), len(body), body)
}

func isTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

// bufferedConn reads through the bufio.Reader used to sniff the proxy
// protocol so no early client bytes are lost, and preserves half-closes.
type bufferedConn struct {
	net.Conn
	reader *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) { return c.reader.Read(p) }

func (c *bufferedConn) CloseWrite() error {
	if writer, ok := c.Conn.(closeWriter); ok {
		return writer.CloseWrite()
	}
	return nil
}

// countingConn records proxied HTTP bytes on bridged streams. TX is
// client-to-server and RX server-to-client, matching ProxyWithTraffic.
type countingConn struct {
	net.Conn
	counter *traffic.Counter
}

func (c *countingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 && c.counter != nil {
		c.counter.AddRX(uint64(n))
	}
	return n, err
}

func (c *countingConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n > 0 && c.counter != nil {
		c.counter.AddTX(uint64(n))
	}
	return n, err
}
