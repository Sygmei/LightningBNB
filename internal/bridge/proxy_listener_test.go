package bridge

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Sygmei/LightningBNB/internal/mux"
)

// startProxyBridge connects a client bridge proxy port to a server bridge
// with the given rules over an in-memory mux session.
func startProxyBridge(t *testing.T, ctx context.Context, selector string, services []mux.Service) string {
	t.Helper()
	clientWire, serverWire := net.Pipe()
	clientMux := mux.NewClient(clientWire, 16)
	serverMux := mux.NewServerWithServicesAndCompressionAndTraffic(serverWire, 16, false, nil, services)
	t.Cleanup(func() {
		_ = clientMux.Close()
		_ = serverMux.Close()
	})
	go func() {
		_ = ServeServerWithServicesWithTraffic(ctx, serverMux, "localhost", services, time.Second, nil, nil)
	}()
	availability := &testAvailability{bound: true, done: make(chan struct{})}
	client := NewClient(time.Second, 16, nil)
	client.SetEndpoint(&Endpoint{Link: availability, Mux: clientMux})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = client.ServeServices(ctx, map[string][]net.Listener{selector: {listener}}) }()
	return listener.Addr().String()
}

var loopbackRule = mux.Service{Name: "loop", Host: "127.0.0.1", Port: 1, PortEnd: 65535}

func socks5Connect(t *testing.T, proxyAddr string, host string, port int) (net.Conn, byte) {
	t.Helper()
	conn, err := net.Dial("tcp", proxyAddr)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := conn.Write([]byte{5, 1, 0}); err != nil {
		t.Fatal(err)
	}
	method := make([]byte, 2)
	if _, err := io.ReadFull(conn, method); err != nil || method[0] != 5 || method[1] != 0 {
		t.Fatalf("method reply = %v, %v", method, err)
	}
	request := []byte{5, 1, 0, 3, byte(len(host))}
	request = append(request, host...)
	request = binary.BigEndian.AppendUint16(request, uint16(port))
	if _, err := conn.Write(request); err != nil {
		t.Fatal(err)
	}
	reply := make([]byte, 10)
	if _, err := io.ReadFull(conn, reply); err != nil {
		t.Fatal(err)
	}
	return conn, reply[1]
}

func TestSOCKS5ProxyForwardsThroughExplicitRule(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	target, _ := startEchoServer(t, ctx)
	defer target.Close()
	proxyAddr := startProxyBridge(t, ctx, "*", []mux.Service{loopbackRule})

	conn, reply := socks5Connect(t, proxyAddr, "127.0.0.1", target.Addr().(*net.TCPAddr).Port)
	defer conn.Close()
	if reply != socksReplySucceeded {
		t.Fatalf("SOCKS reply = %d", reply)
	}
	if _, err := conn.Write([]byte("through socks")); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len("through socks"))
	if _, err := io.ReadFull(conn, got); err != nil || string(got) != "through socks" {
		t.Fatalf("echo = %q, %v", got, err)
	}
}

func TestSOCKS5ProxyStarRuleDeniesServerLocalServices(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	target, _ := startEchoServer(t, ctx)
	defer target.Close()
	proxyAddr := startProxyBridge(t, ctx, "*", []mux.Service{{Name: "any", Host: "*", Port: 1, PortEnd: 65535}})

	conn, reply := socks5Connect(t, proxyAddr, "127.0.0.1", target.Addr().(*net.TCPAddr).Port)
	defer conn.Close()
	if reply != socksReplyNotAllowed {
		t.Fatalf("SOCKS reply = %d, want not allowed", reply)
	}
}

func TestSOCKS5ProxyReportsRefusedConnection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	closed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := closed.Addr().(*net.TCPAddr).Port
	_ = closed.Close()
	proxyAddr := startProxyBridge(t, ctx, "*", []mux.Service{loopbackRule})

	conn, reply := socks5Connect(t, proxyAddr, "127.0.0.1", port)
	defer conn.Close()
	if reply != socksReplyConnectionRefused {
		t.Fatalf("SOCKS reply = %d, want connection refused", reply)
	}
}

func TestSOCKS5ProxyLimitedToNamedRule(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	target, _ := startEchoServer(t, ctx)
	defer target.Close()
	port := target.Addr().(*net.TCPAddr).Port
	other := mux.Service{Name: "other", Host: "127.0.0.1", Port: port + 1}
	proxyAddr := startProxyBridge(t, ctx, "*other", []mux.Service{loopbackRule, other})

	conn, reply := socks5Connect(t, proxyAddr, "127.0.0.1", port)
	defer conn.Close()
	if reply != socksReplyNotAllowed {
		t.Fatalf("SOCKS reply = %d, want not allowed outside rule %q", reply, other.Name)
	}
}

func TestHTTPConnectProxyTunnelsAndForwardsEarlyBytes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	target, targetAddr := startEchoServer(t, ctx)
	defer target.Close()
	proxyAddr := startProxyBridge(t, ctx, "*", []mux.Service{loopbackRule})

	conn, err := net.Dial("tcp", proxyAddr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	// Send tunnel payload immediately after the CONNECT headers.
	if _, err := fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\nearly", targetAddr, targetAddr); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(conn)
	response, err := http.ReadResponse(reader, &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("CONNECT status = %d", response.StatusCode)
	}
	got := make([]byte, len("early"))
	if _, err := io.ReadFull(reader, got); err != nil || string(got) != "early" {
		t.Fatalf("tunnel echo = %q, %v", got, err)
	}
}

func TestHTTPConnectProxyDeniedReturnsForbidden(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	proxyAddr := startProxyBridge(t, ctx, "*", []mux.Service{{Name: "web", Host: "*", Port: 443}})

	conn, err := net.Dial("tcp", proxyAddr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	_, _ = io.WriteString(conn, "CONNECT example.com:22 HTTP/1.1\r\nHost: example.com:22\r\n\r\n")
	response, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", response.StatusCode)
	}
}

func TestPlainHTTPProxyForwardsAbsoluteRequestsWithKeepAlive(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.Header.Get("Proxy-Connection") != "" {
			t.Errorf("hop-by-hop Proxy-Connection header reached upstream")
		}
		_, _ = fmt.Fprintf(w, "%s %s %s", r.Method, r.URL.Path, body)
	}))
	defer upstream.Close()
	proxyAddr := startProxyBridge(t, ctx, "*", []mux.Service{loopbackRule})

	proxyURL, _ := url.Parse("http://" + proxyAddr)
	client := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL)}, Timeout: 3 * time.Second}
	for index, path := range []string{"/one", "/two"} {
		response, err := client.Post(upstream.URL+path, "text/plain", strings.NewReader("body"+strconv.Itoa(index)))
		if err != nil {
			t.Fatal(err)
		}
		got, _ := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if want := "POST " + path + " body" + strconv.Itoa(index); string(got) != want {
			t.Fatalf("response = %q, want %q", got, want)
		}
	}
}

func TestPlainHTTPProxyRejectsOriginFormRequests(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	proxyAddr := startProxyBridge(t, ctx, "*", []mux.Service{loopbackRule})
	response, err := http.Get("http://" + proxyAddr + "/")
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", response.StatusCode)
	}
}
