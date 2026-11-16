package mux

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"
)

func TestServiceListAndSelectorRoundTrip(t *testing.T) {
	clientWire, serverWire := net.Pipe()
	services := []Service{{Name: "http", Port: 1180}, {Name: "google", Host: "google.com", Port: 443}, {Name: "https", Port: 11443}}
	client := NewClient(clientWire, 4)
	server := NewServerWithServicesAndCompressionAndTraffic(serverWire, 4, false, nil, services)
	defer client.Close()
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	gotServices, err := client.Services(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(gotServices) != len(services) || gotServices[0] != services[0] || gotServices[1] != services[1] {
		t.Fatalf("services = %+v, want %+v", gotServices, services)
	}

	accepted := make(chan *Stream, 1)
	acceptErr := make(chan error, 1)
	go func() {
		serverStream, err := server.Accept(ctx)
		if err != nil {
			acceptErr <- err
			return
		}
		if err := serverStream.Approve(); err != nil {
			acceptErr <- err
			return
		}
		accepted <- serverStream
	}()
	stream, err := client.OpenService(ctx, "1180")
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	var serverStream *Stream
	select {
	case serverStream = <-accepted:
	case err := <-acceptErr:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if serverStream.Service() != "1180" {
		t.Fatalf("server stream service = %q", serverStream.Service())
	}
}

func TestServiceListRoundTripsWildcardRules(t *testing.T) {
	services := []Service{
		{Name: "http", Port: 1180},
		{Name: "any", Host: "*", Port: 1, PortEnd: 65535},
		{Name: "office", Host: "10.0.0.0/8", Port: 8000, PortEnd: 8100},
		{Name: "v6", Host: "fd00::/8", Port: 22},
	}
	decoded, err := decodeServices(encodeServices(services))
	if err != nil {
		t.Fatal(err)
	}
	for index := range services {
		if decoded[index] != services[index] {
			t.Fatalf("service %d = %+v, want %+v", index, decoded[index], services[index])
		}
	}
	for service, want := range map[Service]string{
		services[0]: "1180",
		services[1]: "*:*",
		services[2]: "10.0.0.0/8:8000-8100",
		services[3]: "[fd00::/8]:22",
		{Name: "google", Host: "google.com", Port: 443}: "google.com:443",
	} {
		if got := service.Target(); got != want {
			t.Errorf("%s Target = %q, want %q", service.Name, got, want)
		}
	}
}

func TestOpenErrorIsReturnedToClient(t *testing.T) {
	clientWire, serverWire := net.Pipe()
	client := NewClient(clientWire, 4)
	server := NewServer(serverWire, 4)
	defer client.Close()
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	go func() {
		stream, err := server.Accept(ctx)
		if err == nil {
			_ = stream.Reject(errors.New("denied: no rule"))
		}
	}()
	selector := "rule@" + strings.Repeat("a", 250) + ".example:443"
	_, err := client.OpenService(ctx, selector)
	var openErr *OpenError
	if !errors.As(err, &openErr) || openErr.Message != "denied: no rule" || !errors.Is(err, ErrStreamRejected) {
		t.Fatalf("err = %v", err)
	}
}
