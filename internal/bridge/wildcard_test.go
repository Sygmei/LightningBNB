package bridge

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"

	"github.com/Sygmei/LightningBNB/internal/mux"
)

type fakeResolver map[string][]string

func (r fakeResolver) LookupIPAddr(_ context.Context, host string) ([]net.IPAddr, error) {
	addresses, ok := r[host]
	if !ok {
		return nil, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
	}
	var result []net.IPAddr
	for _, address := range addresses {
		result = append(result, net.IPAddr{IP: net.ParseIP(address)})
	}
	return result, nil
}

func testRouter(services ...mux.Service) *wildcardRouter {
	router := newWildcardRouter("localhost", services)
	router.resolver = fakeResolver{
		"example.com":     {"93.184.216.34"},
		"nas.home.lan":    {"192.168.1.20"},
		"evil.home.lan":   {"127.0.0.1"},
		"self.home.lan":   {"192.168.1.5"},
		"localhost":       {"127.0.0.1", "::1"},
		"mixed.home.lan":  {"127.0.0.1", "192.168.1.30"},
		"printer.office":  {"10.1.2.3"},
		"outside.example": {"8.8.8.8"},
	}
	router.isLocal = func(ip net.IP) bool {
		return ip.IsLoopback() || ip.IsUnspecified() || ip.Equal(net.ParseIP("192.168.1.5"))
	}
	return router
}

func TestParseDialSelector(t *testing.T) {
	for selector, want := range map[string]dialRequest{
		"example.com:443":      {Host: "example.com", Port: 443},
		"Example.COM.:80":      {Host: "example.com", Port: 80},
		"web@example.com:443":  {Rule: "web", Host: "example.com", Port: 443},
		"[2001:db8::1]:22":     {Host: "2001:db8::1", Port: 22},
		"lan@[2001:db8::1]:22": {Rule: "lan", Host: "2001:db8::1", Port: 22},
	} {
		got, err := parseDialSelector(selector)
		if err != nil || got != want {
			t.Errorf("parseDialSelector(%q) = %+v, %v; want %+v", selector, got, err, want)
		}
	}
	for _, selector := range []string{"example.com", "example.com:0", "example.com:70000", "*:443", "10.0.0.0/8:22", "@example.com:443", ":443"} {
		if _, err := parseDialSelector(selector); err == nil {
			t.Errorf("parseDialSelector(%q) succeeded", selector)
		}
	}
	if got := FormatDialSelector("web", "2001:db8::1", 443); got != "web@[2001:db8::1]:443" {
		t.Fatalf("FormatDialSelector = %q", got)
	}
}

func TestWildcardRouterAuthorization(t *testing.T) {
	any := mux.Service{Name: "any", Host: "*", Port: 1, PortEnd: 65535}
	web := mux.Service{Name: "web", Host: "*", Port: 443}
	lan := mux.Service{Name: "lan", Host: "*.home.lan", Port: 1, PortEnd: 65535}
	office := mux.Service{Name: "office", Host: "10.0.0.0/8", Port: 8000, PortEnd: 8100}
	local := mux.Service{Name: "local", Host: "localhost", Port: 1, PortEnd: 65535}
	fixed := mux.Service{Name: "http", Port: 1180}

	tests := []struct {
		name     string
		services []mux.Service
		request  dialRequest
		want     []string
		failure  string
	}{
		{"star allows remote name", []mux.Service{any}, dialRequest{Host: "example.com", Port: 443}, []string{"93.184.216.34"}, ""},
		{"star denies loopback literal", []mux.Service{any}, dialRequest{Host: "127.0.0.1", Port: 22}, nil, FailureDenied},
		{"star denies localhost name", []mux.Service{any}, dialRequest{Host: "localhost", Port: 22}, nil, FailureDenied},
		{"star denies server interface address", []mux.Service{any}, dialRequest{Host: "self.home.lan", Port: 22}, nil, FailureDenied},
		{"star filters local addresses from mixed answers", []mux.Service{any}, dialRequest{Host: "mixed.home.lan", Port: 80}, []string{"192.168.1.30"}, ""},
		{"port rule rejects other ports", []mux.Service{web}, dialRequest{Host: "example.com", Port: 80}, nil, FailureDenied},
		{"glob matches subdomain", []mux.Service{lan}, dialRequest{Host: "nas.home.lan", Port: 445}, []string{"192.168.1.20"}, ""},
		{"glob does not match other domains", []mux.Service{lan}, dialRequest{Host: "example.com", Port: 445}, nil, FailureDenied},
		{"glob does not match bare domain", []mux.Service{lan}, dialRequest{Host: "home.lan", Port: 445}, nil, FailureDenied},
		{"glob cannot rebind to loopback", []mux.Service{lan}, dialRequest{Host: "evil.home.lan", Port: 22}, nil, FailureDenied},
		{"cidr allows resolved address in range", []mux.Service{office}, dialRequest{Host: "printer.office", Port: 8080}, []string{"10.1.2.3"}, ""},
		{"cidr rejects address outside network", []mux.Service{office}, dialRequest{Host: "outside.example", Port: 8080}, nil, FailureDenied},
		{"cidr rejects port outside range", []mux.Service{office}, dialRequest{Host: "10.1.2.3", Port: 9000}, nil, FailureDenied},
		{"explicit localhost rule allows local", []mux.Service{any, local}, dialRequest{Host: "localhost", Port: 5432}, []string{"127.0.0.1", "::1"}, ""},
		{"fixed service counts as exact rule", []mux.Service{fixed}, dialRequest{Host: "localhost", Port: 1180}, []string{"127.0.0.1", "::1"}, ""},
		{"fixed service does not open other ports", []mux.Service{fixed}, dialRequest{Host: "localhost", Port: 22}, nil, FailureDenied},
		{"named rule restricts to that rule", []mux.Service{any, web}, dialRequest{Rule: "web", Host: "example.com", Port: 80}, nil, FailureDenied},
		{"named rule allows its destinations", []mux.Service{any, web}, dialRequest{Rule: "web", Host: "example.com", Port: 443}, []string{"93.184.216.34"}, ""},
		{"unknown rule is denied", []mux.Service{any}, dialRequest{Rule: "nope", Host: "example.com", Port: 443}, nil, FailureDenied},
		{"dns failure is categorized", []mux.Service{any}, dialRequest{Host: "missing.example", Port: 443}, nil, FailureDNS},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ips, err := testRouter(test.services...).allowedAddresses(context.Background(), test.request)
			if test.failure != "" {
				if err == nil || !strings.HasPrefix(err.Error(), test.failure+":") {
					t.Fatalf("err = %v, want %s failure (ips %v)", err, test.failure, ips)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, ip := range ips {
				got = append(got, ip.String())
			}
			if strings.Join(got, ",") != strings.Join(test.want, ",") {
				t.Fatalf("ips = %v, want %v", got, test.want)
			}
		})
	}
}

func TestDialFailureReadsOpenErrorCategory(t *testing.T) {
	if got := DialFailure(&mux.OpenError{Message: "refused: connect: connection refused"}); got != FailureRefused {
		t.Fatalf("DialFailure = %q", got)
	}
	if got := DialFailure(&mux.OpenError{Message: "service unavailable: x"}); got != "" {
		t.Fatalf("uncategorized DialFailure = %q", got)
	}
	if got := DialFailure(errors.New("denied: not an open error")); got != "" {
		t.Fatalf("plain error DialFailure = %q", got)
	}
}
