package app

import (
	"reflect"
	"strings"
	"testing"

	"github.com/Sygmei/LightningBNB/internal/mux"
)

func TestParseServerServices(t *testing.T) {
	services, err := ParseServerServices([]string{"http:1180", "google:google.com:443", "https:[::1]:11443"})
	if err != nil {
		t.Fatal(err)
	}
	if len(services) != 3 || services[0].Name != "http" || services[0].Host != "" || services[0].Port != 1180 {
		t.Fatalf("services = %+v", services)
	}
	if services[1].Name != "google" || services[1].Host != "google.com" || services[1].Port != 443 {
		t.Fatalf("non-local service = %+v", services[1])
	}
	if services[2].Name != "https" || services[2].Host != "::1" || services[2].Port != 11443 {
		t.Fatalf("IPv6 service = %+v", services[2])
	}
}

func TestParseServerServicesRejectsNumericAliasAndDuplicate(t *testing.T) {
	for _, values := range [][]string{{"1180:1180"}, {"http:1180", "http:11443"}} {
		if _, err := ParseServerServices(values); err == nil {
			t.Fatalf("ParseServerServices(%q) succeeded", values)
		}
	}
}

func TestParseServerServicesRejectsMalformedTarget(t *testing.T) {
	for _, value := range []string{"google:google.com", "google:google.com:not-a-port", "google:::443"} {
		if _, err := ParseServerServices([]string{value}); err == nil {
			t.Fatalf("ParseServerServices(%q) succeeded", value)
		}
	}
}

func TestValidateClientServices(t *testing.T) {
	if err := ValidateClientServices([]ClientService{{LocalPort: 1180, Remote: "http"}, {LocalPort: 11443, Remote: "11443"}}); err != nil {
		t.Fatal(err)
	}
	if err := ValidateClientServices([]ClientService{{LocalPort: 1180, Remote: ""}}); err == nil || !strings.Contains(err.Error(), "target") {
		t.Fatalf("invalid client service error = %v", err)
	}
}

func TestClientServicesForAdvertised(t *testing.T) {
	services, err := ClientServicesForAdvertised([]mux.Service{{Name: "http", Port: 1180}, {Port: 11443}})
	if err != nil {
		t.Fatal(err)
	}
	want := []ClientService{{LocalPort: 1180, Remote: "http"}, {LocalPort: 11443, Remote: "11443"}}
	if !reflect.DeepEqual(services, want) {
		t.Fatalf("services = %+v, want %+v", services, want)
	}
}

func TestClientServicesForAdvertisedRejectsDuplicatePorts(t *testing.T) {
	_, err := ClientServicesForAdvertised([]mux.Service{{Name: "http", Port: 1180}, {Name: "admin", Port: 1180}})
	if err == nil || !strings.Contains(err.Error(), "duplicate port") {
		t.Fatalf("duplicate port error = %v", err)
	}
}

func TestParseServerServicesAcceptsWildcardRules(t *testing.T) {
	services, err := ParseServerServices([]string{
		"any:*:*",
		"web:*:443",
		"lan:*.home.lan:*",
		"office:10.0.0.0/8:8000-8100",
		"v6:[fd00::/8]:22",
		"local:localhost:*",
		"ports:*",
		"http:1180",
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []mux.Service{
		{Name: "any", Host: "*", Port: 1, PortEnd: 65535},
		{Name: "web", Host: "*", Port: 443},
		{Name: "lan", Host: "*.home.lan", Port: 1, PortEnd: 65535},
		{Name: "office", Host: "10.0.0.0/8", Port: 8000, PortEnd: 8100},
		{Name: "v6", Host: "fd00::/8", Port: 22},
		{Name: "local", Host: "localhost", Port: 1, PortEnd: 65535},
		{Name: "ports", Port: 1, PortEnd: 65535},
		{Name: "http", Port: 1180},
	}
	if len(services) != len(want) {
		t.Fatalf("services = %+v", services)
	}
	for index := range want {
		if services[index] != want[index] {
			t.Errorf("service %d = %+v, want %+v", index, services[index], want[index])
		}
		if gotWildcard, wantWildcard := services[index].IsWildcard(), want[index].Name != "http"; gotWildcard != wantWildcard {
			t.Errorf("%s IsWildcard = %t", want[index].Name, gotWildcard)
		}
	}
}

func TestParseServerServicesRejectsInvalidWildcards(t *testing.T) {
	for _, value := range []string{
		"bad:a*b.com:443",
		"bad:*.*.com:443",
		"bad:10.0.0.0/33:22",
		"bad:*:9000-8000",
		"bad:*:0-10",
		"bad:*:**",
		"*web:*:443",
		"we@b:*:443",
	} {
		if _, err := ParseServerServices([]string{value}); err == nil {
			t.Errorf("ParseServerServices(%q) succeeded", value)
		}
	}
}

func TestValidateClientServicesAcceptsProxyPorts(t *testing.T) {
	if err := ValidateClientServices([]ClientService{{LocalPort: 1080, Remote: "*"}, {LocalPort: 1081, Remote: "*web"}}); err != nil {
		t.Fatal(err)
	}
	for _, remote := range []string{"*web*", "web@x", "host:443"} {
		if err := ValidateClientServices([]ClientService{{LocalPort: 1080, Remote: remote}}); err == nil {
			t.Errorf("ValidateClientServices(%q) succeeded", remote)
		}
	}
}

func TestClientServicesForAdvertisedSkipsWildcardRules(t *testing.T) {
	services, err := ClientServicesForAdvertised([]mux.Service{
		{Name: "http", Port: 1180},
		{Name: "any", Host: "*", Port: 1, PortEnd: 65535},
		{Name: "web", Host: "*", Port: 1180},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(services) != 1 || services[0] != (ClientService{LocalPort: 1180, Remote: "http"}) {
		t.Fatalf("services = %+v", services)
	}
}

func TestProxyRuleWarning(t *testing.T) {
	fixed := []mux.Service{{Name: "http", Port: 1180}}
	withRule := append(fixed, mux.Service{Name: "web", Host: "*", Port: 443})
	if proxyRuleWarning("", fixed) == "" {
		t.Error("expected warning when the server has no wildcard rules")
	}
	if got := proxyRuleWarning("", withRule); got != "" {
		t.Errorf("unexpected warning %q", got)
	}
	if got := proxyRuleWarning("web", withRule); got != "" {
		t.Errorf("unexpected warning %q", got)
	}
	if proxyRuleWarning("missing", withRule) == "" {
		t.Error("expected warning for an unknown rule")
	}
}
