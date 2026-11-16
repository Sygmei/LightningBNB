package app

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"

	"github.com/Sygmei/LightningBNB/internal/mux"
)

// ClientService maps one local TCP port to a server service selector.
type ClientService struct {
	LocalPort int
	Remote    string
}

// ParseServerServices parses NAME:PORT and NAME:HOST:PORT values. HOST may be
// a wildcard rule ("*", "*.suffix", or a CIDR such as 10.0.0.0/8 or
// [fd00::/8]) and PORT may be "*" or an inclusive range such as 8000-8100.
// Wildcard rules are reached through client proxy ports.
func ParseServerServices(values []string) ([]mux.Service, error) {
	services := make([]mux.Service, 0, len(values))
	seen := make(map[string]bool)
	for _, value := range values {
		name, target, ok := strings.Cut(value, ":")
		name = strings.TrimSpace(name)
		target = strings.TrimSpace(target)
		invalid := func(reason string) error {
			return fmt.Errorf("invalid --service %q; %s", value, reason)
		}
		if !ok || name == "" || target == "" {
			return nil, invalid("expected NAME:PORT or NAME:HOST:PORT")
		}
		if len(name) > 64 {
			return nil, invalid("service name is too long")
		}
		if _, err := strconv.Atoi(name); err == nil {
			return nil, invalid("service names must not be numeric")
		}
		if strings.HasPrefix(name, "*") || strings.Contains(name, "@") {
			return nil, invalid("service names must not start with '*' or contain '@'")
		}

		host := ""
		portText := target
		if strings.Contains(target, ":") {
			var err error
			host, portText, err = net.SplitHostPort(target)
			if err != nil || strings.TrimSpace(host) == "" {
				return nil, invalid("expected NAME:PORT or NAME:HOST:PORT")
			}
			host = strings.TrimSpace(host)
		}
		if err := validateServiceHost(host); err != nil {
			return nil, invalid(err.Error())
		}
		port, portEnd, err := parseServicePorts(strings.TrimSpace(portText))
		if err != nil {
			return nil, invalid(err.Error())
		}
		if seen[name] {
			return nil, fmt.Errorf("duplicate server service %q", name)
		}
		seen[name] = true
		service := mux.Service{Name: name, Host: host, Port: port}
		if portEnd != port {
			service.PortEnd = portEnd
		}
		services = append(services, service)
	}
	return services, nil
}

func validateServiceHost(host string) error {
	if len(host) > 255 {
		return errors.New("host is too long")
	}
	if strings.Contains(host, "/") {
		if _, _, err := net.ParseCIDR(host); err != nil {
			return errors.New("host network must be a CIDR such as 10.0.0.0/8 or [fd00::/8]")
		}
		return nil
	}
	if host == "*" {
		return nil
	}
	if strings.Contains(host, "*") {
		if !strings.HasPrefix(host, "*.") || len(host) < 3 || strings.Contains(host[1:], "*") {
			return errors.New("host wildcards must be '*' or '*.domain'")
		}
	}
	return nil
}

func parseServicePorts(text string) (int, int, error) {
	if text == "*" {
		return 1, 65535, nil
	}
	first, last, isRange := strings.Cut(text, "-")
	port, err := strconv.Atoi(first)
	if err != nil || port < 1 || port > 65535 {
		return 0, 0, errors.New("port must be between 1 and 65535, a range like 8000-8100, or '*'")
	}
	if !isRange {
		return port, port, nil
	}
	portEnd, err := strconv.Atoi(last)
	if err != nil || portEnd < port || portEnd > 65535 {
		return 0, 0, errors.New("port range must be FIRST-LAST with FIRST <= LAST <= 65535")
	}
	return port, portEnd, nil
}

func ValidateClientServices(values []ClientService) error {
	seenPorts := make(map[int]bool)
	for _, service := range values {
		if service.LocalPort < 1 || service.LocalPort > 65535 {
			return fmt.Errorf("client service local port must be between 1 and 65535: %d", service.LocalPort)
		}
		if strings.TrimSpace(service.Remote) == "" || strings.ContainsAny(service.Remote, ":@") {
			return fmt.Errorf("client service target %q must be an alias, a server port, '*', or '*RULE'", service.Remote)
		}
		if rule, isProxy := strings.CutPrefix(service.Remote, "*"); isProxy && strings.Contains(rule, "*") {
			return fmt.Errorf("client proxy target %q must be '*' or '*RULE'", service.Remote)
		}
		if len(service.Remote) > 64 {
			return fmt.Errorf("client service target %q is too long", service.Remote)
		}
		if port, err := strconv.Atoi(service.Remote); err == nil && (port < 1 || port > 65535) {
			return fmt.Errorf("client service target port must be between 1 and 65535: %d", port)
		}
		if seenPorts[service.LocalPort] {
			return fmt.Errorf("duplicate client service local port %d", service.LocalPort)
		}
		seenPorts[service.LocalPort] = true
	}
	return nil
}

// ClientServicesForAdvertised returns a local mapping for every service the
// server advertised. The local port deliberately matches the server port so
// the all-services mode is predictable without requiring another mapping.
func ClientServicesForAdvertised(values []mux.Service) ([]ClientService, error) {
	services := make([]ClientService, 0, len(values))
	seenPorts := make(map[int]bool)
	for _, service := range values {
		if service.IsWildcard() {
			// Wildcard rules have no single target; reach them with a proxy
			// port such as --service 1080:*.
			continue
		}
		if service.Port < 1 || service.Port > 65535 {
			return nil, fmt.Errorf("advertised service %q has invalid port %d", service.Name, service.Port)
		}
		if seenPorts[service.Port] {
			return nil, fmt.Errorf("advertised services contain duplicate port %d; cannot expose both on the same local port", service.Port)
		}
		seenPorts[service.Port] = true

		selector := service.Name
		if selector == "" {
			selector = strconv.Itoa(service.Port)
		}
		services = append(services, ClientService{LocalPort: service.Port, Remote: selector})
	}
	return services, nil
}
