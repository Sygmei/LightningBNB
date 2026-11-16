package bridge

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"syscall"

	"github.com/Sygmei/LightningBNB/internal/mux"
)

// Dial failure categories prefix the OPEN_ERROR text of proxied streams as
// "CATEGORY: detail" so the client can translate them into SOCKS and HTTP
// proxy replies.
const (
	FailureDenied      = "denied"
	FailureDNS         = "dns"
	FailureRefused     = "refused"
	FailureTimeout     = "timeout"
	FailureUnreachable = "unreachable"
)

// ProxySelectorPrefix marks a client listener as a proxy port. "*" reaches
// any destination the server's rules allow; "*NAME" is limited to rule NAME.
const ProxySelectorPrefix = "*"

// IsProxySelector reports whether a client listener selector is a proxy port.
func IsProxySelector(selector string) bool {
	return strings.HasPrefix(selector, ProxySelectorPrefix)
}

// FormatDialSelector builds the OPEN selector for a proxied destination:
// HOST:PORT, or NAME@HOST:PORT when the proxy port is limited to one rule.
func FormatDialSelector(rule, host string, port int) string {
	target := net.JoinHostPort(host, strconv.Itoa(port))
	if rule == "" {
		return target
	}
	return rule + "@" + target
}

type dialRequest struct {
	Rule string
	Host string
	Port int
}

// isDialSelector distinguishes proxied destinations from service selectors.
// Service names and numeric ports can never contain ':'.
func isDialSelector(selector string) bool {
	return strings.Contains(selector, ":")
}

func parseDialSelector(selector string) (dialRequest, error) {
	var request dialRequest
	target := selector
	if index := strings.LastIndex(selector, "@"); index >= 0 {
		request.Rule = selector[:index]
		target = selector[index+1:]
		if request.Rule == "" {
			return dialRequest{}, errors.New("empty rule name")
		}
	}
	host, portText, err := net.SplitHostPort(target)
	if err != nil {
		return dialRequest{}, fmt.Errorf("invalid destination %q", target)
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return dialRequest{}, fmt.Errorf("invalid destination port %q", portText)
	}
	host = normalizeHost(host)
	if host == "" || len(host) > 253 || strings.ContainsAny(host, "*/ \t\r\n") {
		return dialRequest{}, fmt.Errorf("invalid destination host %q", host)
	}
	request.Host = host
	request.Port = port
	return request, nil
}

func normalizeHost(host string) string {
	return strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
}

// ruleMatch says how a service rule admits a destination host.
type ruleMatch uint8

const (
	matchNone ruleMatch = iota
	// matchExact names the host or IP literally, so it may reach the
	// server's own addresses (for example "localhost").
	matchExact
	// matchPattern is a "*" or "*.suffix" glob; local addresses are excluded.
	matchPattern
	// matchCIDR admits resolved addresses inside the network, excluding
	// local addresses.
	matchCIDR
)

type wildcardRule struct {
	service mux.Service
	host    string
	network *net.IPNet
}

func newWildcardRule(service mux.Service, defaultHost string) wildcardRule {
	host := service.Host
	if host == "" {
		host = defaultHost
	}
	rule := wildcardRule{service: service, host: normalizeHost(host)}
	if _, network, err := net.ParseCIDR(rule.host); err == nil {
		rule.network = network
	}
	return rule
}

func (r wildcardRule) admitsPort(port int) bool {
	return port >= r.service.Port && port <= r.service.LastPort()
}

func (r wildcardRule) matchHost(host string) ruleMatch {
	switch {
	case r.network != nil:
		return matchCIDR
	case r.host == "*":
		return matchPattern
	case strings.HasPrefix(r.host, "*."):
		if net.ParseIP(host) == nil && strings.HasSuffix(host, r.host[1:]) {
			return matchPattern
		}
		return matchNone
	}
	if host == r.host {
		return matchExact
	}
	if ruleIP, hostIP := net.ParseIP(r.host), net.ParseIP(host); ruleIP != nil && hostIP != nil && ruleIP.Equal(hostIP) {
		return matchExact
	}
	return matchNone
}

func (r wildcardRule) admitsIP(match ruleMatch, ip net.IP, local func(net.IP) bool) bool {
	switch match {
	case matchExact:
		return true
	case matchPattern:
		return !local(ip)
	case matchCIDR:
		return r.network.Contains(ip) && !local(ip)
	}
	return false
}

type candidate struct {
	rule  wildcardRule
	match ruleMatch
}

// wildcardRouter authorizes and dials proxied destinations. Fixed services
// count as exact rules, so a proxy port may reach any advertised target.
type wildcardRouter struct {
	rules    []wildcardRule
	resolver interface {
		LookupIPAddr(context.Context, string) ([]net.IPAddr, error)
	}
	isLocal func(net.IP) bool
}

func newWildcardRouter(defaultHost string, services []mux.Service) *wildcardRouter {
	router := &wildcardRouter{resolver: net.DefaultResolver, isLocal: isServerLocalIP}
	for _, service := range services {
		router.rules = append(router.rules, newWildcardRule(service, defaultHost))
	}
	return router
}

// allowedAddresses resolves the destination and returns the IPs some rule
// admits. Dialing exactly these IPs prevents a DNS answer from bypassing the
// local-address filter between the check and the connection.
func (r *wildcardRouter) allowedAddresses(ctx context.Context, request dialRequest) ([]net.IP, error) {
	var candidates []candidate
	ruleFound := request.Rule == ""
	for _, rule := range r.rules {
		if request.Rule != "" {
			if rule.service.Name != request.Rule {
				continue
			}
			ruleFound = true
		}
		if !rule.admitsPort(request.Port) {
			continue
		}
		if match := rule.matchHost(request.Host); match != matchNone {
			candidates = append(candidates, candidate{rule: rule, match: match})
		}
	}
	destination := net.JoinHostPort(request.Host, strconv.Itoa(request.Port))
	if !ruleFound {
		return nil, fmt.Errorf("%s: server has no rule %q", FailureDenied, request.Rule)
	}
	if len(candidates) == 0 {
		return nil, fmt.Errorf("%s: no server rule allows %s", FailureDenied, destination)
	}

	var ips []net.IP
	if ip := net.ParseIP(request.Host); ip != nil {
		ips = []net.IP{ip}
	} else {
		addresses, err := r.resolver.LookupIPAddr(ctx, request.Host)
		if err != nil {
			return nil, fmt.Errorf("%s: %v", FailureDNS, err)
		}
		for _, address := range addresses {
			ips = append(ips, address.IP)
		}
		if len(ips) == 0 {
			return nil, fmt.Errorf("%s: no addresses for %s", FailureDNS, request.Host)
		}
	}

	var allowed []net.IP
	for _, ip := range ips {
		for _, candidate := range candidates {
			if candidate.rule.admitsIP(candidate.match, ip, r.isLocal) {
				allowed = append(allowed, ip)
				break
			}
		}
	}
	if len(allowed) == 0 {
		return nil, fmt.Errorf("%s: %s resolves only to addresses no rule allows (local services need an explicit host rule)", FailureDenied, destination)
	}
	return allowed, nil
}

func (r *wildcardRouter) dial(ctx context.Context, dialer *net.Dialer, request dialRequest) (net.Conn, error) {
	ips, err := r.allowedAddresses(ctx, request)
	if err != nil {
		return nil, err
	}
	var lastErr error
	for _, ip := range ips {
		conn, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(ip.String(), strconv.Itoa(request.Port)))
		if err == nil {
			return conn, nil
		}
		lastErr = err
		if ctx.Err() != nil {
			break
		}
	}
	return nil, fmt.Errorf("%s: %v", classifyDialError(lastErr), lastErr)
}

func classifyDialError(err error) string {
	var dnsErr *net.DNSError
	var netErr net.Error
	switch {
	case errors.As(err, &dnsErr):
		return FailureDNS
	case errors.Is(err, syscall.ECONNREFUSED) || strings.Contains(err.Error(), "refused"):
		return FailureRefused
	case errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()):
		return FailureTimeout
	default:
		return FailureUnreachable
	}
}

// isServerLocalIP reports loopback, unspecified, and this machine's own
// interface addresses: destinations that would reach the server's local
// services rather than another host.
func isServerLocalIP(ip net.IP) bool {
	if ip.IsLoopback() || ip.IsUnspecified() {
		return true
	}
	addresses, err := net.InterfaceAddrs()
	if err != nil {
		return false
	}
	for _, address := range addresses {
		if network, ok := address.(*net.IPNet); ok && network.IP.Equal(ip) {
			return true
		}
	}
	return false
}

// DialFailure returns the category of a proxied stream's OPEN_ERROR, or ""
// when the server did not categorize the failure.
func DialFailure(err error) string {
	var openErr *mux.OpenError
	if !errors.As(err, &openErr) {
		return ""
	}
	category, _, ok := strings.Cut(openErr.Message, ":")
	if !ok {
		return ""
	}
	switch category {
	case FailureDenied, FailureDNS, FailureRefused, FailureTimeout, FailureUnreachable:
		return category
	}
	return ""
}
