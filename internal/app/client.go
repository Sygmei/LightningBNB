package app

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/Sygmei/LightningBNB/internal/ble"
	"github.com/Sygmei/LightningBNB/internal/bridge"
	"github.com/Sygmei/LightningBNB/internal/link"
	"github.com/Sygmei/LightningBNB/internal/mux"
	"github.com/Sygmei/LightningBNB/internal/protocol"
	"github.com/Sygmei/LightningBNB/internal/traffic"
)

type ClientConfig struct {
	ListenHost         string
	ListenPort         int
	Services           []ClientService
	AllServices        bool
	DeviceID           string
	ScanTimeout        time.Duration
	ResumeTimeout      time.Duration
	MaxConnections     int
	StatsInterval      time.Duration
	StatsTUI           bool
	Compression        bool
	TransportDebug     bool
	PreventSleep       bool
	Benchmark          *BenchmarkClientConfig
	SuppressListenAddr bool
	Interactive        bool
	Input              io.Reader
	Output             io.Writer
	ErrorOutput        io.Writer
}

func RunClient(ctx context.Context, cfg ClientConfig) error {
	if cfg.Input == nil {
		cfg.Input = strings.NewReader("")
	}
	if cfg.Output == nil {
		cfg.Output = io.Discard
	}
	if cfg.ErrorOutput == nil {
		cfg.ErrorOutput = io.Discard
	}
	console := newRuntimeConsole(cfg.ErrorOutput, cfg.StatsTUI)
	defer console.Close()
	logger := console.Logger()
	if err := ValidateClientServices(cfg.Services); err != nil {
		return err
	}
	if cfg.AllServices && len(cfg.Services) > 0 {
		return errors.New("--all-services cannot be combined with --service")
	}
	if cfg.AllServices && cfg.ListenPort != 0 {
		return errors.New("--listen-port cannot be combined with --all-services")
	}
	listeners := make(map[string][]net.Listener)
	var allListeners []net.Listener
	openListeners := func(services []ClientService) error {
		for _, service := range services {
			listener, listenErr := net.Listen("tcp", net.JoinHostPort(cfg.ListenHost, strconv.Itoa(service.LocalPort)))
			if listenErr != nil {
				return fmt.Errorf("listen for service %q: %w", service.Remote, listenErr)
			}
			listeners[service.Remote] = append(listeners[service.Remote], listener)
			allListeners = append(allListeners, listener)
			if !cfg.SuppressListenAddr {
				if rule, isProxy := strings.CutPrefix(service.Remote, bridge.ProxySelectorPrefix); isProxy {
					if rule == "" {
						_, _ = fmt.Fprintf(cfg.Output, "PROXY_ADDR=%s\n", listener.Addr())
					} else {
						_, _ = fmt.Fprintf(cfg.Output, "PROXY_ADDR[%s]=%s\n", rule, listener.Addr())
					}
				} else if service.Remote == "" {
					_, _ = fmt.Fprintf(cfg.Output, "LISTEN_ADDR=%s\n", listener.Addr())
				} else {
					_, _ = fmt.Fprintf(cfg.Output, "LISTEN_ADDR[%s]=%s\n", service.Remote, listener.Addr())
				}
			}
		}
		return nil
	}
	if !cfg.AllServices {
		services := cfg.Services
		if len(services) == 0 {
			services = []ClientService{{LocalPort: cfg.ListenPort, Remote: ""}}
		}
		if err := openListeners(services); err != nil {
			for _, opened := range allListeners {
				_ = opened.Close()
			}
			return err
		}
	}
	defer func() {
		for _, listener := range allListeners {
			_ = listener.Close()
		}
	}()
	if cfg.PreventSleep {
		release, err := holdSleepInhibitor(ctx, "LightningBNB Bluetooth bridge client is running", logger)
		if err != nil {
			return err
		}
		defer release()
	}

	adapter := ble.NewAdapter()
	deviceID := cfg.DeviceID
	var selectedDevice *ble.Device
	var lastDevice *ble.Device
	if deviceID == "" {
		if !cfg.Interactive {
			return errors.New("--device is required when stdin is not an interactive terminal")
		}
		selected, err := chooseDevice(ctx, adapter, cfg.ScanTimeout, cfg.Input, cfg.ErrorOutput)
		if err != nil {
			return err
		}
		selectedDevice = &selected
		deviceID = selected.ServerID
		if deviceID == "" {
			deviceID = selected.ID
		}
	}

	counter := &traffic.Counter{}
	stopStats := startTrafficReporter(ctx, cfg.StatsInterval, counter, console.ReportTraffic)
	defer stopStats()
	clientBridge := bridge.NewClientWithTraffic(cfg.ResumeTimeout, cfg.MaxConnections, logger.Printf, counter)
	bridgeErr := make(chan error, 1)
	bridgeStarted := false
	startBridge := func() {
		if bridgeStarted {
			return
		}
		bridgeStarted = true
		go func() { bridgeErr <- clientBridge.ServeServices(ctx, listeners) }()
	}
	if !cfg.AllServices {
		startBridge()
	}
	allServicesStarted := false
	var benchmarkDone <-chan error
	var cancelBenchmark context.CancelFunc
	defer func() {
		if cancelBenchmark != nil {
			cancelBenchmark()
		}
	}()

	for ctx.Err() == nil {
		linkSession, err := link.NewSession(link.Config{
			ResumeTimeout:  cfg.ResumeTimeout,
			ReplayWindow:   link.DefaultReplayWindow,
			MaxConnections: cfg.MaxConnections,
			Compression:    cfg.Compression,
		})
		if err != nil {
			return err
		}
		muxSession := mux.NewClientWithCompressionAndTraffic(linkSession, cfg.MaxConnections, cfg.Compression, counter)
		if cfg.StatsTUI {
			console.SetLinkSession(linkSession)
			startLinkHealthReporter(ctx, linkSession, func(snapshot link.TransportSnapshot) {
				bridgeSnapshot := clientBridge.Snapshot()
				console.ReportLinkAndBufferFor(linkSession, snapshot, bridgeSnapshot.WaitingConnections, bridgeSnapshot.OpeningConnections, bridgeSnapshot.ActiveConnections, snapshot.OutstandingBytes+snapshot.BufferedRXBytes)
			})
		}
		startLinkFailureReporter(ctx, linkSession, logger.Printf)
		if cfg.TransportDebug {
			startTransportDebugReporter(ctx, linkSession, logger.Printf)
		}
		clientBridge.SetEndpoint(&bridge.Endpoint{Link: linkSession, Mux: muxSession, Reset: func() { _ = linkSession.Close() }})
		logger.Printf("starting BLE session=%s for server %s", sessionLabel(linkSession), deviceID)
		connectedOnce := false

		for ctx.Err() == nil {
			select {
			case err := <-benchmarkDone:
				_ = muxSession.Close()
				_ = linkSession.Close()
				if err != nil {
					return fmt.Errorf("benchmark failed: %w", err)
				}
				return nil
			case <-linkSession.Done():
				_ = muxSession.Close()
				logger.Printf("BLE session ended: %v", linkSession.Err())
				if cfg.Benchmark != nil {
					return fmt.Errorf("benchmark BLE session ended: %w", linkSession.Err())
				}
				goto nextSession
			default:
			}
			if linkSession.IsBound() {
				select {
				case <-ctx.Done():
				case <-linkSession.Done():
				case <-time.After(200 * time.Millisecond):
				}
				continue
			}

			var device ble.Device
			if selectedDevice != nil {
				device = *selectedDevice
				selectedDevice = nil
			} else if lastDevice != nil {
				// Try the known device once before spending the resume budget on
				// a full discovery scan. Fall back to discovery if it fails.
				device = *lastDevice
				lastDevice = nil
				logger.Printf("reconnecting to last known platform device %s", device.ID)
			} else {
				device, err = adapter.Find(ctx, deviceID, cfg.ScanTimeout)
				if err != nil {
					logger.Printf("discover server: %v", err)
					if !waitContext(ctx, time.Second) {
						break
					}
					continue
				}
			}
			if device.ServerID != "" && deviceID != device.ServerID {
				logger.Printf("resolved platform device %s to stable server ID %s", device.ID, device.ServerID)
				deviceID = device.ServerID
			}
			connectCtx, cancel := context.WithTimeout(ctx, ble.ConnectAttemptTimeout)
			packetConn, err := adapter.Connect(connectCtx, device)
			cancel()
			if err == nil {
				if connectedID := ble.ConnectedServerID(packetConn); connectedID != "" && deviceID != connectedID {
					logger.Printf("resolved platform device %s to stable server ID %s", device.ID, connectedID)
					deviceID = connectedID
				}
				handshakeCtx, cancelHandshake := context.WithTimeout(ctx, 15*time.Second)
				err = linkSession.BindClient(handshakeCtx, packetConn)
				cancelHandshake()
			}
			if err == nil {
				lastDevice = &device
			}
			if err != nil {
				if packetConn != nil {
					_ = packetConn.Close()
				}
				if remaining, busy := link.BusyRemaining(err); busy {
					// The handshake reached the right device; rescanning would
					// waste time and can cause another temporary BLE connection.
					lastDevice = &device
					delay := busyRetryDelay(remaining)
					logger.Printf("server retaining another session; resume-remaining=%s retry-in=%s session=%s", remaining.Round(time.Millisecond), delay, sessionLabel(linkSession))
					if !waitContext(ctx, delay) {
						break
					}
					continue
				}
				logger.Printf("connect to server session=%s: %v", sessionLabel(linkSession), err)
				if reason := link.RejectionReason(err); strings.HasPrefix(reason, "protocol v") {
					_ = muxSession.Close()
					_ = linkSession.Close()
					return fmt.Errorf("server requires a different LightningBNB version (%s); this client speaks protocol v%d", reason, protocol.Version)
				}
				if link.RejectionReason(err) == "resume failed" {
					logger.Printf("server no longer has the resumable session; starting a fresh session")
					_ = muxSession.Close()
					_ = linkSession.Close()
					goto nextSession
				}
				if !waitContext(ctx, time.Second) {
					break
				}
				continue
			}
			mode := "fresh"
			if connectedOnce {
				mode = "resumed"
			}
			if !connectedOnce && hasProxyServices(cfg.Services) {
				go warnUnmatchedProxyRules(ctx, muxSession, cfg.Services, logger.Printf)
			}
			connectedOnce = true
			logger.Printf(
				"connected to %s; mode=%s session=%s packet-mtu=%d compression=%t",
				deviceID,
				mode, sessionLabel(linkSession),
				linkSession.PacketMTU(),
				linkSession.Config().Compression,
			)
			if cfg.AllServices && !allServicesStarted {
				servicesCtx, cancelServices := context.WithTimeout(ctx, 10*time.Second)
				advertised, servicesErr := muxSession.Services(servicesCtx)
				cancelServices()
				if servicesErr != nil {
					_ = muxSession.Close()
					_ = linkSession.Close()
					return fmt.Errorf("discover advertised services: %w", servicesErr)
				}
				clientServices, mappingErr := ClientServicesForAdvertised(advertised)
				if mappingErr != nil {
					_ = muxSession.Close()
					_ = linkSession.Close()
					return mappingErr
				}
				if len(clientServices) == 0 {
					_ = muxSession.Close()
					_ = linkSession.Close()
					return errors.New("server advertised no fixed services; reach its proxy rules with --service LOCAL_PORT:*")
				}
				if err := openListeners(clientServices); err != nil {
					for _, opened := range allListeners {
						_ = opened.Close()
					}
					_ = muxSession.Close()
					_ = linkSession.Close()
					return err
				}
				startBridge()
				allServicesStarted = true
			}
			if cfg.Benchmark != nil && benchmarkDone == nil {
				benchmarkCfg := *cfg.Benchmark
				benchmarkCfg.ErrorOutput = cfg.ErrorOutput
				benchmarkCfg.StatsTUI = cfg.StatsTUI
				benchmarkCfg.console = console
				benchmarkCfg.counter = counter
				benchmarkCtx, cancel := context.WithCancel(ctx)
				cancelBenchmark = cancel
				done := make(chan error, 1)
				benchmarkDone = done
				go func() { done <- RunMuxBenchmarkClient(benchmarkCtx, benchmarkCfg, muxSession) }()
			}
		}
		_ = muxSession.Close()
		_ = linkSession.Close()
		break

	nextSession:
		continue
	}

	select {
	case err := <-bridgeErr:
		return err
	default:
		return nil
	}
}

func chooseDevice(ctx context.Context, adapter *ble.Adapter, timeout time.Duration, input io.Reader, output io.Writer) (ble.Device, error) {
	if inputFile, outputFile, ok := terminalPickerFiles(input, output); ok {
		return chooseDeviceTUI(ctx, adapter, timeout, inputFile, outputFile)
	}
	return chooseDeviceLine(ctx, adapter, timeout, input, output)
}

func chooseDeviceLine(ctx context.Context, adapter *ble.Adapter, timeout time.Duration, input io.Reader, output io.Writer) (ble.Device, error) {
	// Render advertisements as they arrive. The platform address (Device.ID)
	// can change between BLE sessions, so the selected device is connected once
	// below and its persisted ServerID is learned from that transport session.
	_, _ = fmt.Fprintln(output, "Nearby LightningBNB servers:")
	var discoveredIDs []string
	devices, err := adapter.DiscoverWithCallback(ctx, timeout, func(device ble.Device) {
		discoveredIDs = append(discoveredIDs, device.ID)
		name := deviceDisplayName(device)
		selectedID := device.ServerID
		if selectedID == "" {
			selectedID = device.ID
		}
		_, _ = fmt.Fprintf(output, "  %d) %s  RSSI=%d  ID=%s  PLATFORM_ID=%s\n", len(discoveredIDs), name, device.RSSI, selectedID, device.ID)
	})
	if err != nil {
		return ble.Device{}, err
	}
	if len(discoveredIDs) == 0 {
		return ble.Device{}, errors.New("no LightningBNB servers found")
	}
	devicesByID := make(map[string]ble.Device, len(devices))
	for _, device := range devices {
		devicesByID[device.ID] = device
	}
	orderedDevices := make([]ble.Device, 0, len(discoveredIDs))
	for _, id := range discoveredIDs {
		orderedDevices = append(orderedDevices, devicesByID[id])
	}
	_, _ = fmt.Fprint(output, "Select server: ")
	scanner := bufio.NewScanner(input)
	if !scanner.Scan() {
		if err := scanner.Err(); err != nil {
			return ble.Device{}, err
		}
		return ble.Device{}, errors.New("no server selection provided")
	}
	selection, err := strconv.Atoi(strings.TrimSpace(scanner.Text()))
	if err != nil || selection < 1 || selection > len(orderedDevices) {
		return ble.Device{}, errors.New("invalid server selection")
	}
	return orderedDevices[selection-1], nil
}

func deviceDisplayName(device ble.Device) string {
	if name := strings.TrimSpace(device.Name); name != "" {
		return name
	}
	if device.ServerID != "" {
		return device.ServerID
	}
	return "(unnamed)"
}

func waitContext(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func hasProxyServices(services []ClientService) bool {
	for _, service := range services {
		if bridge.IsProxySelector(service.Remote) {
			return true
		}
	}
	return false
}

// warnUnmatchedProxyRules reports proxy ports that the server's advertised
// rules cannot serve. The server still enforces its rules on every request.
func warnUnmatchedProxyRules(ctx context.Context, session *mux.Session, services []ClientService, logf func(string, ...any)) {
	servicesCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	advertised, err := session.Services(servicesCtx)
	cancel()
	if err != nil {
		return
	}
	for _, service := range services {
		rule, isProxy := strings.CutPrefix(service.Remote, bridge.ProxySelectorPrefix)
		if !isProxy {
			continue
		}
		if warning := proxyRuleWarning(rule, advertised); warning != "" {
			logf("proxy port %d: %s", service.LocalPort, warning)
		}
	}
}

func proxyRuleWarning(rule string, advertised []mux.Service) string {
	if rule != "" {
		for _, service := range advertised {
			if service.Name == rule {
				return ""
			}
		}
		return fmt.Sprintf("server advertises no rule named %q; every request will be denied", rule)
	}
	for _, service := range advertised {
		if service.IsWildcard() {
			return ""
		}
	}
	return "server advertises no wildcard rules; only its fixed services are reachable"
}
