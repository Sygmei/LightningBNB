package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func TestClientRequiresDeviceWithoutTerminal(t *testing.T) {
	var output bytes.Buffer
	err := run(context.Background(), []string{"client"}, strings.NewReader(""), &output, &output, false)
	if err == nil || !strings.Contains(err.Error(), "--device is required") {
		t.Fatalf("run error = %v", err)
	}
}

func TestServerRequiresTargetPort(t *testing.T) {
	var output bytes.Buffer
	err := run(context.Background(), []string{"server"}, strings.NewReader(""), &output, &output, false)
	if err == nil || !strings.Contains(err.Error(), "--target-port") {
		t.Fatalf("run error = %v", err)
	}
}

func TestServiceFlagsAreAvailable(t *testing.T) {
	var output bytes.Buffer
	for _, command := range []string{"client", "server"} {
		t.Run(command, func(t *testing.T) {
			if err := run(context.Background(), []string{command, "--help"}, strings.NewReader(""), &output, &output, false); err != nil {
				t.Fatal(err)
			}
		})
	}
	if !strings.Contains(output.String(), "-service") {
		t.Fatalf("service flag is not documented: %q", output.String())
	}
}

func TestBluetoothScanTimeoutDefaultsToThirtySeconds(t *testing.T) {
	for _, command := range []string{"scan", "client", "services", "benchmark"} {
		t.Run(command, func(t *testing.T) {
			var output bytes.Buffer
			if err := run(context.Background(), []string{command, "--help"}, strings.NewReader(""), &output, &output, false); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(output.String(), "default 30s") {
				t.Fatalf("%s help does not show the 30s scan default: %q", command, output.String())
			}
		})
	}
}

func TestServerServiceValidationHappensBeforeStartingBluetooth(t *testing.T) {
	var output bytes.Buffer
	err := run(context.Background(), []string{"server", "--service", "1180:1180"}, strings.NewReader(""), &output, &output, false)
	if err == nil || !strings.Contains(err.Error(), "must not be numeric") {
		t.Fatalf("server service error = %v", err)
	}
}

func TestClientServiceValidationHappensBeforeStartingBluetooth(t *testing.T) {
	var output bytes.Buffer
	err := run(context.Background(), []string{"client", "--device", "test", "--service", "0:http"}, strings.NewReader(""), &output, &output, false)
	if err == nil || !strings.Contains(err.Error(), "local port") {
		t.Fatalf("client service error = %v", err)
	}
}

func TestClientAllServicesFlagValidationHappensBeforeStartingBluetooth(t *testing.T) {
	var output bytes.Buffer
	err := run(context.Background(), []string{"client", "--device", "test", "--all-services", "--service", "1180:http"}, strings.NewReader(""), &output, &output, false)
	if err == nil || !strings.Contains(err.Error(), "cannot be combined") {
		t.Fatalf("client all-services error = %v", err)
	}
}

func TestServicesRequiresDeviceWithoutTerminal(t *testing.T) {
	var output bytes.Buffer
	err := run(context.Background(), []string{"services"}, strings.NewReader(""), &output, &output, false)
	if err == nil || !strings.Contains(err.Error(), "--device is required") {
		t.Fatalf("services error = %v", err)
	}
}

func TestClientRejectsNegativeStatsInterval(t *testing.T) {
	var output bytes.Buffer
	err := run(
		context.Background(),
		[]string{"client", "--device", "test", "--stats-interval", "-1s"},
		strings.NewReader(""),
		&output,
		&output,
		false,
	)
	if err == nil || !strings.Contains(err.Error(), "--stats-interval") {
		t.Fatalf("run error = %v", err)
	}
}

func TestBackgroundTrafficStatsDefaultToTenSeconds(t *testing.T) {
	for _, command := range []string{"client", "server"} {
		var output bytes.Buffer
		if err := run(context.Background(), []string{command, "--help"}, strings.NewReader(""), &output, &output, false); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(output.String(), "live traffic stats interval; 0 disables stats (default 10s)") {
			t.Fatalf("%s has incorrect background stats default: %s", command, output.String())
		}
	}
}

func TestBenchmarkRequiresDeviceWithoutTerminal(t *testing.T) {
	var output bytes.Buffer
	if err := run(context.Background(), []string{"benchmark"}, strings.NewReader(""), &output, &output, false); err == nil || !strings.Contains(err.Error(), "--device") {
		t.Fatalf("benchmark error = %v", err)
	}
}

func TestBenchmarkRejectsInvalidDirectionBeforeConnecting(t *testing.T) {
	var output bytes.Buffer
	err := run(context.Background(), []string{"benchmark", "--device", "test", "--direction", "sideways"}, strings.NewReader(""), &output, &output, false)
	if err == nil || !strings.Contains(err.Error(), "--direction") {
		t.Fatalf("benchmark error = %v", err)
	}
}

func TestBidirectionalBenchmarkLimitsStreamsPerDirection(t *testing.T) {
	var output bytes.Buffer
	err := run(context.Background(), []string{"benchmark", "--device", "test", "--direction", "both", "--connections", "17"}, strings.NewReader(""), &output, &output, false)
	if err == nil || !strings.Contains(err.Error(), "at most 16") {
		t.Fatalf("benchmark error = %v", err)
	}
}

func TestBenchmarkServerRejectsTargetPort(t *testing.T) {
	var output bytes.Buffer
	err := run(context.Background(), []string{"server", "--benchmark", "--target-port", "1234"}, strings.NewReader(""), &output, &output, false)
	if err == nil || !strings.Contains(err.Error(), "cannot be combined") {
		t.Fatalf("server error = %v", err)
	}
}

func TestCompressionFlagIsAvailableOnTransportCommands(t *testing.T) {
	for _, command := range []string{"client", "server", "benchmark"} {
		t.Run(command, func(t *testing.T) {
			var output bytes.Buffer
			if err := run(context.Background(), []string{command, "--help"}, strings.NewReader(""), &output, &output, false); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(output.String(), "-compression") {
				t.Fatalf("%s help does not list --compression: %q", command, output.String())
			}
		})
	}
}

func TestTransportDebugFlagIsAvailableOnTransportCommands(t *testing.T) {
	for _, command := range []string{"client", "server", "benchmark"} {
		t.Run(command, func(t *testing.T) {
			var output bytes.Buffer
			if err := run(context.Background(), []string{command, "--help"}, strings.NewReader(""), &output, &output, false); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(output.String(), "-transport-debug") {
				t.Fatalf("%s help does not list --transport-debug: %q", command, output.String())
			}
		})
	}
}

func TestPreventSleepFlagIsAvailableOnServer(t *testing.T) {
	var output bytes.Buffer
	if err := run(context.Background(), []string{"server", "--help"}, strings.NewReader(""), &output, &output, false); err != nil {
		t.Fatal(err)
	}
	for _, flag := range []string{"-prevent-sleep", "-server-id-file"} {
		if !strings.Contains(output.String(), flag) {
			t.Fatalf("server help does not list %s: %q", flag, output.String())
		}
	}
}

func TestPreventSleepFlagIsAvailableOnClientAndBenchmark(t *testing.T) {
	for _, command := range []string{"client", "benchmark"} {
		t.Run(command, func(t *testing.T) {
			var output bytes.Buffer
			if err := run(context.Background(), []string{command, "--help"}, strings.NewReader(""), &output, &output, false); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(output.String(), "-prevent-sleep") {
				t.Fatalf("%s help does not list --prevent-sleep: %q", command, output.String())
			}
		})
	}
}

func TestVersion(t *testing.T) {
	var output bytes.Buffer
	if err := run(context.Background(), []string{"version"}, strings.NewReader(""), &output, &output, false); err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(output.String()) != version {
		t.Fatalf("version output = %q", output.String())
	}
}
