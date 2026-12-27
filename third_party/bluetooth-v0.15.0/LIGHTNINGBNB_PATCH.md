# LightningBNB patch

This directory is a complete copy of `tinygo.org/x/bluetooth` v0.15.0. The
root module pins it with a `replace` directive because the dependency's API is
unstable and LightningBNB needs Darwin and Windows transport fixes that have
not appeared in an upstream release.

## macOS

For write-without-response:

- `gap_darwin.go` forwards CoreBluetooth's
  `peripheralIsReadyToSendWriteWithoutResponse` delegate callback to a
  coalescing channel on the connected device.
- `gattc_darwin.go` waits for that signal when CoreBluetooth's transmit queue is
  full and uses a 1 ms readiness probe as a fallback for delayed or missed
  delegate callbacks, instead of relying on the upstream 15 ms polling cycle.
- `gattc_darwin_test.go` covers readiness notification, missed-callback
  recovery, and timeout behavior.

The Darwin scanner also enables duplicate callbacks. This lets callers merge
an initial advertisement with a later scan response when BlueZ places the
service UUID and local name in separate payloads.

The Darwin connection lifecycle also bounds the wait for CoreBluetooth's
asynchronous cancellation callback and removes a connection-map entry only if
it still belongs to that attempt. This prevents a timed-out identity probe from
deleting or consuming the callback for an immediate retry.

Closing a connection does not wait for CoreBluetooth:

- `EnableNotifications(nil)` returns without waiting for a confirmation. It used
  to block for ten seconds after a lost link, on the serial queue that delivers
  every CoreBluetooth event.
- `Connect` waits up to two seconds for the event of an earlier `Disconnect` of
  the same peripheral, which it could otherwise mistake for its own failure.

## Windows

- `EnableNotifications(nil)` disables notifications. It used to register a nil
  callback, which crashed on the next notification.
- `Disconnect` takes effect once, and native device and session objects are not
  used after it. Windows reports a lost link on its own threads, so releasing
  them twice or using them afterwards crashed the process. winrt-go passes event
  registration tokens by address instead of by value, so listeners cannot be
  removed. They check for a closed device or a missing callback instead.
- A write that Windows refuses to start returns its error. The missing operation
  used to be awaited, which crashed.
- Per-packet buffers, requests, and operations are released.

`gap_windows_test.go` covers the closed-device checks. The root module's test
run does not include this directory, so run `go test .` here as well.

## Maintenance

The upstream license is retained in `LICENSE`. When a released upstream
version provides equivalent callback-driven behavior, remove this patch and
the root `replace` directive after native Windows, Linux, and macOS validation.
