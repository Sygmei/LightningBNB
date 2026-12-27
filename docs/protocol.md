# LightningBNB protocol version 4

All multi-byte integers use network byte order (big endian). Receivers reject malformed lengths, invalid stream state, unavailable replay offsets, and unsupported protocol versions.

## GATT service

| Purpose | UUID | Properties |
| --- | --- | --- |
| Service | `13f0b6a0-4746-4c42-8e2f-1f62e4a0b1a0` | Primary service |
| RX (client → server) | `13f0b6a1-4746-4c42-8e2f-1f62e4a0b1a0` | Write without response; write with response is also exposed for compatibility |
| TX (server → client) | `13f0b6a2-4746-4c42-8e2f-1f62e4a0b1a0` | Notify |
| Server identity | `13f0b6a3-4746-4c42-8e2f-1f62e4a0b1a0` | Read |

Linux advertises the service UUID and local name. Windows advertises the connectable GATT service directly through WinRT. Windows may omit the configured local name, in which case scanners display `(unnamed)` and the platform-specific device identifier remains the selection key. LightningBNB deliberately does not publish a second manufacturer-data advertisement because WinRT's generic advertisement publisher is not the connectable GATT service.

The reliable link protocol supplies offsets, cumulative acknowledgements, replay, and retransmission above GATT. Clients therefore use ATT write commands on RX to keep multiple packets moving instead of waiting for an ATT response after every packet.

The negotiated packet size is the smaller peer limit, capped at 244 bytes. Bootstrap packets are no larger than the 20-byte minimum ATT value size. Empty and oversized packets are invalid where a payload is required.

The server identity characteristic contains a persistent random 128-bit application identifier. CLIs render it as `lbnb:<uuid>` and resolve it to the platform's current scan identifier before connecting. It is deliberately public and provides stable discovery, not authentication. Older servers without this characteristic remain reachable through their platform identifier.

## Session handshake

The client creates a random 128-bit session ID with `crypto/rand`. State exists only in memory.

| Type | Value | Body |
| --- | --- | --- |
| `HELLO_ID` | `0x01` | protocol version `u8`, session ID `[16]byte` |
| `HELLO` | `0x02` | next server byte expected `u64`, resume timeout milliseconds `u32`, maximum streams `u16`, packet MTU `u16`, optional capabilities `u8` |
| `HELLO_ACK` | `0x03` | protocol version `u8`, next client byte expected `u64`, effective timeout milliseconds `u32`, effective maximum streams `u16`, effective packet MTU `u16`, optional capabilities `u8` |
| `REJECT` | `0x09` | short UTF-8 diagnostic |

A fresh session starts both byte offsets at zero. A resumable server accepts only the same session ID. `HELLO` and `HELLO_ACK` exchange the next byte each receiver needs, and a sender may advance only within its retained replay interval. A request outside that interval fails rather than silently losing or duplicating bytes.

The effective timeout and stream limit are the smaller values offered by the peers. A server rejects a different session ID as busy until the current session closes or its recovery deadline expires.

The optional capability byte is omitted when zero, preserving the original bootstrap lengths. Bit `0x01` selects per-frame DEFLATE compression. A client includes it only with `--compression`; a server echoes it only when compression was enabled and otherwise rejects the request. Resumption requires the same compression setting as the original session.

## Reliable byte stream

| Type | Value | Body |
| --- | --- | --- |
| `DATA` | `0x04` | starting byte offset `u64`, payload |
| `ACK` | `0x05` | next contiguous byte expected `u64` |
| `PING` | `0x06` | none |
| `PONG` | `0x07` | none |
| `CLOSE` | `0x08` | none |

Each direction is independent. A receiver delivers `DATA` only at its next expected offset, suppresses duplicates, and retains non-overlapping out-of-order packets inside the bounded receive window until a gap is filled. It returns a cumulative `ACK` for the next contiguous byte. Under continuous traffic, ACKs are coalesced after up to eight packets or 40 milliseconds; gaps, duplicates, and receive pressure trigger an immediate ACK. A sender starts with eight MTU-sized `DATA` packets in flight, grows its window additively to at most 128 packets while cumulative acknowledgements advance, and halves it once per loss event, on timeout or fast retransmission. This keeps the link pipelined without returning to long one-directional GATT bursts. It retains unacknowledged data in a 1 MiB replay window. While connected, new writes are limited to a 64 KiB live window so multiplexing control frames cannot sit behind a long bulk-data train. Offline buffering can still use the full replay window.

Three duplicate acknowledgements or a retransmission timeout start loss recovery, which lasts until everything sent up to that point is acknowledged. Because the receiver retains packets behind a gap, the sender repeats only the packet at the acknowledged offset, not the whole flight. If a later acknowledgement jumps ahead but stops short of the end of recovery, it exposes the next gap and the sender repeats that packet. If it advances only as far as the repeated data, a run of packets was lost and the sender doubles the repeated amount each round trip. Further duplicate acknowledgements are ignored during recovery: they are echoes of the same loss, and answering them with retransmissions would sustain the duplicates. The timeout is one second until a round trip has been measured, then follows the measurement between 200 milliseconds and one second, and doubles while no acknowledgement advances. Recovery is a sender-side policy and does not change the packet format, so peers can be upgraded independently.

A peer emits an active `PING` every three seconds and allows two seconds
for a response after the send completes. Two consecutive unanswered probes
mark the physical link detached. Any valid packet, including `PONG`, clears
the failure count. Senders queue concurrent writes so bulk DATA cannot
starve a heartbeat waiting for the send slot. A heartbeat send timeout does
not detach the link when incoming packets during that wait already prove
liveness. The existing client/server reconnect loops
then rebind the same in-memory session, preserving TCP streams until the
resume deadline measured from detachment. A process restart is not required
and would intentionally discard that resumable state. BLE connection callbacks
and read/write errors may detect detachment sooner.

Retransmissions may have different packet boundaries from the original sends.
The receiver trims already-delivered prefixes and merges matching overlaps
with retained fragments when filling a gap, within the same receive bound.
Conflicting replay bytes fail the binding instead of corrupting the stream.

Disconnect diagnostics report receive closure, packet errors, heartbeat send
errors, or exhausted heartbeat responses. Clients try the last known device
once before a full discovery scan.

A `REJECT` may contain `busy N`, where N is the remaining retained-session
window in milliseconds (a positive unsigned 32-bit value). This fits in the
existing bounded diagnostic text; legacy peers treat it as an ordinary
rejection. `server busy` remains valid when the owner is still bound or the
remaining window is unknown. Updated clients recognize both forms, preserve
the known platform device after these rejections, and wait between one and
five seconds before retrying. This does not authorize replacement of another
session or extend its retention deadline.

`CLOSE` ends the logical session. A detached transport does not emit `CLOSE`; it waits for reattachment until the negotiated timeout.

## TCP multiplexing

The resumable byte stream contains frames with this nine-byte header:

```text
TYPE u8 | STREAM_ID u32 | PAYLOAD_LENGTH u32 | PAYLOAD
```

Client-created stream IDs are non-zero odd integers. Payloads are limited to 16 KiB.

| Type | Value | Payload |
| --- | --- | --- |
| `OPEN` | `0x01` | optional UTF-8 selector, at most 330 bytes: empty (legacy single target), a service name, a numeric port, `HOST:PORT`, or `RULE@HOST:PORT` |
| `OPEN_OK` | `0x02` | none |
| `OPEN_ERROR` | `0x03` | UTF-8 diagnostic, at most 256 bytes |
| `DATA` | `0x04` | TCP bytes, 1–16384 bytes |
| `WINDOW_UPDATE` | `0x05` | consumed byte count `u32` |
| `FIN` | `0x06` | none |
| `RESET` | `0x07` | UTF-8 diagnostic, at most 256 bytes |
| `SERVICE_LIST` | `0x08` | stream ID zero; service count `u16` followed by name length `u8`, name, host length `u16`, host (at most 255 bytes), first port `u16`, and last port `u16` for each service |

The server sends one `SERVICE_LIST` after the mux session starts. Each service entry contains its configured target host; an empty host means the server's default target host. The first and last ports are equal for a single port. An `OPEN` selector may be a configured service name or a numeric port. Numeric selectors are resolved only against advertised services; an unadvertised port produces `OPEN_ERROR`.

An entry whose host contains `*` or `/`, or whose last port is greater than its first, is a *wildcard rule*. Its host is `*`, a `*.suffix` DNS glob matching subdomains, a CIDR (IPv6 without brackets), or an exact host. Wildcard rules are never selected by name or port. Client proxy ports send `HOST:PORT` (IPv6 hosts bracketed) or `RULE@HOST:PORT` selectors instead; a selector containing `:` is always a destination, because service names cannot contain `:`, `@`, or a leading `*`. The server checks the destination against every rule (or only the named one); fixed services count as exact rules. It resolves names itself and dials only the resolved addresses some matching rule admits. `*`, glob, and CIDR matches exclude loopback, unspecified, and the server's own interface addresses; exact hosts admit them. A failed destination produces an `OPEN_ERROR` starting with a category, `denied:`, `dns:`, `refused:`, `timeout:`, or `unreachable:`, then a diagnostic. The client does not forward data until `OPEN_OK`; target DNS, refusal, and timeout failures produce `OPEN_ERROR`. A server started with `--benchmark` sends an empty list and approves each `OPEN` as an in-memory benchmark stream instead of dialing a TCP target.

Each stream starts with a 64 KiB receive window. `DATA` consumes window space, and application reads return it through `WINDOW_UPDATE`. The sender splits writes into at most 16 KiB frames and schedules at most one frame per ready stream before rotating to another ready stream.

With compression negotiated, each `DATA` payload starts with an encoding byte: `0` carries raw bytes and `1` carries a DEFLATE stream. Uncompressed frame chunks are limited to 16383 bytes so the marker still fits the 16 KiB frame bound. Senders keep data raw unless compression makes the frame smaller. Receivers bound decompression to 16383 bytes and apply stream windows to the uncompressed size. `WINDOW_UPDATE` frames are accumulated in 8 KiB increments.

`FIN` closes only the sender's write direction and maps to TCP `CloseWrite`, allowing reverse traffic to continue. `RESET` terminates both directions after an error. Malformed compressed DATA and stream-window/state errors reset only the affected stream. Late frames for a retired stream are discarded without producing a flood of RESET replies. A timed-out OPEN cancels only that stream. Unreadable framing and underlying session failure still reset every remaining stream.

## Compatibility and security

Protocol changes that alter these fields or state transitions require a new version. Unknown versions are rejected during `HELLO_ID`/`HELLO_ACK`; there is no downgrade negotiation. A server rejects a client speaking another version with `REJECT` text `protocol vN needed`. Version 4 widened `OPEN` selectors and added the last-port field to `SERVICE_LIST` for wildcard rules, so version 3 and version 4 peers cannot connect to each other.

The session ID prevents accidental attachment to the wrong retained state but is not an authentication credential. Pairing is not initiated or enforced by this protocol, and the stream is not encrypted at the application layer.

## Benchmark TCP protocol

The diagnostic `benchmark` client and a server running with `--benchmark` communicate through ordinary multiplexed streams. The server handles these streams in memory instead of dialing a TCP target. Each stream starts with:

1. Eight ASCII bytes `LBNBBEN1`.
2. One direction byte: `1` for upload or `2` for download, relative to the benchmark client. Bidirectional tests open separate upload and download streams.
3. One readiness byte with value `1`, returned by the benchmark server after it accepts the header.
4. One start byte with value `1`, sent after every parallel stream returns readiness.
5. Unframed payload in 16 KiB blocks in the selected direction.
6. Eight-byte big-endian cumulative acknowledgements in the reverse direction.

Each sender limits unacknowledged benchmark payload to 256 KiB. TX counters advance as soon as cumulative acknowledgements arrive, while RX counters advance as payload is delivered. Acknowledgements cover 16 KiB blocks. At an instantaneous sample or at the benchmark deadline, the receiver may therefore lead the sender by the unconfirmed portion of the window; the two processes also sample peaks on independent clocks. Benchmark payload is deterministic high-entropy data so compression does not distort the physical transport measurement; counters exclude handshake and acknowledgement bytes.
