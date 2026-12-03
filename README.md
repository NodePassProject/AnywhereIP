# AnywhereIP

A user-space TCP/IP stack for packet tunnels, used by [Anywhere](https://github.com/NodePassProject/Anywhere).
It reads raw IPv4 and IPv6 packets from a tunnel interface, terminates TCP connections locally as
`Stream`s, hands UDP datagrams to the caller and produces the packets to write back to the interface.

## Usage

```swift
import AnywhereIP

let stack = IPStack(
    output: { packets in
        tunnel.write(packets)
    },
    accept: { pending in
        guard let stream = pending.accept() else { return }
        relay(stream, to: pending.destination)
    },
    datagrams: { datagrams in
        forward(datagrams)
    }
)

Task { await stack.runTimer() }

stack.input(packetsReadFromTunnel)
```

`input(_:)` takes one `Data`, an array of `Data` or an array of `UnsafeRawBufferPointer`. Every
`OutboundPacket` passed to `output` carries the packet bytes (`data`) and its address family (`isIPv6`).

## TCP

- A SYN for a new connection is first checked by `synFilter(source, destination)`, which returns an
  `AcceptVerdict`: `.accept`, `.reset` (answer with RST) or `.drop` (stay silent).
- Once the three-way handshake completes, the connection is offered to `accept` as a
  `PendingConnection`. `accept()` returns its `Stream`; `reject(reset:)` refuses it.
- Segments that belong to no known connection are answered with RST when `strayFilter` returns `true`.

`Stream` API:

| Method | Behaviour |
| --- | --- |
| `receive()` | Next chunk of received bytes, `nil` after the peer's FIN |
| `didConsume(_:)` | Reopens the receive window by that many bytes; call it once received data has been forwarded |
| `send(_:)` | Suspends until all of the data has been taken into the send buffer |
| `enqueue(_:)` | Non-blocking send, bounded by `Configuration.pendingSendBytes`; returns `false` when the data does not fit |
| `finishSending()` | Sends FIN after the queued data |
| `waitUntilAcknowledged()` | Suspends until everything sent has been acknowledged |
| `close(discardingReceived:)` | Graceful close |
| `cancel()` / `discard()` | Ends the connection with or without sending RST |

Failures are reported as `ConnectionError`: `.reset`, `.aborted`, `.closed`, `.concurrentOperation`
(two readers or two writers on one stream) and `.bufferLimit`.

## UDP and ICMP

- UDP is decoded only when a `datagrams` handler is given. Each `InboundDatagram` carries `source`,
  `destination` and `payload`. Replies are built with `OutboundPacket(datagram:from:to:)`, and
  `OutboundPacket(unreachable:rejecting:)` answers a datagram with ICMP network, host or port
  unreachable.
- ICMP and ICMPv6 echo requests are answered by the stack itself.
- An IPv4 packet carrying any other protocol is answered with ICMP protocol unreachable; an IPv6
  packet with an unknown next header is answered with ICMPv6 parameter problem.
- IPv4 packets with options or fragments, and packets from or to unspecified, broadcast, multicast or
  loopback addresses, are dropped.

## Timers

`runTimer(_:)` drives retransmission, persist and connection-state timeouts, plus delayed ACKs when
`acknowledgmentDelay` is set, until the stack is shut down; its optional callback runs after every
pass. A caller that runs its own timer calls `tick()` every `IPStack.tickInterval` (200 ms) instead.

`abortAllConnections()` cancels every existing connection but keeps accepting new ones;
`shutdown()` cancels everything and stops the stack.

## Configuration

| Field | Default | Meaning |
| --- | --- | --- |
| `maximumConnections` | 1024 | Connections tracked at once; when full, one in TIME-WAIT or closing is reclaimed to make room |
| `pendingSendBytes` | 64 KiB | Bytes `enqueue(_:)` may queue per connection |
| `parallelism` | 4 | Partitions that large input batches are spread across |
| `acknowledgmentDelay` | `nil` | Enables delayed ACKs with this delay |
| `maximumWindow` | `Configuration.baselineWindow` | Upper bound for the receive window |
| `maximumSendBuffer` | `Configuration.baselineWindow` | Upper bound for the send buffer |
| `bufferGrowthBudget` | 0 | Bytes shared by all connections for growing windows and send buffers beyond the baseline |

## Requirements

iOS 18, macOS 15, tvOS 18 or watchOS 11; Swift tools 6.4.
