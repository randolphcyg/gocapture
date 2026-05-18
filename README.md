# gocapture

`gocapture` is a backend-neutral realtime packet acquisition SDK for Go. It keeps one stable packet-stream contract while allowing backends to preserve their native strengths: `libpcap` offers broad compatibility, while DPDK can expose burst-oriented polling without forcing every backend into the same narrow shape.

## Capabilities

- Shared `PacketSource` / `PacketStream` interfaces for realtime capture backends
- Optional `BatchPacketStream` extension for safe-copy bursts
- Optional `LeasePacketStream` / `LeaseBatchPacketStream` extensions for zero-copy backends
- `libpcap` source with BPF filter support and interface discovery
- Linux DPDK source with EAL initialization, port listing, RX queue polling, packet batches, and stats
- Bounded user-space buffering with explicit drop accounting
- Explicit asynchronous error channel for long-running streams

## Install

```bash
go get github.com/randolphcyg/gocapture
```

## Quick start: libpcap

```go
package main

import (
    "context"
    "log"
    "time"

    capturelibpcap "github.com/randolphcyg/gocapture/libpcap"
)

func main() {
    ctx, cancel := context.WithCancel(context.Background())
    defer cancel()

    source := capturelibpcap.NewSource(capturelibpcap.Config{
        Interface: "en0",
        Filter:    "tcp",
        Timeout:   100 * time.Millisecond,
    })
    stream, err := source.Open(ctx)
    if err != nil {
        log.Fatal(err)
    }
    defer stream.Close()

    select {
    case pkt := <-stream.Packets():
        log.Printf("captured %d bytes", len(pkt.Data))
    case err := <-stream.Errors():
        log.Fatal(err)
    }
}
```

## Quick start: DPDK

Build DPDK support explicitly on Linux:

```bash
go build -tags dpdk ./...
```

```go
ctx := context.Background()
ports, err := dpdk.Ports(ctx, "gocapture", "-l", "0-1", "-n", "4")
if err != nil {
    panic(err)
}
_ = ports

source := dpdk.NewSource(dpdk.Config{
    EALArgs:     []string{"gocapture", "-l", "0-1", "-n", "4"},
    PortID:      0,
    QueueIDs:    []uint16{0, 1},
    Promiscuous: true,
})
stream, err := source.Open(ctx)
if err != nil {
    panic(err)
}
defer stream.Close()

if burst, ok := stream.(gocapture.LeaseBatchPacketStream); ok {
    batch := <-burst.LeaseBatches()
    defer batch.Release()
    _ = batch
}
```

DPDK support is build-gated because it requires Linux plus a system `libdpdk` installation. A default build without `-tags dpdk` returns `ErrBackendUnavailable` from the `dpdk` package instead of pretending the backend is absent.

## Stream semantics

- `Packets()` is the simple path: `RawPacket.Data` is caller-owned and remains valid after later backend polls.
- `PacketBatch` is the safe-copy burst path. Zero-copy backends can additionally expose `PacketLease` / `LeaseBatch`; leased data is backend-owned until `Release()` and consumers must release it promptly.
- `Packets()` is bounded. If callers read too slowly and the channel fills, new packets are dropped rather than blocking the capture loop.
- `Stats().BufferDropped`, `BatchDropped`, and `LeaseDropped` separate safe-copy and leased delivery drops; `KernelDropped` and `InterfaceDropped` expose backend counters when available.
- `Errors()` carries asynchronous backend failures. Delivery channels close when the stream ends; `Close()` is idempotent and waits for capture goroutines to finish.

## Backend model

| Package | Realtime mode | Notes |
| --- | --- | --- |
| `libpcap` | blocking packet reads | broad compatibility, BPF filters |
| `dpdk` | RX queue polling in bursts | Linux + `-tags dpdk`; contiguous mbufs can be surfaced as lease batches while `Packets()` still emits safe copies |

Future backends such as AF_XDP, netmap, or PF_RING should implement the same `PacketSource` contract. They can add safe-copy batches, lease streams, or lease batches without changing ordinary `Packets()` consumers.

## Development

```bash
go test ./...
```

Set `GOCAPTURE_TEST_INTERFACE` to run the opt-in live libpcap smoke test against a real interface.
