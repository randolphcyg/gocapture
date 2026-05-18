# DPDK bring-up

`gocapture/dpdk` is available on Linux builds compiled with `-tags dpdk` and a system `libdpdk` installation.

## 1. Prepare the host

```bash
sudo ./scripts/dpdk_bringup.sh --devices 0000:01:00.0
```

The script reserves hugepages, mounts `hugetlbfs`, loads `vfio-pci`, and optionally binds PCI devices with `dpdk-devbind.py`.

Preview without mutating the host:

```bash
./scripts/dpdk_bringup.sh --devices 0000:01:00.0 --dry-run
```

## 2. Build the backend

```bash
go build -tags dpdk ./...
```

## 3. Smoke test

List DPDK-visible ports:

```bash
go run -tags dpdk ./cmd/dpdk-smoke -- -l 0-1 -n 4
```

Poll port 0 queues 0 and 1 for five seconds:

```bash
go run -tags dpdk ./cmd/dpdk-smoke --port 0 --queues 0,1 --duration 5s -- -l 0-1 -n 4
```

Arguments after `--` are forwarded to DPDK EAL. The first EAL initialization in a process wins; later opens must use the same arguments.

## Packet ownership

The ordinary `Packets()` stream always emits safe copies. When contiguous single-segment mbufs are available, the DPDK backend also exposes `LeaseBatchPacketStream`; callers using `LeaseBatches()` must call `Release()` after processing so mbufs return to the pool. This keeps the simple API safe while leaving a zero-copy lane for high-throughput consumers.
