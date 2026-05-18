// Package gocapture defines backend-neutral realtime packet capture interfaces.
//
// Every backend implements PacketSource and PacketStream. Burst-oriented backends
// may additionally implement BatchPacketStream for safe-copy bursts or lease-based
// extensions for zero-copy delivery while ordinary callers continue consuming
// caller-owned RawPacket values one at a time.
package gocapture
