package datagram

import (
	"context"
	"net"
	"net/netip"
	"runtime"
	"testing"
	"time"

	"github.com/aofei/wirehop/internal/protocol"
	"github.com/aofei/wirehop/internal/target"
	"github.com/aofei/wirehop/internal/wgpacket"
)

var benchmarkPacketSink Packet
var benchmarkAddressSink netip.AddrPort

func BenchmarkOwnPacket(b *testing.B) {
	buffer := wireGuardPacket(4, 1420)
	b.ReportAllocs()
	b.SetBytes(int64(len(buffer)))
	for b.Loop() {
		benchmarkPacketSink = ownPacket(wgpacket.TransportData, buffer)
		benchmarkPacketSink.Release()
	}
}

func BenchmarkLocalRead(b *testing.B) {
	listener, err := net.ListenUDP("udp", net.UDPAddrFromAddrPort(netip.MustParseAddrPort("127.0.0.1:0")))
	if err != nil {
		b.Fatal(err)
	}
	local := NewLocal(listener)
	b.Cleanup(func() { local.Close() })
	peer, err := net.ListenUDP("udp", net.UDPAddrFromAddrPort(netip.MustParseAddrPort("127.0.0.1:0")))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { peer.Close() })
	payload := wireGuardPacket(4, 1420)
	target := local.LocalAddr()
	ctx, cancel := context.WithCancel(context.Background())
	b.Cleanup(cancel)
	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))
	for b.Loop() {
		if _, err := peer.WriteToUDPAddrPort(payload, target); err != nil {
			b.Fatal(err)
		}
		packet, err := local.Read(ctx)
		if err != nil {
			b.Fatal(err)
		}
		benchmarkPacketSink = packet
		benchmarkPacketSink.Release()
	}
}

func BenchmarkLocalReadBatch(b *testing.B) {
	benchmarkLocalReadBatch(b, MaximumBatchSize)
}

func BenchmarkLocalReadBatchSingle(b *testing.B) {
	benchmarkLocalReadBatch(b, 1)
}

func benchmarkLocalReadBatch(b *testing.B, burstSize int) {
	if runtime.GOOS != "linux" {
		b.Skip("Linux recvmmsg benchmark")
	}
	listener, err := net.ListenUDP("udp", net.UDPAddrFromAddrPort(netip.MustParseAddrPort("127.0.0.1:0")))
	if err != nil {
		b.Fatal(err)
	}
	local := NewLocal(listener)
	b.Cleanup(func() { local.Close() })
	peer, err := net.ListenUDP("udp", net.UDPAddrFromAddrPort(netip.MustParseAddrPort("127.0.0.1:0")))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { peer.Close() })
	payload := wireGuardPacket(4, 1420)
	target := local.LocalAddr()
	var packets [MaximumBatchSize]Packet
	ctx, cancel := context.WithCancel(context.Background())
	b.Cleanup(cancel)
	b.ReportAllocs()
	b.SetBytes(int64(len(payload) * burstSize))
	for b.Loop() {
		for range burstSize {
			if _, err := peer.WriteToUDPAddrPort(payload, target); err != nil {
				b.Fatal(err)
			}
		}
		count, err := local.ReadBatch(ctx, packets[:])
		if err != nil {
			b.Fatal(err)
		}
		if count != burstSize {
			b.Fatalf("ReadBatch() = %d packets, want %d", count, burstSize)
		}
		for index := range count {
			packets[index].Release()
		}
	}
}

func BenchmarkLocalWriteBatch(b *testing.B) {
	if runtime.GOOS != "linux" {
		b.Skip("Linux sendmmsg benchmark")
	}
	for _, tt := range []struct {
		name  string
		batch bool
	}{
		{name: "Scalar"},
		{name: "LinuxBatch", batch: true},
	} {
		b.Run(tt.name, func(b *testing.B) {
			listener, err := net.ListenUDP("udp", net.UDPAddrFromAddrPort(netip.MustParseAddrPort("127.0.0.1:0")))
			if err != nil {
				b.Fatal(err)
			}
			local := NewLocal(listener)
			if !tt.batch {
				local.batch = nil
			}
			b.Cleanup(func() { local.Close() })
			peer, err := net.ListenUDP("udp", net.UDPAddrFromAddrPort(netip.MustParseAddrPort("127.0.0.1:0")))
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { peer.Close() })
			payload := wireGuardPacket(4, 1420)
			if _, err := peer.WriteToUDPAddrPort(payload, local.LocalAddr()); err != nil {
				b.Fatal(err)
			}
			packet, err := local.Read(context.Background())
			if err != nil {
				b.Fatal(err)
			}
			packet.Release()
			payloads := make([][]byte, MaximumBatchSize)
			for index := range payloads {
				payloads[index] = payload
			}
			drainDone := make(chan struct{})
			go func() {
				defer close(drainDone)
				buffer := make([]byte, protocol.MaxPacketSize)
				for {
					if _, _, err := peer.ReadFromUDPAddrPort(buffer); err != nil {
						return
					}
				}
			}()
			b.Cleanup(func() {
				peer.Close()
				<-drainDone
			})
			b.ReportAllocs()
			b.SetBytes(int64(len(payload) * len(payloads)))
			for b.Loop() {
				written, err := local.WriteBatch(context.Background(), payloads, time.Time{})
				if err != nil {
					b.Fatal(err)
				}
				if written != len(payloads) {
					b.Fatalf("WriteBatch() = %d packets, want %d", written, len(payloads))
				}
			}
		})
	}
}

func BenchmarkRemoteDestination(b *testing.B) {
	address := netip.MustParseAddrPort("192.0.2.1:51820")
	remote := &Remote{
		current: address,
		transportRoutes: map[uint32]targetRoute{
			1: {address: address, expires: time.Now().Add(targetRouteLifetime), sequence: 1},
		},
	}
	header := wgpacket.Header{Kind: wgpacket.TransportData, ReceiverIndex: 1}
	var buffer [target.MaxCandidates]netip.AddrPort
	b.ReportAllocs()
	for b.Loop() {
		remote.mu.Lock()
		destinations := remote.destinationsLocked(header, buffer[:0], time.Now())
		remote.mu.Unlock()
		benchmarkAddressSink = destinations[0]
	}
}

func BenchmarkRemoteWriteBatch(b *testing.B) {
	for _, tt := range []struct {
		name      string
		size      int
		receivers int
	}{
		{name: "Single", size: 1, receivers: 1},
		{name: "SameReceiver", size: MaximumBatchSize, receivers: 1},
		{name: "AlternatingReceivers", size: MaximumBatchSize, receivers: 2},
	} {
		b.Run(tt.name, func(b *testing.B) {
			connection, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { connection.Close() })
			// Keep routing, socket selection and deadline handling, excluding UDP transmission.
			remote := &Remote{
				sockets:         [2]*net.UDPConn{connection},
				batchSockets:    [2]udpBatchConn{&stubUDPBatchConn{}},
				transportRoutes: make(map[uint32]targetRoute),
			}
			for index := range tt.receivers {
				remote.transportRoutes[uint32(index+1)] = targetRoute{
					address:   netip.AddrPortFrom(netip.MustParseAddr("192.0.2.1"), uint16(51820+index)),
					confirmed: true,
				}
			}
			payloads := make([][]byte, tt.size)
			for index := range payloads {
				payloads[index] = indexedWireGuardPacket(4, 1420, 0, uint32(index%tt.receivers+1))
			}
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				count, err := remote.WriteBatch(ctx, payloads, time.Time{})
				if err != nil || count != len(payloads) {
					b.Fatalf("WriteBatch() = %d, %v, want %d, nil", count, err, len(payloads))
				}
			}
		})
	}
}
