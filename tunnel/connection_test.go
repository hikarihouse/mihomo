package tunnel

import (
	"context"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
)

type packetSenderTestConn struct {
	C.PacketConn

	resolveCalls        atomic.Int32
	firstResolveStarted chan struct{}
	secondResolved      chan struct{}
	releaseFirst        <-chan struct{}
	writes              chan packetSenderTestWrite
}

type packetSenderTestWrite struct {
	data byte
	addr string
}

type packetSenderTestWriteBackProxy struct {
	C.WriteBackProxy
	updates chan C.WriteBack
}

func (p *packetSenderTestWriteBackProxy) UpdateWriteBack(wb C.WriteBack) {
	p.updates <- wb
}

func (pc *packetSenderTestConn) ResolveUDP(ctx context.Context, metadata *C.Metadata) error {
	switch pc.resolveCalls.Add(1) {
	case 1:
		close(pc.firstResolveStarted)
		select {
		case <-pc.releaseFirst:
		case <-ctx.Done():
			return ctx.Err()
		}
		metadata.DstIP = netip.MustParseAddr("192.0.2.1")
	case 2:
		metadata.DstIP = netip.MustParseAddr("192.0.2.2")
		close(pc.secondResolved)
	default:
		metadata.DstIP = netip.MustParseAddr("192.0.2.3")
	}
	return nil
}

func (pc *packetSenderTestConn) WriteTo(data []byte, addr net.Addr) (int, error) {
	pc.writes <- packetSenderTestWrite{data: data[0], addr: addr.String()}
	return len(data), nil
}

func (*packetSenderTestConn) SetReadDeadline(time.Time) error { return nil }

type packetSenderTestPacket struct {
	C.PacketAdapter
	id    byte
	drops chan byte
}

func (p *packetSenderTestPacket) Data() []byte { return []byte{p.id} }

func (p *packetSenderTestPacket) WriteBack([]byte, net.Addr) (int, error) { return 0, nil }

func (p *packetSenderTestPacket) Drop() { p.drops <- p.id }

func (*packetSenderTestPacket) LocalAddr() net.Addr {
	return &net.UDPAddr{IP: net.IPv4(192, 0, 2, 10), Port: 12345}
}

func (p *packetSenderTestPacket) Metadata() *C.Metadata {
	return &C.Metadata{
		NetWork: C.UDP,
		Host:    "same.example.test",
		DstPort: 53,
	}
}

func (*packetSenderTestPacket) Key() string { return "packet-sender-test" }

func TestPacketSenderResolvesConcurrentlyAndSendsInOrder(t *testing.T) {
	releaseFirst := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseFirst) }) }
	defer release()

	pc := &packetSenderTestConn{
		firstResolveStarted: make(chan struct{}),
		secondResolved:      make(chan struct{}),
		releaseFirst:        releaseFirst,
		writes:              make(chan packetSenderTestWrite, 2),
	}
	sender := newPacketSender().(*packetSender)
	proxy := &packetSenderTestWriteBackProxy{updates: make(chan C.WriteBack, 2)}
	drops := make(chan byte, 2)
	done := make(chan struct{})
	go func() {
		sender.Process(pc, proxy)
		close(done)
	}()
	defer func() {
		release()
		sender.Close()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("packet sender did not stop after Close")
		}
	}()

	packetA := &packetSenderTestPacket{id: 'A', drops: drops}
	packetAdapterA := C.NewPacketAdapter(packetA, packetA.Metadata())
	sender.Send(packetAdapterA)
	select {
	case <-pc.firstResolveStarted:
	case <-time.After(time.Second):
		t.Fatal("first UDP resolution did not start")
	}
	packetB := &packetSenderTestPacket{id: 'B', drops: drops}
	packetAdapterB := C.NewPacketAdapter(packetB, packetB.Metadata())
	sender.Send(packetAdapterB)
	select {
	case <-pc.secondResolved:
	case <-time.After(time.Second):
		t.Fatal("second UDP resolution was blocked behind the first")
	}

	select {
	case write := <-pc.writes:
		t.Fatalf("packet %q was sent before the earlier resolution completed", write.data)
	case <-time.After(25 * time.Millisecond):
	}

	release()
	for i, want := range []byte{'A', 'B'} {
		select {
		case write := <-pc.writes:
			if write.data != want {
				t.Fatalf("write %d data = %q, want %q", i, write.data, want)
			}
			if write.addr != "192.0.2.1:53" {
				t.Fatalf("write %d address = %q, want first packet's NAT target", i, write.addr)
			}
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for write %d", i)
		}
	}
	for _, want := range []C.WriteBack{packetAdapterA, packetAdapterB} {
		select {
		case got := <-proxy.updates:
			if got != want {
				t.Fatalf("write-back updated out of order: got %T, want %T", got, want)
			}
		case <-time.After(time.Second):
			t.Fatal("write-back was not updated")
		}
	}

	for _, want := range []byte{'A', 'B'} {
		select {
		case got := <-drops:
			if got != want {
				t.Fatalf("dropped packet = %q, want %q", got, want)
			}
		case <-time.After(time.Second):
			t.Fatalf("packet %q was not dropped after sending", want)
		}
	}
}

func TestPacketSenderCloseCancelsDNSResolution(t *testing.T) {
	pc := &packetSenderTestConn{
		firstResolveStarted: make(chan struct{}),
		secondResolved:      make(chan struct{}),
		releaseFirst:        make(chan struct{}),
		writes:              make(chan packetSenderTestWrite, 1),
	}
	sender := newPacketSender().(*packetSender)
	drops := make(chan byte, 1)
	done := make(chan struct{})
	go func() {
		sender.Process(pc, nil)
		close(done)
	}()
	defer func() {
		sender.Close()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("packet sender did not stop after Close")
		}
	}()

	packet := &packetSenderTestPacket{id: 'A', drops: drops}
	sender.Send(C.NewPacketAdapter(packet, packet.Metadata()))
	select {
	case <-pc.firstResolveStarted:
	case <-time.After(time.Second):
		t.Fatal("UDP resolution did not start")
	}

	sender.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Close did not cancel the in-flight UDP resolution")
	}
	select {
	case got := <-drops:
		if got != 'A' {
			t.Fatalf("dropped packet = %q, want %q", got, 'A')
		}
	case <-time.After(time.Second):
		t.Fatal("packet was not dropped after DNS cancellation")
	}
}
