package tunnel

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"sync"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/resolver"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

type packetSender struct {
	ctx    context.Context
	cancel context.CancelFunc
	ch     chan C.PacketAdapter

	// destination NAT mapping
	originToTarget map[string]netip.Addr
	targetToOrigin map[netip.Addr]netip.Addr
	mappingMutex   sync.RWMutex
}

// ResolveUDP can block on DNS I/O. Keep a small bounded resolver pool and
// reorder its results before writing so packet and write-back order is stable.
const packetResolveWorkerCount = 2

type packetResolveJob struct {
	sequence uint64
	packet   C.PacketAdapter
}

type packetResolveResult struct {
	sequence         uint64
	packet           C.PacketAdapter
	addr             *net.UDPAddr
	originMetadata   *C.Metadata
	resolvedMetadata *C.Metadata
}

// newPacketSender return a chan based C.PacketSender
// It ensures that packets can be sent sequentially and without blocking
func newPacketSender() C.PacketSender {
	ctx, cancel := context.WithCancel(context.Background())
	ch := make(chan C.PacketAdapter, senderCapacity)
	return &packetSender{
		ctx:    ctx,
		cancel: cancel,
		ch:     ch,

		originToTarget: make(map[string]netip.Addr),
		targetToOrigin: make(map[netip.Addr]netip.Addr),
	}
}

func (s *packetSender) AddMapping(originMetadata *C.Metadata, metadata *C.Metadata) {
	s.mappingMutex.Lock()
	defer s.mappingMutex.Unlock()
	originKey := originMetadata.String()
	originAddr := originMetadata.DstIP
	targetAddr := metadata.DstIP
	if addr := s.originToTarget[originKey]; !addr.IsValid() { // overwrite only if the record is illegal
		s.originToTarget[originKey] = targetAddr
	}
	if addr := s.targetToOrigin[targetAddr]; !addr.IsValid() { // overwrite only if the record is illegal
		s.targetToOrigin[targetAddr] = originAddr
	}
}

func (s *packetSender) RestoreReadFrom(addr netip.Addr) netip.Addr {
	s.mappingMutex.RLock()
	defer s.mappingMutex.RUnlock()
	if originAddr := s.targetToOrigin[addr]; originAddr.IsValid() {
		return originAddr
	}
	return addr
}

func (s *packetSender) resolvePacket(pc C.PacketConn, packet C.PacketAdapter) packetResolveResult {
	result := packetResolveResult{packet: packet}
	metadata := packet.Metadata()

	s.mappingMutex.RLock()
	targetAddr := s.originToTarget[metadata.String()]
	s.mappingMutex.RUnlock()

	if targetAddr.IsValid() {
		result.addr = net.UDPAddrFromAddrPort(netip.AddrPortFrom(targetAddr, metadata.DstPort))
		return result
	}

	originMetadata := metadata  // save origin metadata
	metadata = metadata.Clone() // don't modify PacketAdapter's metadata

	_ = preHandleMetadata(metadata) // error was pre-checked
	metadata = metadata.Pure()
	if metadata.Host != "" {
		ctx, cancel := context.WithTimeout(s.ctx, resolver.DefaultDNSTimeout)
		err := pc.ResolveUDP(ctx, metadata)
		cancel()
		if err != nil {
			log.Warnln("[UDP] Resolve Ip error: %s", err)
			return result
		}
	}

	if !metadata.DstIP.IsValid() {
		log.Warnln("[UDP] Destination ip not valid: %#v", metadata)
		return result
	}

	result.originMetadata = originMetadata
	result.resolvedMetadata = metadata
	return result
}

func (s *packetSender) sendPacket(pc C.PacketConn, result packetResolveResult) {
	defer result.packet.Drop()

	addr := result.addr
	if result.resolvedMetadata != nil {
		// Commit mappings in packet order. Concurrent DNS replies can complete out of
		// order, but the first packet for an origin must still choose its NAT target.
		s.AddMapping(result.originMetadata, result.resolvedMetadata)
		s.mappingMutex.RLock()
		targetAddr := s.originToTarget[result.originMetadata.String()]
		s.mappingMutex.RUnlock()
		if targetAddr.IsValid() {
			addr = net.UDPAddrFromAddrPort(netip.AddrPortFrom(targetAddr, result.resolvedMetadata.DstPort))
		}
	}

	if addr != nil {
		_ = handleUDPToRemote(result.packet, pc, addr)
	}
}

func (s *packetSender) Process(pc C.PacketConn, proxy C.WriteBackProxy) {
	const maxInFlight = packetResolveWorkerCount * 2

	jobs := make(chan packetResolveJob, maxInFlight)
	results := make(chan packetResolveResult, maxInFlight)
	var workers sync.WaitGroup
	for i := 0; i < packetResolveWorkerCount; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for job := range jobs {
				result := s.resolvePacket(pc, job.packet)
				result.sequence = job.sequence
				select {
				case results <- result:
				case <-s.ctx.Done():
					job.packet.Drop()
				}
			}
		}()
	}
	defer func() {
		close(jobs)
		go func() {
			workers.Wait()
			close(results)
		}()
		// Any results not committed before cancellation still own their packets.
		for result := range results {
			result.packet.Drop()
		}
	}()

	completed := make(map[uint64]packetResolveResult, maxInFlight)
	var nextSequence, nextToSend uint64
	inFlight := 0
	packets := (<-chan C.PacketAdapter)(s.ch)

	for {
		if s.ctx.Err() != nil {
			for _, result := range completed {
				result.packet.Drop()
			}
			return
		}
		if inFlight >= maxInFlight {
			packets = nil
		} else {
			packets = s.ch
		}

		select {
		case <-s.ctx.Done():
			for _, result := range completed {
				result.packet.Drop()
			}
			return // sender closed
		case packet := <-packets:
			jobs <- packetResolveJob{sequence: nextSequence, packet: packet}
			nextSequence++
			inFlight++
		case result := <-results:
			if s.ctx.Err() != nil {
				result.packet.Drop()
				for _, pending := range completed {
					pending.packet.Drop()
				}
				return
			}
			completed[result.sequence] = result
			for {
				ready, ok := completed[nextToSend]
				if !ok {
					break
				}
				delete(completed, nextToSend)
				if proxy != nil {
					proxy.UpdateWriteBack(ready.packet)
				}
				s.sendPacket(pc, ready)
				nextToSend++
				inFlight--
			}
		}
	}
}

func (s *packetSender) dropAll() {
	for {
		select {
		case data := <-s.ch:
			data.Drop() // drop all data still in chan
		default:
			return // no data, exit goroutine
		}
	}
}

func (s *packetSender) Send(packet C.PacketAdapter) {
	select {
	case <-s.ctx.Done():
		packet.Drop() // sender closed before Send()
		return
	default:
	}

	select {
	case s.ch <- packet:
		// put ok, so don't drop packet, will process by other side of chan
	case <-s.ctx.Done():
		packet.Drop() // sender closed when putting data to chan
	default:
		packet.Drop() // chan is full
	}
}

func (s *packetSender) Close() {
	s.cancel()
	s.dropAll()
}

func (s *packetSender) DoSniff(metadata *C.Metadata) error { return nil }

func handleUDPToRemote(packet C.UDPPacket, pc C.PacketConn, addr *net.UDPAddr) error {
	if addr == nil {
		return errors.New("udp addr invalid")
	}

	if _, err := pc.WriteTo(packet.Data(), addr); err != nil {
		return err
	}
	// reset timeout
	_ = pc.SetReadDeadline(time.Now().Add(udpTimeout))

	return nil
}

func handleUDPToLocal(writeBack C.WriteBack, pc C.PacketConn, sender C.PacketSender, key string, oAddrPort netip.AddrPort) {
	defer func() {
		sender.Close()
		_ = pc.Close()
		closeAllLocalCoon(key)
		natTable.Delete(key)
	}()

	for {
		_ = pc.SetReadDeadline(time.Now().Add(udpTimeout))
		data, put, from, err := pc.WaitReadFrom()
		if err != nil {
			return
		}

		fromUDPAddr, isUDPAddr := from.(*net.UDPAddr)
		if !isUDPAddr {
			fromUDPAddr = net.UDPAddrFromAddrPort(oAddrPort) // oAddrPort was Unmapped
			log.Warnln("server return a [%T](%s) which isn't a *net.UDPAddr, force replace to (%s), this may be caused by a wrongly implemented server", from, from, oAddrPort)
		} else if fromUDPAddr == nil {
			fromUDPAddr = net.UDPAddrFromAddrPort(oAddrPort) // oAddrPort was Unmapped
			log.Warnln("server return a nil *net.UDPAddr, force replace to (%s), this may be caused by a wrongly implemented server", oAddrPort)
		}

		fromAddrPort := fromUDPAddr.AddrPort()
		fromAddr := fromAddrPort.Addr().Unmap()

		// restore DestinationNAT
		fromAddr = sender.RestoreReadFrom(fromAddr).Unmap()

		fromAddrPort = netip.AddrPortFrom(fromAddr, fromAddrPort.Port())

		_, err = writeBack.WriteBack(data, net.UDPAddrFromAddrPort(fromAddrPort))
		if put != nil {
			put()
		}
		if err != nil {
			return
		}
	}
}

func closeAllLocalCoon(lAddr string) {
	natTable.RangeForLocalConn(lAddr, func(key string, value *net.UDPConn) bool {
		conn := value

		conn.Close()
		log.Debugln("Closing TProxy local conn... lAddr=%s rAddr=%s", lAddr, key)
		return true
	})
}

func handleSocket(inbound, outbound net.Conn) {
	N.Relay(inbound, outbound)
}
