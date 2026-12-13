package relay

import (
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/aofei/wirehop/internal/datagram"
	"github.com/aofei/wirehop/internal/packetqueue"
	"github.com/aofei/wirehop/internal/protocol"
	"github.com/aofei/wirehop/internal/retention"
	"github.com/aofei/wirehop/internal/wgpacket"
)

func BenchmarkDeliveryProgressAddData(b *testing.B) {
	for _, packets := range []int{1, 16} {
		b.Run(strconv.Itoa(packets), func(b *testing.B) {
			progress := deliveryProgress{notify: make(chan struct{}, 1)}
			b.ReportAllocs()
			for b.Loop() {
				if err := progress.addData(uint64(packets), uint64(packets)*1466); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkSaturatedIngress(b *testing.B) {
	for _, packets := range []int{64, 1024, 16384} {
		b.Run(strconv.Itoa(packets), func(b *testing.B) {
			now := time.Unix(100, 0)
			queue, err := packetqueue.NewWithClock[Packet](packetqueue.Limits{
				Packets: packets,
				Bytes:   packets * 1452,
			}, func() time.Time { return now })
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(queue.Close)
			payload := make([]byte, 1452)
			payload[0] = 4
			item := packetqueue.Item[Packet]{
				Value:    Packet{Packet: datagram.Packet{Kind: wgpacket.TransportData, Payload: payload}},
				Size:     1452,
				Deadline: now.Add(time.Second),
			}
			for range packets {
				if err := queue.Push(item); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				if err := queue.Push(item); !errors.Is(err, packetqueue.ErrFull) {
					b.Fatalf("Push() error = %v, want %v", err, packetqueue.ErrFull)
				}
			}
		})
	}
}

func BenchmarkIngressOrderedExpiry(b *testing.B) {
	for _, packets := range []int{64, 1024, 4096, 16384} {
		b.Run(strconv.Itoa(packets), func(b *testing.B) {
			now := time.Unix(100, 0)
			step := 5 * time.Second / time.Duration(packets)
			limits := packetqueue.Limits{Packets: packets, Bytes: packets * 1452}
			budget, err := retention.NewBudget(retention.Limits{Packets: packets, Bytes: limits.Bytes})
			if err != nil {
				b.Fatal(err)
			}
			queue, err := packetqueue.NewWithBudget[Packet](limits, budget, func() time.Time { return now })
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(queue.Close)
			item := ingressProbeItem(wgpacket.TransportData, 1452, now)
			for range packets {
				item.Deadline = item.Deadline.Add(step)
				if err := queue.Push(item); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				now = now.Add(step)
				queue.NextDeadline(now)
				item.Deadline = item.Deadline.Add(step)
				if err := queue.Push(item); err != nil {
					b.Fatal(err)
				}
			}
			if queue.Len() != packets {
				b.Fatalf("retained %d packets, want %d", queue.Len(), packets)
			}
		})
	}
}

func BenchmarkIngressExpiryReclaim(b *testing.B) {
	const packets = 1024
	now := time.Unix(100, 0)
	queue, err := packetqueue.NewWithClock[Packet](packetqueue.Limits{
		Packets: packets,
		Bytes:   packets * 1452,
	}, func() time.Time { return now })
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(queue.Close)
	payload := make([]byte, 1452)
	payload[0] = 4
	live := packetqueue.Item[Packet]{
		Value:    Packet{Packet: datagram.Packet{Kind: wgpacket.TransportData, Payload: payload}},
		Size:     1452,
		Deadline: now.Add(time.Hour),
	}
	for range packets - 1 {
		if err := queue.Push(live); err != nil {
			b.Fatal(err)
		}
	}
	expiring := live
	expiring.Deadline = now.Add(time.Nanosecond)
	if err := queue.Push(expiring); err != nil {
		b.Fatal(err)
	}
	var popped packetqueue.Item[Packet]
	b.ReportAllocs()
	for b.Loop() {
		now = now.Add(time.Nanosecond)
		if err := queue.Push(live); err != nil {
			b.Fatal(err)
		}
		if err := queue.TryPop(&popped, queue.Now()); err != nil {
			b.Fatal(err)
		}
		popped.Release()
		expiring.Deadline = now.Add(time.Nanosecond)
		if err := queue.Push(expiring); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkTransmissionDequeExpiry(b *testing.B) {
	for _, packets := range []int{16, 1024, 4096} {
		for _, position := range []string{"Head", "Tail"} {
			b.Run(position+strconv.Itoa(packets), func(b *testing.B) {
				var deque transmissionDeque
				for index := range packets - 1 {
					deadline := uint64(index + 1)
					if position == "Tail" {
						deadline = ^uint64(0)
					}
					deque.push(retainedTransmission{deadlineMicros: deadline, size: 1024})
				}
				delay := uint64(packets)
				if position == "Tail" {
					delay = 1
				}
				var now int64
				b.ReportAllocs()
				for b.Loop() {
					deque.push(retainedTransmission{deadlineMicros: uint64(now) + delay, size: 1024})
					now++
					if count, bytes := deque.removeExpired(time.UnixMicro(now)); count != 1 || bytes != 1024 {
						b.Fatalf("removeExpired() = %d, %d, want 1, 1024", count, bytes)
					}
				}
			})
		}
	}
}

func BenchmarkSchedulerMaintenance(b *testing.B) {
	var rescuePreferred protocol.LaneID
	for _, packets := range []int{64, 1024, 16384} {
		b.Run(strconv.Itoa(packets), func(b *testing.B) {
			for _, stalled := range []bool{false, true} {
				name := "Progressing"
				if stalled {
					name = "Stalled"
				}
				b.Run(name, func(b *testing.B) {
					now := time.Unix(100, 0)
					store := newTestStore(b, packetqueue.Limits{
						Packets: packets,
						Bytes:   packets * 4096,
					}, func() time.Time { return now })
					b.Cleanup(func() { releaseTransmissions(store.drain()) })
					for index := range packets {
						if err := store.push(schedulerTransmission(
							uint64(index+1), wgpacket.TransportData, now.Add(time.Hour),
						)); err != nil {
							b.Fatal(err)
						}
					}
					var data [1]protocol.Data
					var ownership [1]datagram.Packet
					count, err := store.takeBatch(data[:], ownership[:], 4096, 0)
					releaseDatagrams(ownership[:count])
					if err != nil || count != 1 {
						b.Fatalf("takeBatch() = %d, %v, want one sent packet", count, err)
					}
					laneID := protocol.LaneID(1)
					lane := &scheduledLane{
						registration:   LaneRegistration{LaneID: laneID, Store: store},
						deliveryRate:   10_000_000,
						lastProgressAt: now,
					}
					if stalled {
						now = now.Add(time.Second)
					}
					lanes := map[protocol.LaneID]*scheduledLane{laneID: lane}
					scheduler := new(Scheduler)
					b.ReportAllocs()
					for b.Loop() {
						scheduler.checkAbandonment(lanes, &rescuePreferred, now)
					}
				})
			}
		})
	}
}

func BenchmarkExpiredSentAssessment(b *testing.B) {
	for _, packets := range []int{64, 1024, 16384, 65536} {
		b.Run(strconv.Itoa(packets), func(b *testing.B) {
			now := time.Unix(100, 0)
			limits := packetqueue.Limits{Packets: packets + 1, Bytes: packets * 4096}
			store := newTestStore(b, limits, func() time.Time { return now })
			b.Cleanup(func() { releaseTransmissions(store.drain()) })
			store.setDeliveryWindows(uint64(limits.Bytes), uint64(limits.Bytes), 0)
			for index := range packets {
				if err := store.push(schedulerTransmission(uint64(index+1), wgpacket.TransportData, now.Add(time.Second))); err != nil {
					b.Fatal(err)
				}
			}
			var data [16]protocol.Data
			var ownership [16]datagram.Packet
			for sent := 0; sent < packets; {
				count, err := store.takeBatch(data[:], ownership[:], limits.Bytes, 0)
				releaseDatagrams(ownership[:count])
				if err != nil || count == 0 {
					b.Fatalf("takeBatch() = %d, %v", count, err)
				}
				sent += count
			}
			now = now.Add(2 * time.Second)
			store.expire(now)
			if assessment := store.assessDeadlines(now, func(uint64) uint64 { return 0 }); !assessment.committedPacket || !assessment.atRisk {
				b.Fatalf("expired sent assessment = %+v", assessment)
			}
			b.ReportAllocs()
			for b.Loop() {
				store.assessDeadlines(now, func(uint64) uint64 { return 0 })
			}
		})
	}
}

func BenchmarkSchedulerRemoveLastLane(b *testing.B) {
	for _, packets := range []int{4096, 65536} {
		b.Run(strconv.Itoa(packets), func(b *testing.B) {
			transmission := schedulerTransmission(1, wgpacket.TransportData, time.Unix(100, 0))
			bytes := packets * int(transmission.size)
			budget, err := retention.NewBudget(retention.Limits{Packets: packets, Bytes: bytes})
			if err != nil {
				b.Fatal(err)
			}
			transmission.budget = budget
			items := make([]retainedTransmission, packets)
			var scheduler Scheduler
			var lane scheduledLane
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				if !budget.Reserve(packets, bytes) {
					b.Fatal("retention budget still in use")
				}
				for index := range items {
					items[index] = transmission
					items[index].packetID = uint64(index + 1)
				}
				// A short sent prefix cannot absorb the queued backlog in place.
				lane.registration.Store = &TransmissionStore{
					normal:  transmissionDeque{items: items[1:]},
					sent:    transmissionDeque{items: items[:1:1]},
					packets: packets,
					bytes:   bytes,
					budget:  budget,
					done:    make(chan struct{}),
				}
				b.StartTimer()
				scheduler.migrateTransmissions(nil, &lane)
			}
		})
	}
}
