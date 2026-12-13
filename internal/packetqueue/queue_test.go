package packetqueue

import (
	"errors"
	"testing"
	"time"

	"github.com/aofei/wirehop/internal/retention"
)

type ownedQueueValue struct {
	releases *int
}

func (v *ownedQueueValue) Release() {
	if v.releases != nil {
		(*v.releases)++
		v.releases = nil
	}
}

func TestQueue(t *testing.T) {
	now := time.Unix(100, 0)
	queue, err := NewWithClock[string](Limits{Packets: 4, Bytes: 10}, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range []Item[string]{
		{Value: "normal-1", Size: 2, Priority: PriorityNormal, Deadline: now.Add(time.Second)},
		{Value: "expired", Size: 2, Priority: PriorityControl, Deadline: now.Add(time.Millisecond)},
		{Value: "control", Size: 3, Priority: PriorityControl, Deadline: now.Add(time.Second)},
		{Value: "normal-2", Size: 1, Priority: PriorityNormal, Deadline: now.Add(time.Second)},
	} {
		if err := queue.Push(item); err != nil {
			t.Fatal(err)
		}
	}
	if queue.Len() != 4 || queue.Bytes() != 8 {
		t.Fatalf("queue accounting = %d packets, %d bytes", queue.Len(), queue.Bytes())
	}
	now = now.Add(2 * time.Millisecond)
	for _, want := range []string{"control", "normal-1", "normal-2"} {
		var item Item[string]
		if err := queue.TryPop(&item, queue.Now()); err != nil {
			t.Fatal(err)
		}
		if item.Value != want {
			t.Fatalf("TryPop() = %q, want %q", item.Value, want)
		}
	}
	if queue.Len() != 0 || queue.Bytes() != 0 {
		t.Fatalf("empty queue accounting = %d packets, %d bytes", queue.Len(), queue.Bytes())
	}
	var empty Item[string]
	if err := queue.TryPop(&empty, queue.Now()); !errors.Is(err, ErrEmpty) {
		t.Fatalf("TryPop() error = %v, want %v", err, ErrEmpty)
	}
}

func TestQueueAggregateBudget(t *testing.T) {
	budget, err := retention.NewBudget(retention.Limits{Packets: 2, Bytes: 10})
	if err != nil {
		t.Fatal(err)
	}
	first, err := NewWithBudget[int](Limits{Packets: 2, Bytes: 10}, budget, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	second, err := NewWithBudget[int](Limits{Packets: 2, Bytes: 10}, budget, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	if err := first.Push(Item[int]{Value: 1, Size: 6, Deadline: deadline}); err != nil {
		t.Fatal(err)
	}
	if err := second.Push(Item[int]{Value: 2, Size: 5, Deadline: deadline}); !errors.Is(err, ErrFull) {
		t.Fatalf("Push() error = %v, want %v", err, ErrFull)
	}
	if got := budget.Usage(); got != (retention.Usage{Packets: 1, Bytes: 6}) {
		t.Fatalf("budget usage = %+v", got)
	}
	var item Item[int]
	err = first.TryPop(&item, first.Now())
	if err != nil {
		t.Fatal(err)
	}
	if got := budget.Usage(); got != (retention.Usage{Packets: 1, Bytes: 6}) {
		t.Fatalf("budget usage after pop = %+v", got)
	}
	item.ReleaseRetention()
	if err := second.Push(Item[int]{Value: 2, Size: 5, Deadline: deadline}); err != nil {
		t.Fatal(err)
	}
	second.Close()
	if got := budget.Usage(); got != (retention.Usage{}) {
		t.Fatalf("budget usage after close = %+v", got)
	}
}

func TestPushReclaimsExpiredAggregateCapacity(t *testing.T) {
	now := time.Unix(100, 0)
	budget, err := retention.NewBudget(retention.Limits{Packets: 4, Bytes: 10})
	if err != nil {
		t.Fatal(err)
	}
	queue, err := newQueue[string](Limits{Packets: 4, Bytes: 20}, func() time.Time { return now }, budget)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range []Item[string]{
		{Value: "expired", Size: 6, Deadline: now.Add(time.Millisecond)},
		{Value: "live", Size: 2, Deadline: now.Add(time.Second)},
	} {
		if err := queue.Push(item); err != nil {
			t.Fatal(err)
		}
	}
	now = now.Add(2 * time.Millisecond)
	if err := queue.Push(Item[string]{
		Value:    "fresh",
		Size:     4,
		Deadline: now.Add(time.Second),
	}); err != nil {
		t.Fatalf("Push() after aggregate expiry error = %v", err)
	}
	if queue.Len() != 2 || queue.Bytes() != 6 {
		t.Fatalf("queue accounting = %d packets, %d bytes", queue.Len(), queue.Bytes())
	}
	if got := budget.Usage(); got != (retention.Usage{Packets: 2, Bytes: 6}) {
		t.Fatalf("budget usage = %+v", got)
	}
	queue.Close()
	if got := budget.Usage(); got != (retention.Usage{}) {
		t.Fatalf("budget usage after close = %+v", got)
	}
}

func TestQueueTransfersAggregateRetention(t *testing.T) {
	budget, err := retention.NewBudget(retention.Limits{Packets: 1, Bytes: 10})
	if err != nil {
		t.Fatal(err)
	}
	first, err := NewWithBudget[int](Limits{Packets: 1, Bytes: 10}, budget, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	second, err := NewWithBudget[int](Limits{Packets: 1, Bytes: 10}, budget, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	if err := first.Push(Item[int]{Value: 1, Size: 6, Deadline: deadline}); err != nil {
		t.Fatal(err)
	}
	var item Item[int]
	err = first.TryPop(&item, first.Now())
	if err != nil {
		t.Fatal(err)
	}
	if err := second.Push(item); err != nil {
		t.Fatal(err)
	}
	if got := budget.Usage(); got != (retention.Usage{Packets: 1, Bytes: 6}) {
		t.Fatalf("budget usage after transfer = %+v", got)
	}
	second.Close()
	if got := budget.Usage(); got != (retention.Usage{}) {
		t.Fatalf("budget usage after close = %+v", got)
	}
}

func TestTryPopPriority(t *testing.T) {
	now := time.Unix(100, 0)
	queue, err := NewWithClock[string](Limits{Packets: 3, Bytes: 6}, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range []Item[string]{
		{Value: "normal", Size: 2, Priority: PriorityNormal, Deadline: now.Add(time.Second)},
		{Value: "expired", Size: 2, Priority: PriorityControl, Deadline: now.Add(time.Millisecond)},
		{Value: "control", Size: 2, Priority: PriorityControl, Deadline: now.Add(time.Second)},
	} {
		if err := queue.Push(item); err != nil {
			t.Fatal(err)
		}
	}
	now = now.Add(2 * time.Millisecond)
	var item Item[string]
	err = queue.TryPopPriority(PriorityControl, &item, queue.Now())
	if err != nil || item.Value != "control" {
		t.Fatalf("TryPopPriority(Control) = %q, %v", item.Value, err)
	}
	if err := queue.TryPopPriority(PriorityControl, &item, queue.Now()); !errors.Is(err, ErrEmpty) {
		t.Fatalf("empty control dequeue error = %v, want %v", err, ErrEmpty)
	}
	err = queue.TryPopPriority(PriorityNormal, &item, queue.Now())
	if err != nil || item.Value != "normal" {
		t.Fatalf("TryPopPriority(Normal) = %q, %v", item.Value, err)
	}
	if err := queue.TryPopPriority(Priority(2), &item, queue.Now()); !errors.Is(err, ErrInvalidItem) {
		t.Fatalf("invalid priority error = %v, want %v", err, ErrInvalidItem)
	}
}

func TestQueueLimits(t *testing.T) {
	now := time.Unix(100, 0)
	queue, err := NewWithClock[int](Limits{Packets: 1, Bytes: 2}, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	valid := Item[int]{
		Value:    1,
		Size:     2,
		Priority: PriorityNormal,
		Deadline: now.Add(time.Second),
	}
	if err := queue.Push(valid); err != nil {
		t.Fatal(err)
	}
	select {
	case <-queue.Ready():
	default:
		t.Fatal("Ready() did not report queued work")
	}
	if err := queue.Push(valid); !errors.Is(err, ErrFull) {
		t.Fatalf("full queue error = %v", err)
	}
	var item Item[int]
	if err := queue.TryPop(&item, queue.Now()); err != nil {
		t.Fatal(err)
	}
	if err := queue.Push(Item[int]{
		Size:     3,
		Priority: PriorityNormal,
		Deadline: now.Add(time.Second),
	}); !errors.Is(err, ErrFull) {
		t.Fatalf("byte limit error = %v", err)
	}
	if err := queue.Push(Item[int]{
		Size:     1,
		Priority: PriorityNormal,
		Deadline: now,
	}); !errors.Is(err, ErrExpired) {
		t.Fatalf("expired item error = %v", err)
	}
	if err := queue.Push(Item[int]{}); !errors.Is(err, ErrInvalidItem) {
		t.Fatalf("invalid item error = %v", err)
	}
}

func TestQueuePushBatch(t *testing.T) {
	t.Run("TransfersAcceptedPrefix", func(t *testing.T) {
		now := time.Unix(100, 0)
		queue, err := NewWithClock[int](Limits{Packets: 2, Bytes: 4}, func() time.Time { return now })
		if err != nil {
			t.Fatal(err)
		}
		items := []Item[int]{
			{Value: 1, Size: 2, Deadline: now.Add(time.Second)},
			{Value: 2, Size: 2, Deadline: now.Add(time.Second)},
			{Value: 3, Size: 2, Deadline: now.Add(time.Second)},
		}
		written, err := queue.PushBatch(items)
		if written != 2 || !errors.Is(err, ErrFull) {
			t.Fatalf("PushBatch() = %d, %v, want 2, %v", written, err, ErrFull)
		}
		for _, want := range []int{1, 2} {
			var item Item[int]
			err := queue.TryPop(&item, queue.Now())
			if err != nil {
				t.Fatal(err)
			}
			if item.Value != want {
				t.Fatalf("TryPop() = %d, want %d", item.Value, want)
			}
		}
	})

	t.Run("StopsBeforeInvalidItem", func(t *testing.T) {
		now := time.Unix(100, 0)
		queue, err := NewWithClock[int](Limits{Packets: 2, Bytes: 4}, func() time.Time { return now })
		if err != nil {
			t.Fatal(err)
		}
		items := []Item[int]{
			{Value: 1, Size: 2, Deadline: now.Add(time.Second)},
			{},
		}
		written, err := queue.PushBatch(items)
		if written != 1 || !errors.Is(err, ErrInvalidItem) {
			t.Fatalf("PushBatch() = %d, %v, want 1, %v", written, err, ErrInvalidItem)
		}
		var item Item[int]
		err = queue.TryPop(&item, queue.Now())
		if err != nil {
			t.Fatal(err)
		}
		if item.Value != 1 {
			t.Fatalf("TryPop() = %d, want 1", item.Value)
		}
	})
}

func TestPushReclaimsExpiredCapacity(t *testing.T) {
	now := time.Unix(100, 0)
	queue, err := NewWithClock[string](Limits{Packets: 2, Bytes: 4}, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range []Item[string]{
		{Value: "expired", Size: 2, Priority: PriorityNormal, Deadline: now.Add(time.Millisecond)},
		{Value: "control", Size: 2, Priority: PriorityControl, Deadline: now.Add(time.Second)},
	} {
		if err := queue.Push(item); err != nil {
			t.Fatal(err)
		}
	}
	now = now.Add(2 * time.Millisecond)
	if err := queue.Push(Item[string]{
		Value:    "fresh",
		Size:     2,
		Priority: PriorityNormal,
		Deadline: now.Add(time.Second),
	}); err != nil {
		t.Fatalf("Push() after expiry error = %v", err)
	}
	if queue.Len() != 2 || queue.Bytes() != 4 {
		t.Fatalf("queue accounting = %d packets, %d bytes", queue.Len(), queue.Bytes())
	}
	for _, want := range []string{"control", "fresh"} {
		var item Item[string]
		if err := queue.TryPop(&item, queue.Now()); err != nil {
			t.Fatal(err)
		}
		if item.Value != want {
			t.Fatalf("TryPop() = %q, want %q", item.Value, want)
		}
	}
}

func TestControlAdmissionEvictsNormal(t *testing.T) {
	queue, err := New[string](Limits{Packets: 2, Bytes: 4, ControlPreemption: true})
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for _, value := range []string{"old", "new"} {
		if err := queue.Push(Item[string]{
			Value:    value,
			Size:     2,
			Priority: PriorityNormal,
			Deadline: deadline,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := queue.Push(Item[string]{
		Value:    "control",
		Size:     2,
		Priority: PriorityControl,
		Deadline: deadline,
	}); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"control", "new"} {
		var item Item[string]
		if err := queue.TryPop(&item, queue.Now()); err != nil {
			t.Fatal(err)
		}
		if item.Value != want {
			t.Fatalf("TryPop() = %q, want %q", item.Value, want)
		}
	}
}

func TestControlAdmissionEvictsNormalForAggregateCapacity(t *testing.T) {
	budget, err := retention.NewBudget(retention.Limits{Packets: 10, Bytes: 12})
	if err != nil {
		t.Fatal(err)
	}
	queue, err := NewWithBudget[string](Limits{
		Packets:           4,
		Bytes:             12,
		ControlPreemption: true,
	}, budget, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	other, err := NewWithBudget[string](Limits{Packets: 1, Bytes: 4}, budget, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	if err := other.Push(Item[string]{Value: "other", Size: 4, Deadline: deadline}); err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{"normal-1", "normal-2", "normal-3"} {
		if err := queue.Push(Item[string]{Value: value, Size: 2, Deadline: deadline}); err != nil {
			t.Fatal(err)
		}
	}
	if err := queue.Push(Item[string]{
		Value:    "control",
		Size:     5,
		Priority: PriorityControl,
		Deadline: deadline,
	}); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"control", "normal-3"} {
		var item Item[string]
		err := queue.TryPop(&item, queue.Now())
		if err != nil {
			t.Fatal(err)
		}
		if item.Value != want {
			t.Fatalf("TryPop() = %q, want %q", item.Value, want)
		}
		item.ReleaseRetention()
	}
	if got := budget.Usage(); got != (retention.Usage{Packets: 1, Bytes: 4}) {
		t.Fatalf("budget usage = %+v", got)
	}
	other.Close()
	if got := budget.Usage(); got != (retention.Usage{}) {
		t.Fatalf("budget usage after close = %+v", got)
	}
}

func TestQueueClose(t *testing.T) {
	queue, err := New[int](Limits{Packets: 2, Bytes: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := queue.Push(Item[int]{
		Value:    1,
		Size:     1,
		Priority: PriorityNormal,
		Deadline: time.Now().Add(time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	if err := queue.Push(Item[int]{
		Value:    2,
		Size:     1,
		Priority: PriorityControl,
		Deadline: time.Now().Add(time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	queue.Close()
	if queue.Len() != 0 || queue.Bytes() != 0 {
		t.Fatalf("closed queue accounting = %d packets, %d bytes", queue.Len(), queue.Bytes())
	}
	var item Item[int]
	if err := queue.TryPop(&item, queue.Now()); !errors.Is(err, ErrClosed) {
		t.Fatalf("TryPop() error = %v, want %v", err, ErrClosed)
	}

	if err := queue.Push(Item[int]{
		Size:     1,
		Priority: PriorityNormal,
		Deadline: time.Now().Add(time.Second),
	}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Push() error = %v", err)
	}
	if err := queue.TryPopPriority(PriorityControl, &item, queue.Now()); !errors.Is(err, ErrClosed) {
		t.Fatalf("TryPopPriority() error = %v, want %v", err, ErrClosed)
	}
}

func TestQueueReleasesOwnedValues(t *testing.T) {
	now := time.Unix(100, 0)
	queue, err := NewWithClock[ownedQueueValue](Limits{
		Packets:           2,
		Bytes:             2,
		ControlPreemption: true,
	}, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	releases := 0
	deadline := now.Add(time.Second)
	for range 2 {
		if err := queue.Push(Item[ownedQueueValue]{
			Value:    ownedQueueValue{releases: &releases},
			Size:     1,
			Deadline: deadline,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := queue.Push(Item[ownedQueueValue]{
		Value:    ownedQueueValue{releases: &releases},
		Size:     1,
		Priority: PriorityControl,
		Deadline: deadline,
	}); err != nil {
		t.Fatal(err)
	}
	if releases != 1 {
		t.Fatalf("releases after preemption = %d, want 1", releases)
	}
	var item Item[ownedQueueValue]
	err = queue.TryPop(&item, queue.Now())
	if err != nil {
		t.Fatal(err)
	}
	item.Release()
	if releases != 2 {
		t.Fatalf("releases after caller release = %d, want 2", releases)
	}
	queue.Close()
	if releases != 3 {
		t.Fatalf("releases after close = %d, want 3", releases)
	}
}

func TestNewQueue(t *testing.T) {
	for _, limits := range []Limits{{}, {Packets: 1}, {Bytes: 1}} {
		if _, err := New[int](limits); !errors.Is(err, ErrInvalidLimits) {
			t.Fatalf("New(%#v) error = %v", limits, err)
		}
	}
}

func TestQueueReclaimsUnorderedDeadlines(t *testing.T) {
	now := time.Unix(100, 0)
	budget, err := retention.NewBudget(retention.Limits{Packets: 3, Bytes: 3})
	if err != nil {
		t.Fatal(err)
	}
	queue, err := NewWithBudget[ownedQueueValue](Limits{Packets: 3, Bytes: 3}, budget,
		func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	defer queue.Close()
	var releases [7]int
	push := func(index int, deadline time.Time) {
		t.Helper()
		if err := queue.Push(Item[ownedQueueValue]{
			Value:    ownedQueueValue{releases: &releases[index]},
			Size:     1,
			Deadline: deadline,
		}); err != nil {
			t.Fatal(err)
		}
	}
	start := now
	push(0, start.Add(3*time.Second))
	push(1, start.Add(time.Second))
	push(2, start.Add(2*time.Second))
	now = start.Add(time.Second)
	push(3, start.Add(4*time.Second))
	now = start.Add(2 * time.Second)
	push(4, start.Add(5*time.Second))
	var item Item[ownedQueueValue]
	if err := queue.TryPop(&item, queue.Now()); err != nil {
		t.Fatal(err)
	}
	if item.Value.releases != &releases[0] {
		t.Fatal("expiry compaction changed the oldest live value")
	}
	item.Release()
	// An older migrated deadline can be appended after newer queued work.
	push(5, start.Add(2500*time.Millisecond))
	now = start.Add(2500 * time.Millisecond)
	push(6, start.Add(6*time.Second))
	if releases != ([7]int{1, 1, 1, 0, 0, 1, 0}) {
		t.Fatalf("releases after expiry = %v", releases)
	}
	if got := budget.Usage(); got != (retention.Usage{Packets: 3, Bytes: 3}) {
		t.Fatalf("retained usage = %+v", got)
	}
	for _, index := range []int{3, 4, 6} {
		if err := queue.TryPop(&item, queue.Now()); err != nil {
			t.Fatal(err)
		}
		if item.Value.releases != &releases[index] {
			t.Fatalf("live FIFO value does not match index %d", index)
		}
		item.Release()
	}
	if releases != ([7]int{1, 1, 1, 1, 1, 1, 1}) || budget.Usage() != (retention.Usage{}) {
		t.Fatalf("final releases = %v, retained usage = %+v", releases, budget.Usage())
	}
}

func TestDequeCapacityRetention(t *testing.T) {
	t.Run("UnorderedExpiryWithConsumedPrefix", func(t *testing.T) {
		const retained = maximumRetainedDequeCapacity / 2
		const total = maximumRetainedDequeCapacity * 8
		now := time.Unix(100, 0)
		deque := deque[int]{items: make([]Item[int], 0, total)}
		for i := range total {
			deadline := now
			if i > 0 && i <= retained {
				deadline = now.Add(time.Second)
			}
			deque.push(Item[int]{Value: i, Size: 1, Deadline: deadline})
		}
		removed, bytes := deque.removeExpired(now)
		if removed != total-retained || bytes != removed {
			t.Fatalf("removed %d items and %d bytes, want %d each", removed, bytes, total-retained)
		}
		if len(deque.items) != retained || cap(deque.items) != maximumRetainedDequeCapacity || deque.head != 0 {
			t.Fatalf("retained length = %d, capacity = %d, head = %d", len(deque.items), cap(deque.items), deque.head)
		}
		for i, item := range deque.items {
			if item.Value != i+1 {
				t.Fatalf("item %d = %d, want %d", i, item.Value, i+1)
			}
		}
	})

	for _, test := range []struct {
		name   string
		empty  func(*testing.T, *deque[int])
		retain func(*testing.T, *deque[int], int)
	}{
		{
			name: "Pop",
			empty: func(t *testing.T, deque *deque[int]) {
				var item Item[int]
				for range deque.items {
					if ok := deque.pop(&item); !ok {
						t.Fatal("pop() reported an empty deque")
					}
				}
			},
			retain: func(t *testing.T, deque *deque[int], count int) {
				var item Item[int]
				for len(deque.items)-deque.head > count {
					if ok := deque.pop(&item); !ok {
						t.Fatal("pop() reported an empty deque")
					}
				}
			},
		},
		{
			name: "Expiry",
			empty: func(_ *testing.T, deque *deque[int]) {
				for index := range deque.items {
					deque.items[index].Deadline = time.Unix(100, 0)
				}
				deque.earliestDeadline = time.Unix(100, 0)
				deque.removeExpired(time.Unix(101, 0))
			},
			retain: func(_ *testing.T, deque *deque[int], count int) {
				boundary := len(deque.items) - count
				for index := range deque.items {
					deque.items[index].Deadline = time.Unix(102, 0)
					if index < boundary {
						deque.items[index].Deadline = time.Unix(100, 0)
					}
				}
				deque.earliestDeadline = time.Unix(100, 0)
				deque.removeExpired(time.Unix(101, 0))
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Run("OrdinaryBurstReused", func(t *testing.T) {
				deque := deque[int]{items: make([]Item[int], maximumRetainedDequeCapacity)}
				test.empty(t, &deque)
				if cap(deque.items) != maximumRetainedDequeCapacity || deque.head != 0 {
					t.Fatalf("empty deque capacity = %d, head = %d", cap(deque.items), deque.head)
				}
			})

			t.Run("ExceptionalBurstCapped", func(t *testing.T) {
				deque := deque[int]{items: make([]Item[int], maximumRetainedDequeCapacity+1)}
				test.empty(t, &deque)
				if len(deque.items) != 0 || cap(deque.items) != maximumRetainedDequeCapacity || deque.head != 0 {
					t.Fatalf("empty deque capacity = %d, head = %d", cap(deque.items), deque.head)
				}
				for index := range maximumRetainedDequeCapacity {
					deque.push(Item[int]{Value: index})
				}
				test.empty(t, &deque)
				if len(deque.items) != 0 || cap(deque.items) != maximumRetainedDequeCapacity || deque.head != 0 {
					t.Fatalf("reused deque capacity = %d, head = %d", cap(deque.items), deque.head)
				}
			})

			t.Run("ExceptionalBurstShrinksWhileNonempty", func(t *testing.T) {
				const retained = maximumRetainedDequeCapacity / 2
				const total = maximumRetainedDequeCapacity * 8
				deque := deque[int]{items: make([]Item[int], total)}
				for index := range deque.items {
					deque.items[index].Value = index
				}
				test.retain(t, &deque, retained)
				if len(deque.items)-deque.head != retained || cap(deque.items) != maximumRetainedDequeCapacity {
					t.Fatalf("retained deque length = %d, capacity = %d, head = %d",
						len(deque.items)-deque.head, cap(deque.items), deque.head)
				}
				if got := deque.items[deque.head].Value; got != total-retained {
					t.Fatalf("first retained value = %d, want %d", got, total-retained)
				}
			})
		})
	}
}

func TestQueueRetentionStateMachine(t *testing.T) {
	now := time.Unix(100, 0)
	budget, err := retention.NewBudget(retention.Limits{Packets: 16, Bytes: 1024})
	if err != nil {
		t.Fatal(err)
	}
	queues := make([]*Queue[int], 2)
	for index := range queues {
		queues[index], err = newQueue[int](Limits{
			Packets:           8,
			Bytes:             512,
			ControlPreemption: true,
		}, func() time.Time { return now }, budget)
		if err != nil {
			t.Fatal(err)
		}
	}
	seed := uint64(0x4d595df4d0f33173)
	next := func() uint64 {
		seed ^= seed << 13
		seed ^= seed >> 7
		seed ^= seed << 17
		return seed
	}
	held := make([]Item[int], 0, 16)
	for step := range 10_000 {
		queue := queues[next()%uint64(len(queues))]
		switch next() % 6 {
		case 0:
			size := int(next()%64 + 1)
			priority := Priority(next() % 2)
			item := Item[int]{
				Value:    step,
				Size:     size,
				Priority: priority,
				Deadline: now.Add(time.Duration(next()%20+1) * time.Millisecond),
			}
			if err := queue.Push(item); err != nil && !errors.Is(err, ErrFull) {
				t.Fatalf("Push() error = %v", err)
			}
		case 1:
			var item Item[int]
			err := queue.TryPop(&item, queue.Now())
			if err == nil {
				held = append(held, item)
			} else if !errors.Is(err, ErrEmpty) {
				t.Fatalf("TryPop() error = %v", err)
			}
		case 2:
			priority := Priority(next() % 2)
			var item Item[int]
			err := queue.TryPopPriority(priority, &item, queue.Now())
			if err == nil {
				held = append(held, item)
			} else if !errors.Is(err, ErrEmpty) {
				t.Fatalf("TryPopPriority() error = %v", err)
			}
		case 3:
			if len(held) > 0 {
				index := int(next() % uint64(len(held)))
				err := queue.Push(held[index])
				if err == nil {
					held[index] = held[len(held)-1]
					held = held[:len(held)-1]
				} else if !errors.Is(err, ErrFull) && !errors.Is(err, ErrExpired) {
					t.Fatalf("transferred Push() error = %v", err)
				}
			}
		case 4:
			if len(held) > 0 {
				index := int(next() % uint64(len(held)))
				held[index].ReleaseRetention()
				held[index] = held[len(held)-1]
				held = held[:len(held)-1]
			}
		case 5:
			now = now.Add(time.Duration(next()%5+1) * time.Millisecond)
		}
		assertQueueRetentionInvariants(t, queues, held, budget)
	}
	for index := range held {
		held[index].ReleaseRetention()
	}
	for _, queue := range queues {
		queue.Close()
	}
	if got := budget.Usage(); got != (retention.Usage{}) {
		t.Fatalf("budget usage after cleanup = %+v", got)
	}
}

func assertQueueRetentionInvariants(t *testing.T, queues []*Queue[int], held []Item[int],
	budget *retention.Budget) {
	t.Helper()
	want := retention.Usage{}
	for _, queue := range queues {
		queue.mu.Lock()
		packets := 0
		bytes := 0
		visit := func(deque *deque[int]) {
			if (deque.head == len(deque.items)) != deque.earliestDeadline.IsZero() {
				t.Fatal("expiry bound does not match deque occupancy")
			}
			for _, item := range deque.items[deque.head:] {
				if item.Deadline.Before(deque.earliestDeadline) {
					t.Fatal("expiry bound is later than a retained deadline")
				}
				if item.retention != budget || item.retentionBytes != item.Size {
					t.Fatalf("invalid queued retention: %+v", item)
				}
				packets++
				bytes += item.Size
			}
		}
		visit(&queue.normal)
		visit(&queue.control)
		if packets != queue.packets || bytes != queue.bytes {
			t.Fatalf("queue accounting = %d packets and %d bytes, want %d and %d",
				queue.packets, queue.bytes, packets, bytes)
		}
		want.Packets += queue.packets
		want.Bytes += queue.bytes
		queue.mu.Unlock()
	}
	for _, item := range held {
		if item.retention != budget || item.retentionBytes != item.Size {
			t.Fatalf("invalid held retention: %+v", item)
		}
		want.Packets++
		want.Bytes += item.Size
	}
	if got := budget.Usage(); got != want {
		t.Fatalf("budget usage = %+v, want %+v", got, want)
	}
}
