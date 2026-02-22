package concurrent

import (
	"runtime"
	"testing"
	"time"
)

func TestConcurrentRingPushPopFIFO(t *testing.T) {
	rb := New[int](3)

	if !rb.Push(1) || !rb.Push(2) || !rb.Push(3) {
		t.Fatalf("expected initial pushes to succeed")
	}

	if rb.Push(4) {
		t.Fatalf("expected push to fail when full")
	}

	for i, want := range []int{1, 2, 3} {
		got, ok := rb.Pop()
		if !ok {
			t.Fatalf("pop %d failed; expected %d", i, want)
		}
		if got != want {
			t.Fatalf("pop %d = %d, want %d", i, got, want)
		}
	}

	if _, ok := rb.Pop(); ok {
		t.Fatalf("expected pop to fail when empty")
	}
}

func TestConcurrentRingZeroCapacity(t *testing.T) {
	rb := New[int](0)

	if rb.Push(1) {
		t.Fatalf("expected push to fail for zero-capacity ring")
	}

	if _, ok := rb.Pop(); ok {
		t.Fatalf("expected pop to fail for zero-capacity ring")
	}
}

func TestConcurrentRingConcurrentTransfer(t *testing.T) {
	const (
		total    = 2000
		capacity = 32
	)

	rb := New[int](capacity)
	poppedCh := make(chan []int, 1)
	done := make(chan struct{}, 2)

	go func() {
		for i := 0; i < total; i++ {
			for !rb.Push(i) {
				runtime.Gosched()
			}
		}
		done <- struct{}{}
	}()

	go func() {
		out := make([]int, 0, total)
		for len(out) < total {
			v, ok := rb.Pop()
			if !ok {
				runtime.Gosched()
				continue
			}
			out = append(out, v)
		}
		poppedCh <- out
		done <- struct{}{}
	}()

	timeout := time.After(5 * time.Second)

	for i := 0; i < 2; i++ {
		select {
		case <-done:
		case <-timeout:
			t.Fatal("concurrent push/pop timed out")
		}
	}

	var popped []int
	select {
	case popped = <-poppedCh:
	case <-timeout:
		t.Fatal("did not receive popped values before timeout")
	}

	if len(popped) != total {
		t.Fatalf("popped len = %d, want %d", len(popped), total)
	}

	for i, got := range popped {
		if got != i {
			t.Fatalf("popped[%d] = %d, want %d", i, got, i)
		}
	}

	if _, ok := rb.Pop(); ok {
		t.Fatalf("expected ring to be empty after transfer")
	}
}
