package ringbuffer

import "testing"

func TestRingBufferPushPopFIFO(t *testing.T) {
	rb := New[int](3)

	if !rb.Push(1) || !rb.Push(2) || !rb.Push(3) {
		t.Fatalf("expected pushes to succeed while under capacity")
	}

	if got := rb.Size(); got != 3 {
		t.Fatalf("Size() = %d, want 3", got)
	}

	if rb.Push(4) {
		t.Fatalf("expected push to fail when buffer is full")
	}

	for i, want := range []int{1, 2, 3} {
		got, ok := rb.Pop()
		if !ok {
			t.Fatalf("pop %d failed; expected value %d", i, want)
		}
		if got != want {
			t.Fatalf("pop %d = %d, want %d", i, got, want)
		}
	}

	if got := rb.Size(); got != 0 {
		t.Fatalf("Size() = %d after pops, want 0", got)
	}

	if _, ok := rb.Pop(); ok {
		t.Fatalf("expected pop on empty buffer to fail")
	}
}

func TestRingBufferWrapAround(t *testing.T) {
	rb := New[int](3)

	for _, v := range []int{10, 20, 30} {
		if !rb.Push(v) {
			t.Fatalf("push(%d) failed unexpectedly", v)
		}
	}

	for _, want := range []int{10, 20} {
		got, ok := rb.Pop()
		if !ok || got != want {
			t.Fatalf("Pop() = (%d, %t), want (%d, true)", got, ok, want)
		}
	}

	if !rb.Push(40) || !rb.Push(50) {
		t.Fatalf("expected pushes after wrap-around to succeed")
	}

	if rb.Push(60) {
		t.Fatalf("expected push to fail when buffer is full after wrap-around")
	}

	for i, want := range []int{30, 40, 50} {
		got, ok := rb.Pop()
		if !ok {
			t.Fatalf("pop %d failed; expected value %d", i, want)
		}
		if got != want {
			t.Fatalf("pop %d = %d, want %d", i, got, want)
		}
	}
}

func TestRingBufferZeroCapacity(t *testing.T) {
	rb := New[int](0)

	if rb.Push(1) {
		t.Fatalf("expected push to fail for zero-capacity buffer")
	}

	if got := rb.Size(); got != 0 {
		t.Fatalf("Size() = %d, want 0", got)
	}

	if _, ok := rb.Pop(); ok {
		t.Fatalf("expected pop to fail for zero-capacity buffer")
	}
}
