package ringbuffer

import (
	"strconv"
	"testing"
)

var benchmarkIntSink int

func BenchmarkRingBufferPush(b *testing.B) {
	for _, capacity := range []int{64, 1024} {
		b.Run("cap="+strconv.Itoa(capacity), func(b *testing.B) {
			rb := New[int](capacity)
			size := 0

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if size == capacity {
					b.StopTimer()
					_, ok := rb.Pop()
					if !ok {
						b.Fatal("expected pop to succeed while making room")
					}
					size--
					b.StartTimer()
				}

				if !rb.Push(i) {
					b.Fatal("push failed unexpectedly")
				}
				size++
			}
		})
	}
}

func BenchmarkRingBufferPop(b *testing.B) {
	for _, capacity := range []int{64, 1024} {
		b.Run("cap="+strconv.Itoa(capacity), func(b *testing.B) {
			rb := New[int](capacity)
			for i := 0; i < capacity; i++ {
				if !rb.Push(i) {
					b.Fatal("failed to prefill ring buffer")
				}
			}
			size := capacity

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				v, ok := rb.Pop()
				if !ok {
					b.Fatal("pop failed unexpectedly")
				}
				benchmarkIntSink = v
				size--

				if size == 0 {
					b.StopTimer()
					for j := 0; j < capacity; j++ {
						if !rb.Push(j) {
							b.Fatal("failed to refill ring buffer")
						}
					}
					size = capacity
					b.StartTimer()
				}
			}
		})
	}
}

func BenchmarkRingBufferPushPop(b *testing.B) {
	for _, capacity := range []int{1, 64, 1024} {
		b.Run("cap="+strconv.Itoa(capacity), func(b *testing.B) {
			rb := New[int](capacity)

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if !rb.Push(i) {
					b.Fatal("push failed unexpectedly")
				}
				v, ok := rb.Pop()
				if !ok {
					b.Fatal("pop failed unexpectedly")
				}
				benchmarkIntSink = v
			}
		})
	}
}
