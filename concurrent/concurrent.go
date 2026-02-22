package concurrent

import (
	"sync"

	"github.com/alexstrive/ringbuffer"
)

type ConcurrentRing[T any] struct {
	mu sync.Mutex
	rb *ringbuffer.RingBuffer[T]
}

func New[T any](capacity int) *ConcurrentRing[T] {
	return &ConcurrentRing[T]{
		rb: ringbuffer.New[T](capacity),
	}
}

func (c *ConcurrentRing[T]) Push(v T) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rb.Push(v)
}

func (c *ConcurrentRing[T]) Pop() (T, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rb.Pop()
}
