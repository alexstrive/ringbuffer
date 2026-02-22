package ringbuffer

type RingBuffer[T any] struct {
	buf      []T
	head     int
	tail     int
	size     int
	capacity int
}

func New[T any](capacity int) *RingBuffer[T] {
	return &RingBuffer[T]{
		buf:      make([]T, capacity),
		capacity: capacity,
	}
}

func (r *RingBuffer[T]) Push(v T) bool {
	if r.size == r.capacity {
		return false
	}

	r.buf[r.tail] = v
	r.tail = (r.tail + 1) % r.capacity
	r.size++
	return true
}

func (r *RingBuffer[T]) Pop() (T, bool) {
	var zero T
	if r.size == 0 {
		return zero, false
	}

	v := r.buf[r.head]
	r.head = (r.head + 1) % r.capacity
	r.size--
	return v, true
}

func (r *RingBuffer[T]) Size() int {
	return r.size
}
