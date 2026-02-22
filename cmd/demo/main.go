package main

import (
	"fmt"

	"github.com/alexstrive/ringbuffer"
)

func main() {
	rb := ringbuffer.New[string](2)
	rb.Push("hello")
	rb.Push("world")

	for rb.Size() > 0 {
		v, _ := rb.Pop()
		fmt.Println(v)
	}
}
