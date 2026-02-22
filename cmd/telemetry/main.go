package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alexstrive/ringbuffer/concurrent"
)

type TelemetryEvent struct {
	TraceID   string
	Service   string
	Host      string
	Env       string
	Metric    string
	Unit      string
	Value     float64
	Timestamp time.Time
}

type Stats struct {
	generated       uint64
	enqueued        uint64
	droppedQueue    uint64
	flushed         uint64
	flushFailures   uint64
	retryAttempts   uint64
	batchesWritten  uint64
	batchesRejected uint64
}

type Sink interface {
	WriteBatch(ctx context.Context, batch []TelemetryEvent) error
}

type SimulatedHTTPSink struct {
	failEvery int
	calls     int
}

func (s *SimulatedHTTPSink) WriteBatch(ctx context.Context, batch []TelemetryEvent) error {
	s.calls++

	select {
	case <-time.After(15 * time.Millisecond):
	case <-ctx.Done():
		return ctx.Err()
	}

	if s.failEvery > 0 && s.calls%s.failEvery == 0 {
		return errors.New("remote write failed: 503 Service Unavailable")
	}

	first := batch[0]
	last := batch[len(batch)-1]
	fmt.Printf("sink accepted batch size=%d service=%s..%s ts=%s..%s\n",
		len(batch),
		first.Service,
		last.Service,
		first.Timestamp.Format(time.RFC3339Nano),
		last.Timestamp.Format(time.RFC3339Nano),
	)
	return nil
}

func main() {
	queueCapacity := flag.Int("queue-capacity", 1024, "max buffered telemetry events")
	producerCount := flag.Int("producers", 4, "number of telemetry producers")
	runFor := flag.Duration("run-for", 4*time.Second, "how long to run the simulation")
	batchSize := flag.Int("batch-size", 64, "max events per sink write")
	flushEvery := flag.Duration("flush-every", 200*time.Millisecond, "flush interval")
	eventEvery := flag.Duration("event-every", 12*time.Millisecond, "per-producer event generation interval")
	failEvery := flag.Int("sink-fail-every", 7, "simulate sink failure on every Nth batch (0 disables)")
	flag.Parse()

	queue := concurrent.New[TelemetryEvent](*queueCapacity)
	sink := &SimulatedHTTPSink{failEvery: *failEvery}
	stats := &Stats{}

	ctx, cancel := context.WithTimeout(context.Background(), *runFor)
	defer cancel()

	var depth int64
	var wg sync.WaitGroup

	for id := 0; id < *producerCount; id++ {
		wg.Add(1)
		go producer(ctx, id, *eventEvery, queue, stats, &depth, &wg)
	}

	wg.Add(1)
	go flusher(ctx, queue, sink, *batchSize, *flushEvery, stats, &depth, &wg)

	<-ctx.Done()
	wg.Wait()

	printSummary(stats, depth)
}

func producer(
	ctx context.Context,
	id int,
	every time.Duration,
	queue *concurrent.ConcurrentRing[TelemetryEvent],
	stats *Stats,
	depth *int64,
	wg *sync.WaitGroup,
) {
	defer wg.Done()

	services := []string{"api", "payments", "worker", "scheduler"}
	metrics := []string{"request.count", "error.count", "latency.ms", "queue.depth"}
	envs := []string{"prod", "staging"}
	rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(id*17)))
	ticker := time.NewTicker(every)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			evt := TelemetryEvent{
				TraceID:   fmt.Sprintf("trace-%d-%d", id, rng.Int63()),
				Service:   services[rng.Intn(len(services))],
				Host:      fmt.Sprintf("node-%02d", id),
				Env:       envs[rng.Intn(len(envs))],
				Metric:    metrics[rng.Intn(len(metrics))],
				Unit:      "count",
				Value:     rng.Float64() * 100,
				Timestamp: time.Now().UTC(),
			}

			atomic.AddUint64(&stats.generated, 1)
			if queue.Push(evt) {
				atomic.AddUint64(&stats.enqueued, 1)
				atomic.AddInt64(depth, 1)
				continue
			}

			atomic.AddUint64(&stats.droppedQueue, 1)
		}
	}
}

func flusher(
	ctx context.Context,
	queue *concurrent.ConcurrentRing[TelemetryEvent],
	sink Sink,
	batchSize int,
	flushEvery time.Duration,
	stats *Stats,
	depth *int64,
	wg *sync.WaitGroup,
) {
	defer wg.Done()

	ticker := time.NewTicker(flushEvery)
	defer ticker.Stop()

	flushAll := func(flushCtx context.Context) {
		for {
			batch := popBatch(queue, batchSize, depth)
			if len(batch) == 0 {
				return
			}
			if err := writeWithRetry(flushCtx, sink, batch, 3, 50*time.Millisecond, stats); err != nil {
				atomic.AddUint64(&stats.batchesRejected, 1)
				return
			}
			atomic.AddUint64(&stats.flushed, uint64(len(batch)))
			atomic.AddUint64(&stats.batchesWritten, 1)
		}
	}

	for {
		select {
		case <-ctx.Done():
			drainCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			flushAll(drainCtx)
			cancel()
			return
		case <-ticker.C:
			flushAll(ctx)
		}
	}
}

func popBatch(
	queue *concurrent.ConcurrentRing[TelemetryEvent],
	max int,
	depth *int64,
) []TelemetryEvent {
	if max <= 0 {
		max = 1
	}

	batch := make([]TelemetryEvent, 0, max)
	for len(batch) < max {
		evt, ok := queue.Pop()
		if !ok {
			break
		}
		batch = append(batch, evt)
		atomic.AddInt64(depth, -1)
	}
	return batch
}

func writeWithRetry(
	ctx context.Context,
	sink Sink,
	batch []TelemetryEvent,
	maxAttempts int,
	baseBackoff time.Duration,
	stats *Stats,
) error {
	if maxAttempts < 1 {
		maxAttempts = 1
	}

	var err error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		err = sink.WriteBatch(ctx, batch)
		if err == nil {
			return nil
		}
		atomic.AddUint64(&stats.flushFailures, 1)

		if attempt == maxAttempts {
			break
		}
		atomic.AddUint64(&stats.retryAttempts, 1)

		backoff := baseBackoff * time.Duration(attempt)
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return err
}

func printSummary(stats *Stats, depth int64) {
	fmt.Println("--- telemetry pipeline summary ---")
	fmt.Printf("generated=%d\n", atomic.LoadUint64(&stats.generated))
	fmt.Printf("enqueued=%d\n", atomic.LoadUint64(&stats.enqueued))
	fmt.Printf("dropped_queue_full=%d\n", atomic.LoadUint64(&stats.droppedQueue))
	fmt.Printf("flushed=%d\n", atomic.LoadUint64(&stats.flushed))
	fmt.Printf("flush_failures=%d\n", atomic.LoadUint64(&stats.flushFailures))
	fmt.Printf("retry_attempts=%d\n", atomic.LoadUint64(&stats.retryAttempts))
	fmt.Printf("batches_written=%d\n", atomic.LoadUint64(&stats.batchesWritten))
	fmt.Printf("batches_rejected=%d\n", atomic.LoadUint64(&stats.batchesRejected))
	fmt.Printf("remaining_queue_depth=%d\n", atomic.LoadInt64(&depth))
}
