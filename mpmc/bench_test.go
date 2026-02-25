package mpmc

import (
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

func createBenchFile(b *testing.B) *os.File {
	b.Helper()
	path := filepath.Join(b.TempDir(), "shaq-mpmc-bench")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		b.Fatal(err)
	}
	return f
}

// BenchmarkMPMCSingleItem measures single-item write+read throughput (1P/1C).
func BenchmarkMPMCSingleItem(b *testing.B) {
	const capacity = 64 * 1024
	fileSize := MinimumFileSize[uint64](capacity)

	f := createBenchFile(b)
	defer f.Close()

	producer, err := NewProducer[uint64](f, fileSize)
	if err != nil {
		b.Fatal(err)
	}

	consumer, err := JoinConsumer[uint64](f)
	if err != nil {
		b.Fatal(err)
	}

	var wg sync.WaitGroup
	done := make(chan struct{})

	wg.Add(1)
	go func() {
		defer wg.Done()
		defer consumer.Close()
		runtime.LockOSThread()
		for {
			select {
			case <-done:
				return
			default:
				consumer.TryRead()
			}
		}
	}()

	runtime.LockOSThread()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		for !producer.TryWrite(uint64(i)) {
			runtime.Gosched()
		}
	}

	b.StopTimer()
	close(done)
	producer.Close()
	wg.Wait()
}

// BenchmarkMPMCBatch measures batched write+read throughput (1P/1C, batch=1024).
func BenchmarkMPMCBatch(b *testing.B) {
	const capacity = 64 * 1024
	const batchSize = 1024
	fileSize := MinimumFileSize[uint64](capacity)

	f := createBenchFile(b)
	defer f.Close()

	producer, err := NewProducer[uint64](f, fileSize)
	if err != nil {
		b.Fatal(err)
	}

	consumer, err := JoinConsumer[uint64](f)
	if err != nil {
		b.Fatal(err)
	}

	var wg sync.WaitGroup
	done := make(chan struct{})

	wg.Add(1)
	go func() {
		defer wg.Done()
		defer consumer.Close()
		runtime.LockOSThread()
		for {
			select {
			case <-done:
				return
			default:
				batch := consumer.TryReadBatch(batchSize)
				if batch != nil {
					batch.Release()
				}
			}
		}
	}()

	runtime.LockOSThread()
	b.ResetTimer()

	remaining := b.N
	for remaining > 0 {
		n := batchSize
		if n > remaining {
			n = remaining
		}
		batch := producer.ReserveBatch(n)
		if batch == nil {
			runtime.Gosched()
			continue
		}
		for i := 0; i < batch.Len(); i++ {
			*batch.At(i) = uint64(i)
		}
		batch.Publish()
		remaining -= n
	}

	b.StopTimer()
	close(done)
	producer.Close()
	wg.Wait()
}

// BenchmarkMPMCMultiProducer measures throughput with 4 producers and 4 consumers.
func BenchmarkMPMCMultiProducer(b *testing.B) {
	const capacity = 64 * 1024
	const numProducers = 4
	const numConsumers = 4
	fileSize := MinimumFileSize[uint64](capacity)

	f := createBenchFile(b)
	defer f.Close()

	producer0, err := NewProducer[uint64](f, fileSize)
	if err != nil {
		b.Fatal(err)
	}

	var wg sync.WaitGroup
	var stop atomic.Bool

	// Launch consumers.
	for i := 0; i < numConsumers; i++ {
		c, err := JoinConsumer[uint64](f)
		if err != nil {
			b.Fatal(err)
		}
		wg.Add(1)
		go func(c *Consumer[uint64]) {
			defer wg.Done()
			defer c.Close()
			runtime.LockOSThread()
			for !stop.Load() {
				c.TryRead()
			}
		}(c)
	}

	// Create producers.
	producers := make([]*Producer[uint64], numProducers)
	producers[0] = producer0
	for i := 1; i < numProducers; i++ {
		p, err := JoinProducer[uint64](f)
		if err != nil {
			b.Fatal(err)
		}
		producers[i] = p
	}

	var produced atomic.Int64
	target := int64(b.N)

	b.ResetTimer()

	for _, p := range producers {
		wg.Add(1)
		go func(p *Producer[uint64]) {
			defer wg.Done()
			defer p.Close()
			runtime.LockOSThread()
			for {
				if produced.Load() >= target {
					return
				}
				if p.TryWrite(42) {
					produced.Add(1)
				} else {
					runtime.Gosched()
				}
			}
		}(p)
	}

	// Wait for all items to be produced.
	for produced.Load() < target {
		runtime.Gosched()
	}

	b.StopTimer()
	stop.Store(true)
	wg.Wait()
}

// BenchmarkMPMCLargeItem measures throughput with 512-byte items.
type Item512 struct {
	Data [512]byte
}

func BenchmarkMPMCLargeItem(b *testing.B) {
	const capacity = 64 * 1024
	fileSize := MinimumFileSize[Item512](capacity)

	f := createBenchFile(b)
	defer f.Close()

	producer, err := NewProducer[Item512](f, fileSize)
	if err != nil {
		b.Fatal(err)
	}

	consumer, err := JoinConsumer[Item512](f)
	if err != nil {
		b.Fatal(err)
	}

	var wg sync.WaitGroup
	done := make(chan struct{})

	wg.Add(1)
	go func() {
		defer wg.Done()
		defer consumer.Close()
		runtime.LockOSThread()
		for {
			select {
			case <-done:
				return
			default:
				consumer.TryRead()
			}
		}
	}()

	item := Item512{}
	runtime.LockOSThread()
	b.SetBytes(512)
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		for !producer.TryWrite(item) {
			runtime.Gosched()
		}
	}

	b.StopTimer()
	close(done)
	producer.Close()
	wg.Wait()
}
