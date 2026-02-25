package mpmc

import (
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
)

func createTempFile(t *testing.T) *os.File {
	t.Helper()
	path := filepath.Join(t.TempDir(), "shaq-mpmc-test")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestMPMCBasic(t *testing.T) {
	const capacity = 512
	fileSize := MinimumFileSize[uint64](capacity)

	f := createTempFile(t)
	defer f.Close()

	producer, err := NewProducer[uint64](f, fileSize)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	consumer, err := JoinConsumer[uint64](f)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()

	// Fill to capacity.
	for i := 0; i < capacity; i++ {
		if !producer.TryWrite(uint64(i)) {
			t.Fatalf("TryWrite failed at i=%d", i)
		}
	}

	// Should be full.
	if producer.TryWrite(999) {
		t.Fatal("TryWrite succeeded on full queue")
	}

	// Read all.
	for i := 0; i < capacity; i++ {
		val, ok := consumer.TryRead()
		if !ok {
			t.Fatalf("TryRead failed at i=%d", i)
		}
		if val != uint64(i) {
			t.Fatalf("got %d, want %d", val, i)
		}
	}

	// Should be empty.
	if _, ok := consumer.TryRead(); ok {
		t.Fatal("TryRead succeeded on empty queue")
	}
}

func TestMPMCGuards(t *testing.T) {
	const capacity = 512
	fileSize := MinimumFileSize[uint64](capacity)

	f := createTempFile(t)
	defer f.Close()

	producer, err := NewProducer[uint64](f, fileSize)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	consumer, err := JoinConsumer[uint64](f)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()

	// Write via guard.
	g := producer.Reserve()
	if g == nil {
		t.Fatal("Reserve returned nil")
	}
	*g.Ptr() = 42
	g.Publish()

	// Read via guard.
	rg := consumer.TryReadPtr()
	if rg == nil {
		t.Fatal("TryReadPtr returned nil")
	}
	if *rg.Ptr() != 42 {
		t.Fatalf("got %d, want 42", *rg.Ptr())
	}
	rg.Release()
}

func TestMPMCBatch(t *testing.T) {
	const capacity = 512
	fileSize := MinimumFileSize[uint64](capacity)

	f := createTempFile(t)
	defer f.Close()

	producer, err := NewProducer[uint64](f, fileSize)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	consumer, err := JoinConsumer[uint64](f)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()

	// Write batch of 4.
	wb := producer.ReserveBatch(4)
	if wb == nil {
		t.Fatal("ReserveBatch returned nil")
	}
	if wb.Len() != 4 {
		t.Fatalf("WriteBatch.Len() = %d, want 4", wb.Len())
	}
	for i := 0; i < wb.Len(); i++ {
		*wb.At(i) = uint64(i)
	}
	wb.Publish()

	// Read batch of 4.
	rb := consumer.TryReadBatch(4)
	if rb == nil {
		t.Fatal("TryReadBatch returned nil")
	}
	if rb.Len() != 4 {
		t.Fatalf("ReadBatch.Len() = %d, want 4", rb.Len())
	}
	for i := 0; i < rb.Len(); i++ {
		if *rb.At(i) != uint64(i) {
			t.Fatalf("ReadBatch.At(%d) = %d, want %d", i, *rb.At(i), i)
		}
	}
	rb.Release()
}

func TestMPMCBatchEdgeCases(t *testing.T) {
	const capacity = 512
	fileSize := MinimumFileSize[uint64](capacity)

	f := createTempFile(t)
	defer f.Close()

	producer, err := NewProducer[uint64](f, fileSize)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	consumer, err := JoinConsumer[uint64](f)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()

	// Zero count should return nil.
	if wb := producer.ReserveBatch(0); wb != nil {
		t.Fatal("ReserveBatch(0) should return nil")
	}

	// Over-capacity should return nil.
	if wb := producer.ReserveBatch(capacity + 1); wb != nil {
		t.Fatal("ReserveBatch(capacity+1) should return nil")
	}

	// Write exactly 4, try to read up to 5 — should get 4.
	for i := 0; i < 4; i++ {
		if !producer.TryWrite(uint64(i)) {
			t.Fatalf("TryWrite failed at i=%d", i)
		}
	}

	rb := consumer.TryReadBatch(5)
	if rb == nil {
		t.Fatal("TryReadBatch returned nil")
	}
	if rb.Len() != 4 {
		t.Fatalf("ReadBatch.Len() = %d, want 4", rb.Len())
	}
	for i := 0; i < rb.Len(); i++ {
		if *rb.At(i) != uint64(i) {
			t.Fatalf("got %d, want %d", *rb.At(i), i)
		}
	}
	rb.Release()
}

func TestMPMCMultiProducerConsumer(t *testing.T) {
	const capacity = 512
	fileSize := MinimumFileSize[uint64](capacity)

	f := createTempFile(t)
	defer f.Close()

	producer1, err := NewProducer[uint64](f, fileSize)
	if err != nil {
		t.Fatal(err)
	}
	defer producer1.Close()

	producer2, err := JoinProducer[uint64](f)
	if err != nil {
		t.Fatal(err)
	}
	defer producer2.Close()

	consumer1, err := JoinConsumer[uint64](f)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer1.Close()

	consumer2, err := JoinConsumer[uint64](f)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer2.Close()

	// Each producer writes half.
	for i := 0; i < capacity/2; i++ {
		if !producer1.TryWrite(uint64(i * 2)) {
			t.Fatalf("producer1.TryWrite failed at i=%d", i)
		}
		if !producer2.TryWrite(uint64(i*2 + 1)) {
			t.Fatalf("producer2.TryWrite failed at i=%d", i)
		}
	}

	// Both consumers read.
	var values []uint64
	for len(values) < capacity {
		progressed := false
		if val, ok := consumer1.TryRead(); ok {
			values = append(values, val)
			progressed = true
		}
		if val, ok := consumer2.TryRead(); ok {
			values = append(values, val)
			progressed = true
		}
		if !progressed {
			break
		}
	}

	if len(values) != capacity {
		t.Fatalf("read %d items, want %d", len(values), capacity)
	}

	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	for i, v := range values {
		if v != uint64(i) {
			t.Fatalf("values[%d] = %d, want %d", i, v, i)
		}
	}
}

func TestMPMCConcurrentStress(t *testing.T) {
	const capacity = 4096
	const numProducers = 4
	const numConsumers = 4
	const itemsPerProducer = 10000

	fileSize := MinimumFileSize[uint64](capacity)

	f := createTempFile(t)
	defer f.Close()

	producer0, err := NewProducer[uint64](f, fileSize)
	if err != nil {
		t.Fatal(err)
	}

	consumer0, err := JoinConsumer[uint64](f)
	if err != nil {
		t.Fatal(err)
	}

	// Create additional producers and consumers by joining.
	producers := make([]*Producer[uint64], numProducers)
	consumers := make([]*Consumer[uint64], numConsumers)
	producers[0] = producer0
	consumers[0] = consumer0

	for i := 1; i < numProducers; i++ {
		p, err := JoinProducer[uint64](f)
		if err != nil {
			t.Fatal(err)
		}
		producers[i] = p
	}
	for i := 1; i < numConsumers; i++ {
		c, err := JoinConsumer[uint64](f)
		if err != nil {
			t.Fatal(err)
		}
		consumers[i] = c
	}

	var totalConsumed atomic.Int64
	totalExpected := int64(numProducers * itemsPerProducer)

	var wg sync.WaitGroup

	// Launch producers.
	for pi := 0; pi < numProducers; pi++ {
		wg.Add(1)
		go func(p *Producer[uint64], id int) {
			defer wg.Done()
			defer p.Close()
			for i := 0; i < itemsPerProducer; i++ {
				val := uint64(id*itemsPerProducer + i)
				for !p.TryWrite(val) {
					runtime.Gosched()
				}
			}
		}(producers[pi], pi)
	}

	// Launch consumers.
	for ci := 0; ci < numConsumers; ci++ {
		wg.Add(1)
		go func(c *Consumer[uint64]) {
			defer wg.Done()
			defer c.Close()
			for {
				if totalConsumed.Load() >= totalExpected {
					return
				}
				if _, ok := c.TryRead(); ok {
					totalConsumed.Add(1)
				} else {
					runtime.Gosched()
				}
			}
		}(consumers[ci])
	}

	wg.Wait()

	if got := totalConsumed.Load(); got != totalExpected {
		t.Fatalf("consumed %d, want %d", got, totalExpected)
	}
}
