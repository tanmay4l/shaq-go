package spsc

import (
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
)

func createTempFile(t *testing.T) *os.File {
	t.Helper()
	path := filepath.Join(t.TempDir(), "shaq-test")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestSPSCBasic(t *testing.T) {
	const capacity = 1024
	fileSize := MinimumFileSize[uint64](capacity)

	f := createTempFile(t)
	defer f.Close()

	producer, err := NewProducer[uint64](f, fileSize)
	if err != nil {
		t.Fatal("NewProducer:", err)
	}
	defer producer.Close()

	consumer, err := JoinConsumer[uint64](f)
	if err != nil {
		t.Fatal("JoinConsumer:", err)
	}
	defer consumer.Close()

	if producer.Capacity() != capacity {
		t.Fatalf("producer capacity = %d, want %d", producer.Capacity(), capacity)
	}
	if consumer.Capacity() != capacity {
		t.Fatalf("consumer capacity = %d, want %d", consumer.Capacity(), capacity)
	}

	// Write one item.
	slot := producer.Reserve()
	if slot == nil {
		t.Fatal("Reserve returned nil")
	}
	*slot = 42

	// Not committed yet — consumer should see nothing.
	consumer.Sync()
	if _, ok := consumer.TryRead(); ok {
		t.Fatal("consumer read before commit")
	}

	// Commit and sync consumer.
	producer.Commit()
	consumer.Sync()

	val, ok := consumer.TryRead()
	if !ok {
		t.Fatal("consumer TryRead failed after commit+sync")
	}
	if val != 42 {
		t.Fatalf("got %d, want 42", val)
	}

	// No more items.
	if _, ok := consumer.TryRead(); ok {
		t.Fatal("consumer read extra item")
	}

	consumer.Finalize()
	producer.Sync()
}

func TestSPSCCapacityFull(t *testing.T) {
	const capacity = 1024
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
		slot := producer.Reserve()
		if slot == nil {
			t.Fatalf("Reserve returned nil at i=%d", i)
		}
		*slot = uint64(i)
	}

	// Should be full now.
	if slot := producer.Reserve(); slot != nil {
		t.Fatal("Reserve succeeded on full queue")
	}

	producer.Commit()
	consumer.Sync()

	// Read all items.
	for i := 0; i < capacity; i++ {
		val, ok := consumer.TryRead()
		if !ok {
			t.Fatalf("TryRead failed at i=%d", i)
		}
		if val != uint64(i) {
			t.Fatalf("got %d, want %d", val, i)
		}
	}

	// Empty now.
	if _, ok := consumer.TryRead(); ok {
		t.Fatal("consumer read from empty queue")
	}

	consumer.Finalize()
	producer.Sync()

	// Should be able to reserve again after finalize+sync.
	slot := producer.Reserve()
	if slot == nil {
		t.Fatal("Reserve returned nil after finalize+sync")
	}
	*slot = 999
	producer.Commit()
	consumer.Sync()

	val, ok := consumer.TryRead()
	if !ok || val != 999 {
		t.Fatalf("after re-reserve: got (%d, %v), want (999, true)", val, ok)
	}
	consumer.Finalize()
}

func TestSPSCWrapAround(t *testing.T) {
	const capacity = 64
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

	// Write and read more than 2x capacity to test wrap-around.
	total := capacity * 3
	for i := 0; i < total; i++ {
		// Sync to see freed slots.
		producer.Sync()
		slot := producer.Reserve()
		if slot == nil {
			t.Fatalf("Reserve returned nil at i=%d", i)
		}
		*slot = uint64(i)
		producer.Commit()

		consumer.Sync()
		val, ok := consumer.TryRead()
		if !ok {
			t.Fatalf("TryRead failed at i=%d", i)
		}
		if val != uint64(i) {
			t.Fatalf("got %d, want %d", val, i)
		}
		consumer.Finalize()
	}
}

func TestSPSCTryWrite(t *testing.T) {
	const capacity = 128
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

	if !producer.TryWrite(100) {
		t.Fatal("TryWrite failed")
	}

	consumer.Sync()
	val, ok := consumer.TryRead()
	if !ok || val != 100 {
		t.Fatalf("got (%d, %v), want (100, true)", val, ok)
	}
	consumer.Finalize()
}

func TestSPSCConcurrent(t *testing.T) {
	const capacity = 4096
	const numItems = 100000
	fileSize := MinimumFileSize[uint64](capacity)

	f := createTempFile(t)
	defer f.Close()

	producer, err := NewProducer[uint64](f, fileSize)
	if err != nil {
		t.Fatal(err)
	}

	consumer, err := JoinConsumer[uint64](f)
	if err != nil {
		t.Fatal(err)
	}

	var produced atomic.Uint64
	var consumed atomic.Uint64

	var wg sync.WaitGroup
	wg.Add(2)

	// Producer goroutine.
	go func() {
		defer wg.Done()
		defer producer.Close()
		for i := uint64(0); i < numItems; i++ {
			for {
				producer.Sync()
				slot := producer.Reserve()
				if slot != nil {
					*slot = i
					producer.Commit()
					produced.Add(1)
					break
				}
			}
		}
	}()

	// Consumer goroutine.
	go func() {
		defer wg.Done()
		defer consumer.Close()
		for i := uint64(0); i < numItems; i++ {
			for {
				consumer.Sync()
				val, ok := consumer.TryRead()
				if ok {
					if val != i {
						t.Errorf("consumer got %d, want %d", val, i)
						return
					}
					consumer.Finalize()
					consumed.Add(1)
					break
				}
			}
		}
	}()

	wg.Wait()

	if p := produced.Load(); p != numItems {
		t.Errorf("produced = %d, want %d", p, numItems)
	}
	if c := consumed.Load(); c != numItems {
		t.Errorf("consumed = %d, want %d", c, numItems)
	}
}
