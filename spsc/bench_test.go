package spsc

import (
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
)

func createBenchFile(b *testing.B) *os.File {
	b.Helper()
	path := filepath.Join(b.TempDir(), "shaq-bench")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		b.Fatal(err)
	}
	return f
}

// BenchmarkSPSCSingleItem measures single-item write+read throughput.
func BenchmarkSPSCSingleItem(b *testing.B) {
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

	// Consumer goroutine.
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer consumer.Close()
		runtime.LockOSThread()
		for {
			select {
			case <-done:
				// Drain remaining items.
				consumer.Sync()
				for {
					if _, ok := consumer.TryRead(); !ok {
						break
					}
				}
				consumer.Finalize()
				return
			default:
				consumer.Sync()
				for i := 0; i < 1024; i++ {
					if _, ok := consumer.TryRead(); !ok {
						break
					}
				}
				consumer.Finalize()
			}
		}
	}()

	runtime.LockOSThread()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		for {
			producer.Sync()
			slot := producer.Reserve()
			if slot != nil {
				*slot = uint64(i)
				producer.Commit()
				break
			}
		}
	}

	b.StopTimer()
	close(done)
	producer.Close()
	wg.Wait()
}

// BenchmarkSPSCBatch measures batched write+read throughput (1024 items per batch).
func BenchmarkSPSCBatch(b *testing.B) {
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

	// Consumer goroutine.
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer consumer.Close()
		runtime.LockOSThread()
		for {
			select {
			case <-done:
				consumer.Sync()
				for {
					if _, ok := consumer.TryRead(); !ok {
						break
					}
				}
				consumer.Finalize()
				return
			default:
				consumer.Sync()
				for i := 0; i < batchSize; i++ {
					if _, ok := consumer.TryRead(); !ok {
						break
					}
				}
				consumer.Finalize()
			}
		}
	}()

	runtime.LockOSThread()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		producer.Sync()
		slot := producer.Reserve()
		if slot != nil {
			*slot = uint64(i)
			// Only commit every batchSize items.
			if (i+1)%batchSize == 0 || i == b.N-1 {
				producer.Commit()
			}
		} else {
			// Queue full — commit what we have and retry.
			producer.Commit()
			i-- // retry this iteration
		}
	}
	producer.Commit() // final commit

	b.StopTimer()
	close(done)
	wg.Wait()
}

// BenchmarkSPSCLargeItem measures throughput with 512-byte items.
type Item512 struct {
	Data [512]byte
}

func BenchmarkSPSCLargeItem(b *testing.B) {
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
				consumer.Sync()
				for {
					if _, ok := consumer.TryRead(); !ok {
						break
					}
				}
				consumer.Finalize()
				return
			default:
				consumer.Sync()
				for i := 0; i < 1024; i++ {
					if _, ok := consumer.TryRead(); !ok {
						break
					}
				}
				consumer.Finalize()
			}
		}
	}()

	item := Item512{}
	runtime.LockOSThread()
	b.SetBytes(512)
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		for {
			producer.Sync()
			slot := producer.Reserve()
			if slot != nil {
				*slot = item
				producer.Commit()
				break
			}
		}
	}

	b.StopTimer()
	close(done)
	producer.Close()
	wg.Wait()
}
