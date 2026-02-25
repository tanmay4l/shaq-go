package main

import (
	"fmt"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"github.com/tanmay4l/shaq-go/mpmc"
	"github.com/tanmay4l/shaq-go/spsc"
)

type Item struct {
	Data [512]byte
}

const (
	queueCapacity = 1024 * 64
	syncCadence   = 1024
	itemSize      = unsafe.Sizeof(Item{})
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, "Usage: %s [-v] <spsc|mpmc> [producers] [consumers]\n", os.Args[0])
		os.Exit(1)
	}

	verbose := false
	args := os.Args[1:]
	if len(args) > 0 && (args[0] == "-v" || args[0] == "--verbose") {
		verbose = true
		args = args[1:]
	}

	if len(args) == 0 {
		fmt.Fprintf(os.Stderr, "Missing mode: spsc or mpmc\n")
		os.Exit(1)
	}

	mode := args[0]
	switch mode {
	case "spsc":
		runSPSC(verbose)
	case "mpmc":
		numP, numC := 2, 2
		if len(args) > 1 {
			numP, _ = strconv.Atoi(args[1])
		}
		if len(args) > 2 {
			numC, _ = strconv.Atoi(args[2])
		}
		runMPMC(numP, numC, verbose)
	default:
		fmt.Fprintf(os.Stderr, "Unknown mode: %s\n", mode)
		os.Exit(1)
	}
}

func runSPSC(verbose bool) {
	path := "/tmp/shaq_go"
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open: %v\n", err)
		os.Exit(1)
	}
	defer os.Remove(path)
	defer f.Close()

	fileSize := spsc.MinimumFileSize[Item](queueCapacity)

	producer, err := spsc.NewProducer[Item](f, fileSize)
	if err != nil {
		fmt.Fprintf(os.Stderr, "NewProducer: %v\n", err)
		os.Exit(1)
	}

	consumer, err := spsc.JoinConsumer[Item](f)
	if err != nil {
		fmt.Fprintf(os.Stderr, "JoinConsumer: %v\n", err)
		os.Exit(1)
	}

	var stop atomic.Bool
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		stop.Store(true)
	}()

	var totalProduced atomic.Uint64
	var producerFails, consumerFails atomic.Uint64
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		defer producer.Close()
		runtime.LockOSThread()
		item := Item{}
		var localProduced uint64
		reportStart := time.Now()

		for !stop.Load() {
			producer.Sync()
			var produced int
			for i := 0; i < syncCadence; i++ {
				slot := producer.Reserve()
				if slot == nil {
					producerFails.Add(1)
					break
				}
				*slot = item
				produced++
			}
			if produced > 0 {
				producer.Commit()
				totalProduced.Add(uint64(produced))
				localProduced += uint64(produced)
			}
			if verbose {
				if elapsed := time.Since(reportStart).Seconds(); elapsed >= 1.0 {
					ips := float64(localProduced) / elapsed
					gibps := ips * float64(itemSize) / (1024 * 1024 * 1024)
					fmt.Printf("[Producer] %.0f (%.2f GiB/s)\n", ips, gibps)
					reportStart = time.Now()
					localProduced = 0
				}
			}
		}
	}()

	go func() {
		defer wg.Done()
		defer consumer.Close()
		runtime.LockOSThread()
		for !stop.Load() {
			consumer.Sync()
			for i := 0; i < syncCadence; i++ {
				if _, ok := consumer.TryRead(); !ok {
					consumerFails.Add(1)
					break
				}
			}
			consumer.Finalize()
		}
	}()

	fmt.Println("SPSC mode")
	printThroughputLoop(&stop, &totalProduced, &producerFails, &consumerFails)

	wg.Wait()
	fmt.Printf("\nTotal produced: %d\n", totalProduced.Load())
}

func runMPMC(numProducers, numConsumers int, verbose bool) {
	path := "/tmp/shaq_go_mpmc"
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open: %v\n", err)
		os.Exit(1)
	}
	defer os.Remove(path)
	defer f.Close()

	fileSize := mpmc.MinimumFileSize[Item](queueCapacity)

	creator, err := mpmc.NewProducer[Item](f, fileSize)
	if err != nil {
		fmt.Fprintf(os.Stderr, "NewProducer: %v\n", err)
		os.Exit(1)
	}

	var stop atomic.Bool
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		stop.Store(true)
	}()

	var totalProduced atomic.Uint64
	var producerFails, consumerFails atomic.Uint64
	var wg sync.WaitGroup

	producers := make([]*mpmc.Producer[Item], numProducers)
	producers[0] = creator
	for i := 1; i < numProducers; i++ {
		p, err := mpmc.JoinProducer[Item](f)
		if err != nil {
			fmt.Fprintf(os.Stderr, "JoinProducer: %v\n", err)
			os.Exit(1)
		}
		producers[i] = p
	}

	for idx, p := range producers {
		wg.Add(1)
		go func(p *mpmc.Producer[Item], id int) {
			defer wg.Done()
			defer p.Close()
			runtime.LockOSThread()
			var localProduced uint64
			reportStart := time.Now()

			for !stop.Load() {
				batch := p.ReserveBatch(syncCadence)
				if batch == nil {
					producerFails.Add(1)
					continue
				}
				for i := 0; i < batch.Len(); i++ {
					batch.At(i).Data[0] = 42
				}
				batch.Publish()
				totalProduced.Add(uint64(batch.Len()))
				localProduced += uint64(batch.Len())

				if verbose {
					if elapsed := time.Since(reportStart).Seconds(); elapsed >= 1.0 {
						ips := float64(localProduced) / elapsed
						gibps := ips * float64(itemSize) / (1024 * 1024 * 1024)
						fmt.Printf("[Producer %d] %.0f (%.2f GiB/s)\n", id, ips, gibps)
						reportStart = time.Now()
						localProduced = 0
					}
				}
			}
		}(p, idx)
	}

	for i := 0; i < numConsumers; i++ {
		c, err := mpmc.JoinConsumer[Item](f)
		if err != nil {
			fmt.Fprintf(os.Stderr, "JoinConsumer: %v\n", err)
			os.Exit(1)
		}
		wg.Add(1)
		go func(c *mpmc.Consumer[Item]) {
			defer wg.Done()
			defer c.Close()
			runtime.LockOSThread()
			for !stop.Load() {
				batch := c.TryReadBatch(syncCadence)
				if batch == nil {
					consumerFails.Add(1)
					continue
				}
				_ = batch.Len()
				batch.Release()
			}
		}(c)
	}

	fmt.Printf("MPMC mode (%d producers, %d consumers)\n", numProducers, numConsumers)
	printThroughputLoop(&stop, &totalProduced, &producerFails, &consumerFails)

	wg.Wait()
	fmt.Printf("\nTotal produced: %d\n", totalProduced.Load())
}

func printThroughputLoop(stop *atomic.Bool, totalProduced, producerFails, consumerFails *atomic.Uint64) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var lastProduced, lastPFails, lastCFails uint64

	fmt.Printf("%-12s %-15s %-12s %-20s %-20s\n",
		"Time", "Items/s", "GiB/s", "ProducerFails/s", "ConsumerFails/s")

	for !stop.Load() {
		<-ticker.C
		p := totalProduced.Load()
		pf := producerFails.Load()
		cf := consumerFails.Load()

		dp := p - lastProduced
		dpf := pf - lastPFails
		dcf := cf - lastCFails
		gibps := float64(dp) * float64(itemSize) / (1024 * 1024 * 1024)

		fmt.Printf("%-12s %-15d %-12.2f %-20d %-20d\n",
			time.Now().Format("15:04:05"), dp, gibps, dpf, dcf)

		lastProduced = p
		lastPFails = pf
		lastCFails = cf
	}
}
