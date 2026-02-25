package main

import (
	"fmt"
	"os"
	"strconv"

	"github.com/tanmay4l/shaq-go/mpmc"
	"github.com/tanmay4l/shaq-go/spsc"
)

func main() {
	if len(os.Args) < 3 {
		fmt.Fprintf(os.Stderr, "Usage: %s <spsc|mpmc> <queue-file> [count]\n", os.Args[0])
		os.Exit(1)
	}

	mode := os.Args[1]
	path := os.Args[2]
	expected := uint64(1000)
	if len(os.Args) > 3 {
		n, err := strconv.ParseUint(os.Args[3], 10, 64)
		if err != nil {
			fmt.Fprintf(os.Stderr, "invalid count: %v\n", err)
			os.Exit(1)
		}
		expected = n
	}

	switch mode {
	case "spsc":
		readSPSC(path, expected)
	case "mpmc":
		readMPMC(path, expected)
	default:
		fmt.Fprintf(os.Stderr, "unknown mode: %s\n", mode)
		os.Exit(1)
	}
}

func readSPSC(path string, expected uint64) {
	f, err := os.OpenFile(path, os.O_RDWR, 0600)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open: %v\n", err)
		os.Exit(1)
	}
	defer f.Close()

	consumer, err := spsc.JoinConsumer[uint64](f)
	if err != nil {
		fmt.Fprintf(os.Stderr, "JoinConsumer: %v\n", err)
		os.Exit(1)
	}
	defer consumer.Close()

	consumer.Sync()

	var count uint64
	for {
		val, ok := consumer.TryRead()
		if !ok {
			break
		}
		if val != count {
			fmt.Fprintf(os.Stderr, "FAIL: item[%d] = %d, want %d\n", count, val, count)
			os.Exit(1)
		}
		count++
	}
	consumer.Finalize()

	if count != expected {
		fmt.Fprintf(os.Stderr, "FAIL: read %d items, expected %d\n", count, expected)
		os.Exit(1)
	}
	fmt.Printf("go-spsc-reader: read %d items OK\n", count)
}

func readMPMC(path string, expected uint64) {
	f, err := os.OpenFile(path, os.O_RDWR, 0600)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open: %v\n", err)
		os.Exit(1)
	}
	defer f.Close()

	consumer, err := mpmc.JoinConsumer[uint64](f)
	if err != nil {
		fmt.Fprintf(os.Stderr, "JoinConsumer: %v\n", err)
		os.Exit(1)
	}
	defer consumer.Close()

	var count uint64
	for {
		val, ok := consumer.TryRead()
		if !ok {
			break
		}
		if val != count {
			fmt.Fprintf(os.Stderr, "FAIL: item[%d] = %d, want %d\n", count, val, count)
			os.Exit(1)
		}
		count++
	}

	if count != expected {
		fmt.Fprintf(os.Stderr, "FAIL: read %d items, expected %d\n", count, expected)
		os.Exit(1)
	}
	fmt.Printf("go-mpmc-reader: read %d items OK\n", count)
}
