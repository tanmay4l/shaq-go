//go:build unix

package shmem

import (
	"os"
	"syscall"

	shaq "github.com/tanmay4l/shaq-go"
)

func MapFile(f *os.File, size int) ([]byte, error) {
	data, err := syscall.Mmap(
		int(f.Fd()),
		0,
		size,
		syscall.PROT_READ|syscall.PROT_WRITE,
		syscall.MAP_SHARED,
	)
	if err != nil {
		return nil, &shaq.MmapError{Err: err}
	}
	return data, nil
}

func UnmapFile(data []byte) error {
	if err := syscall.Munmap(data); err != nil {
		return &shaq.MmapError{Err: err}
	}
	return nil
}
