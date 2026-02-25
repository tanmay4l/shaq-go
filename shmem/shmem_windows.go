//go:build windows

package shmem

import (
	"os"
	"syscall"
	"unsafe"

	shaq "github.com/tanmay4l/shaq-go"
)

func MapFile(f *os.File, size int) ([]byte, error) {
	sizeU64 := uint64(size)
	sizeHigh := uint32(sizeU64 >> 32)
	sizeLow := uint32(sizeU64)

	h, err := syscall.CreateFileMapping(
		syscall.Handle(f.Fd()),
		nil,
		syscall.PAGE_READWRITE,
		sizeHigh, sizeLow, nil,
	)
	if err != nil {
		return nil, &shaq.MmapError{Err: err}
	}
	defer syscall.CloseHandle(h)

	addr, err := syscall.MapViewOfFile(
		h,
		syscall.FILE_MAP_READ|syscall.FILE_MAP_WRITE,
		0, 0, uintptr(size),
	)
	if err != nil {
		return nil, &shaq.MmapError{Err: err}
	}

	data := unsafe.Slice((*byte)(unsafe.Pointer(addr)), size)
	return data, nil
}

func UnmapFile(data []byte) error {
	addr := uintptr(unsafe.Pointer(&data[0]))
	if err := syscall.UnmapViewOfFile(addr); err != nil {
		return &shaq.MmapError{Err: err}
	}
	return nil
}
