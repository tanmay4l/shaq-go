package mpmc

import (
	"sync/atomic"
	"unsafe"

	shaq "github.com/tanmay4l/shaq-go"
)

type cacheLineAtomic struct {
	v atomic.Uint64
	_ [56]byte
}

type mpmcHeader struct {
	producerReservation cacheLineAtomic
	producerPublication cacheLineAtomic
	consumerReservation cacheLineAtomic
	consumerRelease     cacheLineAtomic
	bufferMask          uint64
	version             uint8
	_                   [55]byte
}

var mpmcHeaderSize = unsafe.Sizeof(mpmcHeader{})

func bufferOffset[T any]() uintptr {
	return shaq.AlignUp(mpmcHeaderSize, shaq.AlignOf[T]())
}

func MinimumFileSize[T any](capacity int) int {
	return int(bufferOffset[T]()) + capacity*int(shaq.SizeOf[T]())
}

func bufferSizeInItems[T any](fileSize int) (int, error) {
	offset := int(bufferOffset[T]())
	if fileSize < offset {
		return 0, shaq.ErrInvalidBufferSize
	}

	itemSize := int(shaq.SizeOf[T]())
	if itemSize == 0 {
		return 0, shaq.ErrInvalidBufferSize
	}

	n := (fileSize - offset) / itemSize
	if n == 0 {
		return 0, shaq.ErrInvalidBufferSize
	}

	if !shaq.IsPowerOfTwo(uintptr(n)) {
		n = int(shaq.PrevPowerOfTwo(uintptr(n)))
	}
	if n == 0 {
		return 0, shaq.ErrInvalidBufferSize
	}

	return n, nil
}
