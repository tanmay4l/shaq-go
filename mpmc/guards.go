package mpmc

import (
	"runtime"
	"unsafe"
	_ "unsafe"
)

//go:linkname procyield runtime.procyield
func procyield(cycles uint32)

func publishProducerPublication(hdr *mpmcHeader, start, count uint64) {
	for i := 0; i < 30; i++ {
		if hdr.producerPublication.v.Load() == start {
			hdr.producerPublication.v.Store(start + count)
			return
		}
		procyield(1)
	}
	for hdr.producerPublication.v.Load() != start {
		runtime.Gosched()
	}
	hdr.producerPublication.v.Store(start + count)
}

func publishConsumerRelease(hdr *mpmcHeader, start, count uint64) {
	for i := 0; i < 30; i++ {
		if hdr.consumerRelease.v.Load() == start {
			hdr.consumerRelease.v.Store(start + count)
			return
		}
		procyield(1)
	}
	for hdr.consumerRelease.v.Load() != start {
		runtime.Gosched()
	}
	hdr.consumerRelease.v.Store(start + count)
}

type WriteGuard[T any] struct {
	header *mpmcHeader
	cell   *T
	start  uint64
}

func (g *WriteGuard[T]) Ptr() *T { return g.cell }

func (g *WriteGuard[T]) Write(value T) {
	*g.cell = value
	g.Publish()
}

func (g *WriteGuard[T]) Publish() {
	publishProducerPublication(g.header, g.start, 1)
}

type ReadGuard[T any] struct {
	header *mpmcHeader
	cell   *T
	start  uint64
}

func (g *ReadGuard[T]) Ptr() *T { return g.cell }

func (g *ReadGuard[T]) Read() T {
	val := *g.cell
	g.Release()
	return val
}

func (g *ReadGuard[T]) Release() {
	publishConsumerRelease(g.header, g.start, 1)
}

type WriteBatch[T any] struct {
	header     *mpmcHeader
	buffer     unsafe.Pointer
	bufferMask uint64
	start      uint64
	count      uint64
	itemSize   uintptr
}

func (b *WriteBatch[T]) Len() int     { return int(b.count) }
func (b *WriteBatch[T]) IsEmpty() bool { return b.count == 0 }

func (b *WriteBatch[T]) At(i int) *T {
	pos := (b.start + uint64(i)) & b.bufferMask
	return (*T)(unsafe.Pointer(uintptr(b.buffer) + uintptr(pos)*b.itemSize))
}

func (b *WriteBatch[T]) Publish() {
	publishProducerPublication(b.header, b.start, b.count)
}

type ReadBatch[T any] struct {
	header     *mpmcHeader
	buffer     unsafe.Pointer
	bufferMask uint64
	start      uint64
	count      uint64
	itemSize   uintptr
}

func (b *ReadBatch[T]) Len() int     { return int(b.count) }
func (b *ReadBatch[T]) IsEmpty() bool { return b.count == 0 }

func (b *ReadBatch[T]) At(i int) *T {
	pos := (b.start + uint64(i)) & b.bufferMask
	return (*T)(unsafe.Pointer(uintptr(b.buffer) + uintptr(pos)*b.itemSize))
}

func (b *ReadBatch[T]) Release() {
	publishConsumerRelease(b.header, b.start, b.count)
}
