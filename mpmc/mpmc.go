package mpmc

import (
	"os"
	"sync/atomic"
	"unsafe"

	shaq "github.com/tanmay4l/shaq-go"
	"github.com/tanmay4l/shaq-go/shmem"
)

type sharedQueue[T any] struct {
	data       []byte
	header     *mpmcHeader
	buffer     unsafe.Pointer
	fileSize   int
	bufferMask uint64
	itemSize   uintptr
}

func newSharedQueue[T any](data []byte, fileSize int) (*sharedQueue[T], error) {
	hdr := (*mpmcHeader)(unsafe.Pointer(&data[0]))

	storedMask := atomic.LoadUint64(&hdr.bufferMask)
	capacity := storedMask + 1

	sz, err := bufferSizeInItems[T](fileSize)
	if err != nil {
		return nil, err
	}

	if uint64(sz) != capacity {
		return nil, shaq.ErrInvalidBufferSize
	}

	bufPtr := unsafe.Pointer(uintptr(unsafe.Pointer(&data[0])) + bufferOffset[T]())

	var zero T
	return &sharedQueue[T]{
		data:       data,
		header:     hdr,
		buffer:     bufPtr,
		fileSize:   fileSize,
		bufferMask: storedMask,
		itemSize:   unsafe.Sizeof(zero),
	}, nil
}

func (q *sharedQueue[T]) capacity() uint64 {
	return q.bufferMask + 1
}

func (q *sharedQueue[T]) itemAt(index uint64) *T {
	return (*T)(unsafe.Pointer(uintptr(q.buffer) + uintptr(index)*q.itemSize))
}

func (q *sharedQueue[T]) reserveWriteBatch(count uint64) (uint64, bool) {
	capacity := q.capacity()
	if count == 0 || count > capacity {
		return 0, false
	}

	hdr := q.header
	limit := capacity - count
	cur := hdr.producerReservation.v.Load()

	for {
		used := cur - hdr.consumerRelease.v.Load()
		if used > limit {
			return 0, false
		}
		next := cur + count
		if hdr.producerReservation.v.CompareAndSwap(cur, next) {
			return cur, true
		}
		cur = hdr.producerReservation.v.Load()
		procyield(1)
	}
}

func (q *sharedQueue[T]) reserveReadBatch(max uint64) (uint64, uint64, bool) {
	capacity := q.capacity()
	if max == 0 {
		return 0, 0, false
	}
	if max > capacity {
		max = capacity
	}

	hdr := q.header
	cur := hdr.consumerReservation.v.Load()

	for {
		available := hdr.producerPublication.v.Load() - cur
		if available == 0 || available > capacity {
			return 0, 0, false
		}
		count := available
		if count > max {
			count = max
		}
		if hdr.consumerReservation.v.CompareAndSwap(cur, cur+count) {
			return cur, count, true
		}
		cur = hdr.consumerReservation.v.Load()
		procyield(1)
	}
}

type Producer[T any] struct {
	q *sharedQueue[T]
}

func NewProducer[T any](f *os.File, fileSize int) (*Producer[T], error) {
	if err := f.Truncate(int64(fileSize)); err != nil {
		return nil, err
	}

	data, err := shmem.MapFile(f, fileSize)
	if err != nil {
		return nil, err
	}

	sz, err := bufferSizeInItems[T](fileSize)
	if err != nil {
		shmem.UnmapFile(data)
		return nil, err
	}

	hdr := (*mpmcHeader)(unsafe.Pointer(&data[0]))
	hdr.producerReservation.v.Store(0)
	hdr.producerPublication.v.Store(0)
	hdr.consumerReservation.v.Store(0)
	hdr.consumerRelease.v.Store(0)
	atomic.StoreUint64(&hdr.bufferMask, uint64(sz)-1)
	hdr.version = shaq.Version

	q, err := newSharedQueue[T](data, fileSize)
	if err != nil {
		shmem.UnmapFile(data)
		return nil, err
	}

	return &Producer[T]{q: q}, nil
}

func JoinProducer[T any](f *os.File) (*Producer[T], error) {
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	fileSize := int(fi.Size())

	data, err := shmem.MapFile(f, fileSize)
	if err != nil {
		return nil, err
	}

	hdr := (*mpmcHeader)(unsafe.Pointer(&data[0]))
	if hdr.version != shaq.Version {
		shmem.UnmapFile(data)
		return nil, shaq.ErrInvalidVersion
	}

	q, err := newSharedQueue[T](data, fileSize)
	if err != nil {
		shmem.UnmapFile(data)
		return nil, err
	}

	return &Producer[T]{q: q}, nil
}

func (p *Producer[T]) Close() error { return shmem.UnmapFile(p.q.data) }

func (p *Producer[T]) TryWrite(item T) bool {
	g := p.Reserve()
	if g == nil {
		return false
	}
	g.Write(item)
	return true
}

func (p *Producer[T]) Reserve() *WriteGuard[T] {
	pos, ok := p.q.reserveWriteBatch(1)
	if !ok {
		return nil
	}
	return &WriteGuard[T]{
		header: p.q.header,
		cell:   p.q.itemAt(pos & p.q.bufferMask),
		start:  pos,
	}
}

func (p *Producer[T]) ReserveBatch(count int) *WriteBatch[T] {
	if count <= 0 {
		return nil
	}
	pos, ok := p.q.reserveWriteBatch(uint64(count))
	if !ok {
		return nil
	}
	return &WriteBatch[T]{
		header:     p.q.header,
		buffer:     p.q.buffer,
		bufferMask: p.q.bufferMask,
		start:      pos,
		count:      uint64(count),
		itemSize:   p.q.itemSize,
	}
}

type Consumer[T any] struct {
	q *sharedQueue[T]
}

func NewConsumer[T any](f *os.File, fileSize int) (*Consumer[T], error) {
	if err := f.Truncate(int64(fileSize)); err != nil {
		return nil, err
	}

	data, err := shmem.MapFile(f, fileSize)
	if err != nil {
		return nil, err
	}

	sz, err := bufferSizeInItems[T](fileSize)
	if err != nil {
		shmem.UnmapFile(data)
		return nil, err
	}

	hdr := (*mpmcHeader)(unsafe.Pointer(&data[0]))
	hdr.producerReservation.v.Store(0)
	hdr.producerPublication.v.Store(0)
	hdr.consumerReservation.v.Store(0)
	hdr.consumerRelease.v.Store(0)
	atomic.StoreUint64(&hdr.bufferMask, uint64(sz)-1)
	hdr.version = shaq.Version

	q, err := newSharedQueue[T](data, fileSize)
	if err != nil {
		shmem.UnmapFile(data)
		return nil, err
	}

	return &Consumer[T]{q: q}, nil
}

func JoinConsumer[T any](f *os.File) (*Consumer[T], error) {
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	fileSize := int(fi.Size())

	data, err := shmem.MapFile(f, fileSize)
	if err != nil {
		return nil, err
	}

	hdr := (*mpmcHeader)(unsafe.Pointer(&data[0]))
	if hdr.version != shaq.Version {
		shmem.UnmapFile(data)
		return nil, shaq.ErrInvalidVersion
	}

	q, err := newSharedQueue[T](data, fileSize)
	if err != nil {
		shmem.UnmapFile(data)
		return nil, err
	}

	return &Consumer[T]{q: q}, nil
}

func (c *Consumer[T]) Close() error { return shmem.UnmapFile(c.q.data) }

func (c *Consumer[T]) TryRead() (T, bool) {
	g := c.TryReadPtr()
	if g == nil {
		var zero T
		return zero, false
	}
	return g.Read(), true
}

func (c *Consumer[T]) TryReadPtr() *ReadGuard[T] {
	pos, _, ok := c.q.reserveReadBatch(1)
	if !ok {
		return nil
	}
	return &ReadGuard[T]{
		header: c.q.header,
		cell:   c.q.itemAt(pos & c.q.bufferMask),
		start:  pos,
	}
}

func (c *Consumer[T]) TryReadBatch(max int) *ReadBatch[T] {
	if max <= 0 {
		return nil
	}
	pos, count, ok := c.q.reserveReadBatch(uint64(max))
	if !ok {
		return nil
	}
	return &ReadBatch[T]{
		header:     c.q.header,
		buffer:     c.q.buffer,
		bufferMask: c.q.bufferMask,
		start:      pos,
		count:      count,
		itemSize:   c.q.itemSize,
	}
}
