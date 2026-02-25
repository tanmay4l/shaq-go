package spsc

import (
	"os"
	"sync/atomic"
	"unsafe"

	shaq "github.com/tanmay4l/shaq-go"
	"github.com/tanmay4l/shaq-go/shmem"
)

type sharedQueue[T any] struct {
	data        []byte
	header      *spscHeader
	buffer      unsafe.Pointer
	fileSize    int
	bufferMask  uint64
	itemSize    uintptr
	cachedWrite uint64
	cachedRead  uint64
}

func newSharedQueue[T any](data []byte, fileSize int) (*sharedQueue[T], error) {
	hdr := (*spscHeader)(unsafe.Pointer(&data[0]))

	sz, err := bufferSizeInItems[T](fileSize)
	if err != nil {
		return nil, err
	}

	storedSize := atomic.LoadUint64(&hdr.bufferSize)
	if storedSize != uint64(sz) {
		return nil, shaq.ErrInvalidBufferSize
	}

	bufPtr := unsafe.Pointer(uintptr(unsafe.Pointer(&data[0])) + bufferOffset[T]())

	var zero T
	q := &sharedQueue[T]{
		data:       data,
		header:     hdr,
		buffer:     bufPtr,
		fileSize:   fileSize,
		bufferMask: uint64(sz) - 1,
		itemSize:   unsafe.Sizeof(zero),
	}

	q.cachedWrite = q.header.write.v.Load()
	q.cachedRead = q.header.read.v.Load()

	return q, nil
}

func (q *sharedQueue[T]) itemAt(index uint64) *T {
	return (*T)(unsafe.Pointer(uintptr(q.buffer) + uintptr(index)*q.itemSize))
}

func (q *sharedQueue[T]) capacity() int {
	return int(q.bufferMask + 1)
}

func (q *sharedQueue[T]) mask(index uint64) uint64 {
	return index & q.bufferMask
}

func (q *sharedQueue[T]) loadWrite() {
	q.cachedWrite = q.header.write.v.Load()
}

func (q *sharedQueue[T]) loadRead() {
	q.cachedRead = q.header.read.v.Load()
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

	hdr := (*spscHeader)(unsafe.Pointer(&data[0]))
	hdr.write.v.Store(0)
	hdr.read.v.Store(0)
	atomic.StoreUint64(&hdr.bufferSize, uint64(sz))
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

	hdr := (*spscHeader)(unsafe.Pointer(&data[0]))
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

func (p *Producer[T]) Close() error    { return shmem.UnmapFile(p.q.data) }
func (p *Producer[T]) Capacity() int   { return p.q.capacity() }
func (p *Producer[T]) Len() int        { return int(p.q.cachedWrite - p.q.cachedRead) }
func (p *Producer[T]) IsEmpty() bool   { return p.q.cachedWrite == p.q.cachedRead }
func (p *Producer[T]) Sync()           { p.q.loadRead() }
func (p *Producer[T]) Commit()         { p.q.header.write.v.Store(p.q.cachedWrite) }

func (p *Producer[T]) Reserve() *T {
	q := p.q
	if q.cachedWrite-q.cachedRead >= uint64(q.capacity()) {
		return nil
	}
	idx := q.mask(q.cachedWrite)
	slot := q.itemAt(idx)
	q.cachedWrite++
	return slot
}

func (p *Producer[T]) TryWrite(item T) bool {
	slot := p.Reserve()
	if slot == nil {
		return false
	}
	*slot = item
	p.Commit()
	return true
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

	hdr := (*spscHeader)(unsafe.Pointer(&data[0]))
	hdr.write.v.Store(0)
	hdr.read.v.Store(0)
	atomic.StoreUint64(&hdr.bufferSize, uint64(sz))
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

	hdr := (*spscHeader)(unsafe.Pointer(&data[0]))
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

func (c *Consumer[T]) Close() error    { return shmem.UnmapFile(c.q.data) }
func (c *Consumer[T]) Capacity() int   { return c.q.capacity() }
func (c *Consumer[T]) Len() int        { return int(c.q.cachedWrite - c.q.cachedRead) }
func (c *Consumer[T]) IsEmpty() bool   { return c.q.cachedWrite == c.q.cachedRead }
func (c *Consumer[T]) Sync()           { c.q.loadWrite() }
func (c *Consumer[T]) Finalize()       { c.q.header.read.v.Store(c.q.cachedRead) }

func (c *Consumer[T]) TryRead() (T, bool) {
	q := c.q
	if q.cachedRead == q.cachedWrite {
		var zero T
		return zero, false
	}
	idx := q.mask(q.cachedRead)
	val := *q.itemAt(idx)
	q.cachedRead++
	return val, true
}

func (c *Consumer[T]) TryReadPtr() *T {
	q := c.q
	if q.cachedRead == q.cachedWrite {
		return nil
	}
	idx := q.mask(q.cachedRead)
	ptr := q.itemAt(idx)
	q.cachedRead++
	return ptr
}
