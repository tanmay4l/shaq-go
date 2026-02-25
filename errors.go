package shaq

import (
	"errors"
	"fmt"
)

var (
	ErrInvalidVersion    = errors.New("shaq: invalid version")
	ErrInvalidBufferSize = errors.New("shaq: invalid buffer size")
)

type MmapError struct {
	Err error
}

func (e *MmapError) Error() string {
	return fmt.Sprintf("shaq: mmap: %v", e.Err)
}

func (e *MmapError) Unwrap() error {
	return e.Err
}
