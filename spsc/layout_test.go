package spsc

import (
	"testing"
	"unsafe"
)

func TestLayoutCompatibility(t *testing.T) {
	hdr := spscHeader{}

	if got := unsafe.Sizeof(hdr); got != 192 {
		t.Fatalf("spscHeader size = %d, want 192", got)
	}

	if off := unsafe.Offsetof(hdr.write); off != 0 {
		t.Errorf("write offset = %d, want 0", off)
	}
	if off := unsafe.Offsetof(hdr.read); off != 64 {
		t.Errorf("read offset = %d, want 64", off)
	}
	if off := unsafe.Offsetof(hdr.bufferSize); off != 128 {
		t.Errorf("bufferSize offset = %d, want 128", off)
	}
	if off := unsafe.Offsetof(hdr.version); off != 136 {
		t.Errorf("version offset = %d, want 136", off)
	}

	if off := bufferOffset[uint64](); off != 192 {
		t.Errorf("bufferOffset[uint64] = %d, want 192", off)
	}
}
