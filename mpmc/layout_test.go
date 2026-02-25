package mpmc

import (
	"testing"
	"unsafe"
)

func TestLayoutCompatibility(t *testing.T) {
	hdr := mpmcHeader{}

	if got := unsafe.Sizeof(hdr); got != 320 {
		t.Fatalf("mpmcHeader size = %d, want 320", got)
	}

	if off := unsafe.Offsetof(hdr.producerReservation); off != 0 {
		t.Errorf("producerReservation offset = %d, want 0", off)
	}
	if off := unsafe.Offsetof(hdr.producerPublication); off != 64 {
		t.Errorf("producerPublication offset = %d, want 64", off)
	}
	if off := unsafe.Offsetof(hdr.consumerReservation); off != 128 {
		t.Errorf("consumerReservation offset = %d, want 128", off)
	}
	if off := unsafe.Offsetof(hdr.consumerRelease); off != 192 {
		t.Errorf("consumerRelease offset = %d, want 192", off)
	}
	if off := unsafe.Offsetof(hdr.bufferMask); off != 256 {
		t.Errorf("bufferMask offset = %d, want 256", off)
	}
	if off := unsafe.Offsetof(hdr.version); off != 264 {
		t.Errorf("version offset = %d, want 264", off)
	}

	if off := bufferOffset[uint64](); off != 320 {
		t.Errorf("bufferOffset[uint64] = %d, want 320", off)
	}
}
