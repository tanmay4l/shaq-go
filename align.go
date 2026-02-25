package shaq

import "unsafe"

const CacheLineSize = 64

func SizeOf[T any]() uintptr {
	var zero T
	return unsafe.Sizeof(zero)
}

func AlignOf[T any]() uintptr {
	var zero T
	return unsafe.Alignof(zero)
}

func AlignUp(x, align uintptr) uintptr {
	return (x + align - 1) &^ (align - 1)
}

func IsPowerOfTwo(n uintptr) bool {
	return n > 0 && n&(n-1) == 0
}

func PrevPowerOfTwo(n uintptr) uintptr {
	if n == 0 {
		return 0
	}
	n |= n >> 1
	n |= n >> 2
	n |= n >> 4
	n |= n >> 8
	n |= n >> 16
	n |= n >> 32
	return n - (n >> 1)
}
