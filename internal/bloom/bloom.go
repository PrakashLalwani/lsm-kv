// Package bloom implements the Bloom filter stored in every SSTable.
//
// For n keys and a target false-positive rate p, the optimal filter has
//
//	m = -n * ln(p) / (ln 2)^2   bits
//	k = (m / n) * ln 2          hash functions
//
// The k probe positions are derived from one 64-bit hash with double hashing
// (h1 + i*h2), which gives the same asymptotic false-positive rate as k
// independent hash functions.
package bloom

import (
	"errors"
	"hash/fnv"
	"math"
)

// Filter is an immutable-once-built Bloom filter.
type Filter struct {
	bits []byte
	k    uint32
}

// BitsPerKey returns the optimal number of bits per key for rate fpr.
func BitsPerKey(fpr float64) float64 {
	return -math.Log(fpr) / (math.Ln2 * math.Ln2)
}

// New sizes a filter for n keys at false-positive rate fpr.
func New(n int, fpr float64) *Filter {
	if n < 1 {
		n = 1
	}
	if fpr <= 0 || fpr >= 1 {
		fpr = 0.01
	}
	m := int(math.Ceil(float64(n) * BitsPerKey(fpr)))
	if m < 64 {
		m = 64
	}
	k := int(math.Round(float64(m) / float64(n) * math.Ln2))
	k = max(1, min(k, 30))
	return &Filter{bits: make([]byte, (m+7)/8), k: uint32(k)}
}

// Hash returns the 64-bit hash a key is filtered by.
func Hash(key []byte) uint64 {
	h := fnv.New64a()
	h.Write(key)
	x := h.Sum64()
	// FNV's low bits mix poorly; finish with a 64-bit avalanche step.
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	x ^= x >> 33
	return x
}

// AddHash inserts a key by its Hash.
func (f *Filter) AddHash(h uint64) {
	m := uint64(len(f.bits) * 8)
	h1, h2 := h&0xffffffff, h>>32|1
	for i := uint64(0); i < uint64(f.k); i++ {
		bit := (h1 + i*h2) % m
		f.bits[bit/8] |= 1 << (bit % 8)
	}
}

// MayContain reports false only if key was definitely never added.
func (f *Filter) MayContain(key []byte) bool {
	h := Hash(key)
	m := uint64(len(f.bits) * 8)
	h1, h2 := h&0xffffffff, h>>32|1
	for i := uint64(0); i < uint64(f.k); i++ {
		bit := (h1 + i*h2) % m
		if f.bits[bit/8]&(1<<(bit%8)) == 0 {
			return false
		}
	}
	return true
}

// Encode serialises the filter as its bit array followed by k.
func (f *Filter) Encode() []byte {
	return append(append([]byte(nil), f.bits...), byte(f.k))
}

// Decode parses a filter produced by Encode.
func Decode(b []byte) (*Filter, error) {
	if len(b) < 2 || b[len(b)-1] == 0 {
		return nil, errors.New("bloom: malformed filter")
	}
	return &Filter{bits: b[:len(b)-1], k: uint32(b[len(b)-1])}, nil
}
