package strata

import "hash/fnv"

// bloom is a simple Bloom filter using double hashing (Kirsch–Mitzenmacher).
type bloom struct {
	bits []byte
	k    uint8
}

// newBloom sizes a filter for n keys at roughly 1% false positives
// (~10 bits per key, 7 hash functions).
func newBloom(n int) *bloom {
	if n < 1 {
		n = 1
	}
	nbits := n * 10
	return &bloom{bits: make([]byte, (nbits+7)/8), k: 7}
}

func bloomHashes(key []byte) (uint32, uint32) {
	h := fnv.New64a()
	h.Write(key)
	s := h.Sum64()
	return uint32(s), uint32(s >> 32)
}

func (b *bloom) add(key []byte) {
	h1, h2 := bloomHashes(key)
	m := uint32(len(b.bits) * 8)
	for i := uint32(0); i < uint32(b.k); i++ {
		bit := (h1 + i*h2) % m
		b.bits[bit/8] |= 1 << (bit % 8)
	}
}

func (b *bloom) mayContain(key []byte) bool {
	if len(b.bits) == 0 {
		return true
	}
	h1, h2 := bloomHashes(key)
	m := uint32(len(b.bits) * 8)
	for i := uint32(0); i < uint32(b.k); i++ {
		bit := (h1 + i*h2) % m
		if b.bits[bit/8]&(1<<(bit%8)) == 0 {
			return false
		}
	}
	return true
}

func (b *bloom) encode() []byte { return append([]byte{b.k}, b.bits...) }

func decodeBloom(p []byte) *bloom {
	if len(p) == 0 {
		return &bloom{}
	}
	return &bloom{k: p[0], bits: p[1:]}
}
