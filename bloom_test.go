package strata

import (
	"fmt"
	"testing"
)

func TestBloomNoFalseNegatives(t *testing.T) {
	b := newBloom(1000)
	for i := 0; i < 1000; i++ {
		b.add([]byte(fmt.Sprint(i)))
	}
	b = decodeBloom(b.encode())
	for i := 0; i < 1000; i++ {
		if !b.mayContain([]byte(fmt.Sprint(i))) {
			t.Fatalf("false negative for %d", i)
		}
	}
}

func TestBloomFalsePositiveRate(t *testing.T) {
	const n = 10000
	b := newBloom(n)
	for i := 0; i < n; i++ {
		b.add([]byte(fmt.Sprintf("in-%d", i)))
	}
	fp := 0
	for i := 0; i < n; i++ {
		if b.mayContain([]byte(fmt.Sprintf("out-%d", i))) {
			fp++
		}
	}
	if rate := float64(fp) / n; rate > 0.03 {
		t.Fatalf("false positive rate %.3f too high", rate)
	}
}
