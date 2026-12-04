package bloom

import (
	"fmt"
	"testing"
)

func TestNoFalseNegativesAndRateNearTarget(t *testing.T) {
	for _, fpr := range []float64{0.1, 0.01, 0.001} {
		const n = 20000
		f := New(n, fpr)
		for i := 0; i < n; i++ {
			f.AddHash(Hash([]byte(fmt.Sprintf("key-%d", i))))
		}
		f, err := Decode(f.Encode())
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < n; i++ {
			if !f.MayContain([]byte(fmt.Sprintf("key-%d", i))) {
				t.Fatalf("false negative for key-%d", i)
			}
		}
		const probes = 200000
		fp := 0
		for i := 0; i < probes; i++ {
			if f.MayContain([]byte(fmt.Sprintf("absent-%d", i))) {
				fp++
			}
		}
		got := float64(fp) / probes
		t.Logf("target %.3f observed %.4f (k=%d, %.1f bits/key)", fpr, got, f.k, BitsPerKey(fpr))
		if got > fpr*1.5 {
			t.Errorf("false-positive rate %.4f exceeds 1.5x target %.4f", got, fpr)
		}
	}
}
