package sstable

import (
	"errors"
	"fmt"
	"testing"

	"github.com/PrakashLalwani/lsm-kv/vfs"
)

func build(t *testing.T, fs *vfs.MemFS, n int) {
	t.Helper()
	f, err := fs.Create("t.sst")
	if err != nil {
		t.Fatal(err)
	}
	w := NewWriter(f, 256, 0.01)
	for i := 0; i < n; i++ {
		k := []byte(fmt.Sprintf("key%05d", i*2)) // even keys only
		if err := w.Add(k, []byte(fmt.Sprintf("val%d", i)), i%10 == 0); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := w.Finish(); err != nil {
		t.Fatal(err)
	}
}

func open(t *testing.T, fs *vfs.MemFS) *Reader {
	t.Helper()
	f, err := fs.Open("t.sst")
	if err != nil {
		t.Fatal(err)
	}
	r, err := Open(f)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestGetIterateSeek(t *testing.T) {
	fs := vfs.NewMem()
	const n = 1000
	build(t, fs, n)
	r := open(t, fs)
	if r.Len() != n || len(r.index) < 10 {
		t.Fatalf("Len %d, %d blocks; want %d entries across many blocks", r.Len(), len(r.index), n)
	}
	for i := 0; i < n; i++ {
		v, del, ok, err := r.Get([]byte(fmt.Sprintf("key%05d", i*2)))
		if err != nil || !ok || del != (i%10 == 0) || string(v) != fmt.Sprintf("val%d", i) {
			t.Fatalf("Get key %d: %q del=%v ok=%v err=%v", i*2, v, del, ok, err)
		}
		if !r.MayContain([]byte(fmt.Sprintf("key%05d", i*2))) {
			t.Fatalf("bloom false negative for key %d", i*2)
		}
		if _, _, ok, _ := r.Get([]byte(fmt.Sprintf("key%05d", i*2+1))); ok {
			t.Fatalf("found absent odd key %d", i*2+1)
		}
	}

	it := r.NewIterator()
	count := 0
	for it.SeekGE(nil); it.Valid(); it.Next() {
		if want := fmt.Sprintf("key%05d", count*2); string(it.Key()) != want {
			t.Fatalf("iter %d: got %s want %s", count, it.Key(), want)
		}
		count++
	}
	if it.Err() != nil || count != n {
		t.Fatalf("iterated %d entries, err %v", count, it.Err())
	}
	it.SeekGE([]byte("key00101")) // between two keys
	if !it.Valid() || string(it.Key()) != "key00102" {
		t.Fatalf("SeekGE landed on %q", it.Key())
	}
	it.SeekGE([]byte("zzz"))
	if it.Valid() {
		t.Fatal("SeekGE past the end should be invalid")
	}
}

func TestCorruptionIsDetected(t *testing.T) {
	for _, tc := range []struct {
		name string
		at   func(size int) int
	}{
		{"data block", func(int) int { return 10 }},
		{"footer", func(size int) int { return size - 10 }},
	} {
		fs := vfs.NewMem()
		build(t, fs, 200)
		f, _ := fs.Open("t.sst")
		size, _ := f.Size()
		data := make([]byte, size)
		f.ReadAt(data, 0)
		data[tc.at(int(size))] ^= 0x40
		g, _ := fs.Create("t.sst")
		g.Write(data)

		r, err := Open(g)
		if err == nil {
			it := r.NewIterator()
			for it.SeekGE(nil); it.Valid(); it.Next() {
			}
			err = it.Err()
		}
		if !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: flipped byte not detected, err=%v", tc.name, err)
		}
	}
}
