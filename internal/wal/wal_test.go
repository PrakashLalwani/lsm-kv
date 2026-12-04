package wal

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/PrakashLalwani/lsm-kv/vfs"
)

func writeLog(t *testing.T, fs *vfs.MemFS, n int) ([][]byte, []int64) {
	t.Helper()
	f, err := fs.Create("log")
	if err != nil {
		t.Fatal(err)
	}
	w := NewWriter(f, 0)
	var recs [][]byte
	var ends []int64
	for i := 0; i < n; i++ {
		p := bytes.Repeat([]byte(fmt.Sprintf("r%d|", i)), i+1)
		if err := w.Append(p); err != nil {
			t.Fatal(err)
		}
		recs = append(recs, p)
		ends = append(ends, w.Size())
	}
	return recs, ends
}

func replayAll(t *testing.T, f vfs.File) ([][]byte, int64, bool) {
	t.Helper()
	var got [][]byte
	valid, torn, err := Replay(f, func(p []byte) error {
		got = append(got, p)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return got, valid, torn
}

// Cutting the log at every possible byte must yield exactly the records that
// were completely written before the cut, and report the rest as torn.
func TestReplayTornTailAtEveryOffset(t *testing.T) {
	fs := vfs.NewMem()
	recs, ends := writeLog(t, fs, 6)
	for cut := int64(0); cut <= ends[len(ends)-1]; cut++ {
		full, _ := fs.Open("log")
		data := make([]byte, cut)
		full.ReadAt(data, 0)
		g, _ := fs.Create("cut")
		g.Write(data)

		got, valid, torn := replayAll(t, g)
		wantN := 0
		var wantValid int64
		for i, e := range ends {
			if e <= cut {
				wantN, wantValid = i+1, e
			}
		}
		if len(got) != wantN || valid != wantValid || torn != (cut != wantValid) {
			t.Fatalf("cut %d: got %d records valid=%d torn=%v; want %d valid=%d", cut, len(got), valid, torn, wantN, wantValid)
		}
		for i := range got {
			if !bytes.Equal(got[i], recs[i]) {
				t.Fatalf("cut %d: record %d mismatch", cut, i)
			}
		}
	}
}

func TestReplayStopsAtCorruptRecord(t *testing.T) {
	fs := vfs.NewMem()
	_, ends := writeLog(t, fs, 4)
	f, _ := fs.Open("log")
	data := make([]byte, ends[3])
	f.ReadAt(data, 0)
	data[ends[1]+headerSize] ^= 0xff // flip a payload byte of record 2
	g, _ := fs.Create("bad")
	g.Write(data)

	got, valid, torn := replayAll(t, g)
	if len(got) != 2 || valid != ends[1] || !torn {
		t.Fatalf("got %d records valid=%d torn=%v; want 2 valid=%d torn", len(got), valid, torn, ends[1])
	}
}
