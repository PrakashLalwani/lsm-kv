package memtable

import (
	"fmt"
	"math/rand"
	"sort"
	"testing"
)

func TestOrderOverwriteAndTombstones(t *testing.T) {
	m := New()
	rng := rand.New(rand.NewSource(7))
	want := map[string]string{}
	for i := 0; i < 2000; i++ {
		k := fmt.Sprintf("k%04d", rng.Intn(500))
		v := fmt.Sprintf("v%d", i)
		m.Put([]byte(k), []byte(v), false)
		want[k] = v
	}
	m.Put([]byte("k0001"), nil, true)
	want["k0001"] = "<tombstone>"

	keys := make([]string, 0, len(want))
	for k := range want {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	it := m.NewIterator()
	i := 0
	for it.SeekGE(nil); it.Valid(); it.Next() {
		got := string(it.Value())
		if it.Deleted() {
			got = "<tombstone>"
		}
		if string(it.Key()) != keys[i] || got != want[keys[i]] {
			t.Fatalf("entry %d: got %s=%s, want %s=%s", i, it.Key(), got, keys[i], want[keys[i]])
		}
		i++
	}
	if i != len(keys) || m.Len() != len(keys) {
		t.Fatalf("iterated %d, Len %d, want %d", i, m.Len(), len(keys))
	}
	if _, del, ok := m.Get([]byte("k0001")); !ok || !del {
		t.Fatal("tombstone not visible to Get")
	}
	if _, _, ok := m.Get([]byte("missing")); ok {
		t.Fatal("found a key never written")
	}
}
