package lsmkv_test

import (
	"fmt"
	"log"
	"os"

	lsmkv "github.com/PrakashLalwani/lsm-kv"
)

func Example() {
	dir, _ := os.MkdirTemp("", "lsmkv-example")
	defer os.RemoveAll(dir)

	db, err := lsmkv.Open(dir, &lsmkv.Options{Sync: lsmkv.SyncGroupCommit})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	var b lsmkv.Batch
	b.Put([]byte("apple"), []byte("red"))
	b.Put([]byte("banana"), []byte("yellow"))
	b.Put([]byte("cherry"), []byte("dark red"))
	if err := db.Write(&b); err != nil { // atomic and durable once this returns
		log.Fatal(err)
	}
	db.Delete([]byte("banana"))

	it := db.Scan(nil, nil)
	for it.Next() {
		fmt.Printf("%s=%s\n", it.Key(), it.Value())
	}
	it.Close()
	// Output:
	// apple=red
	// cherry=dark red
}
