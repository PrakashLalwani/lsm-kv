package lsmkv

import (
	"encoding/binary"
	"errors"
)

// Batch is a group of writes applied atomically: after a crash either all of
// them are visible or none are. A batch is one WAL record, so its checksum
// covers every operation in it.
type Batch struct {
	ops []batchOp
}

type batchOp struct {
	key, value []byte
	deleted    bool
}

// Put adds key=value to the batch. Key and value are copied.
func (b *Batch) Put(key, value []byte) {
	b.ops = append(b.ops, batchOp{key: clone(key), value: clone(value)})
}

// Delete adds a deletion of key to the batch.
func (b *Batch) Delete(key []byte) {
	b.ops = append(b.ops, batchOp{key: clone(key), deleted: true})
}

// Len is the number of operations in the batch.
func (b *Batch) Len() int { return len(b.ops) }

// Reset empties the batch for reuse.
func (b *Batch) Reset() { b.ops = b.ops[:0] }

func clone(b []byte) []byte { return append([]byte(nil), b...) }

// encode serialises the batch as a WAL payload:
// uvarint count, then per op: kind byte, uvarint keyLen, key, uvarint valueLen, value.
func (b *Batch) encode() []byte {
	buf := binary.AppendUvarint(nil, uint64(len(b.ops)))
	for _, op := range b.ops {
		kind := byte(0)
		if op.deleted {
			kind = 1
		}
		buf = append(buf, kind)
		buf = binary.AppendUvarint(buf, uint64(len(op.key)))
		buf = append(buf, op.key...)
		buf = binary.AppendUvarint(buf, uint64(len(op.value)))
		buf = append(buf, op.value...)
	}
	return buf
}

var errBadBatch = errors.New("lsmkv: malformed batch record")

func decodeBatch(p []byte) (*Batch, error) {
	n, k := binary.Uvarint(p)
	if k <= 0 {
		return nil, errBadBatch
	}
	p = p[k:]
	field := func() ([]byte, error) {
		l, k := binary.Uvarint(p)
		if k <= 0 || uint64(len(p)-k) < l {
			return nil, errBadBatch
		}
		f := p[k : k+int(l)]
		p = p[k+int(l):]
		return f, nil
	}
	b := &Batch{}
	for i := uint64(0); i < n; i++ {
		if len(p) == 0 || p[0] > 1 {
			return nil, errBadBatch
		}
		op := batchOp{deleted: p[0] == 1}
		p = p[1:]
		var err error
		if op.key, err = field(); err != nil {
			return nil, err
		}
		if op.value, err = field(); err != nil {
			return nil, err
		}
		b.ops = append(b.ops, op)
	}
	if len(p) != 0 {
		return nil, errBadBatch
	}
	return b, nil
}
