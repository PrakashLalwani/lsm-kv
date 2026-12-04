package lsmkv

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/PrakashLalwani/lsm-kv/vfs"
)

// The MANIFEST names the live SSTables (newest first) and the oldest WAL
// whose contents are not yet in an SSTable. It is never edited in place: a
// new version is written to MANIFEST.tmp, fsynced, renamed over MANIFEST, and
// then the directory is fsynced so the rename itself is durable.
//
// On disk: | crc32c of body (4) | body length (4) | JSON body |
type manifest struct {
	NextFile  uint64          `json:"next_file"`
	LogNumber uint64          `json:"log_number"`
	Tables    []manifestTable `json:"tables"`
}

type manifestTable struct {
	Num  uint64 `json:"num"`
	Size int64  `json:"size"`
}

const (
	manifestName = "MANIFEST"
	manifestTmp  = "MANIFEST.tmp"
)

// ErrCorrupt reports on-disk state that fails validation.
var ErrCorrupt = errors.New("lsmkv: corrupt database")

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func writeManifest(fsys vfs.FS, dir string, m *manifest) error {
	body, err := json.Marshal(m)
	if err != nil {
		return err
	}
	buf := binary.LittleEndian.AppendUint32(nil, crc32.Checksum(body, castagnoli))
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(body)))
	buf = append(buf, body...)

	tmp := filepath.Join(dir, manifestTmp)
	f, err := fsys.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(buf); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := fsys.Rename(tmp, filepath.Join(dir, manifestName)); err != nil {
		return err
	}
	return fsys.SyncDir(dir)
}

// readManifest returns nil, nil when there is no MANIFEST yet.
func readManifest(fsys vfs.FS, dir string) (*manifest, error) {
	f, err := fsys.Open(filepath.Join(dir, manifestName))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	buf := make([]byte, size)
	if n, err := f.ReadAt(buf, 0); n < len(buf) {
		return nil, fmt.Errorf("lsmkv: reading manifest: %w", err)
	}
	if len(buf) < 8 || int(binary.LittleEndian.Uint32(buf[4:])) != len(buf)-8 {
		return nil, fmt.Errorf("%w: manifest length", ErrCorrupt)
	}
	body := buf[8:]
	if crc32.Checksum(body, castagnoli) != binary.LittleEndian.Uint32(buf) {
		return nil, fmt.Errorf("%w: manifest checksum", ErrCorrupt)
	}
	m := &manifest{}
	if err := json.Unmarshal(body, m); err != nil {
		return nil, fmt.Errorf("%w: manifest: %v", ErrCorrupt, err)
	}
	return m, nil
}

func walName(num uint64) string   { return fmt.Sprintf("%06d.wal", num) }
func tableName(num uint64) string { return fmt.Sprintf("%06d.sst", num) }

// parseName recognises "NNNNNN.wal" and "NNNNNN.sst".
func parseName(name string) (num uint64, ext string, ok bool) {
	base, ext, found := strings.Cut(name, ".")
	if !found || (ext != "wal" && ext != "sst") {
		return 0, "", false
	}
	num, err := strconv.ParseUint(base, 10, 64)
	return num, ext, err == nil
}
