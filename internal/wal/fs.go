package wal

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"
)

// File is the part of a file the log uses.
type File interface {
	io.ReaderAt
	io.WriterAt
	Truncate(size int64) error
	Sync() error
	Close() error
}

// FS is one directory. Production code uses the operating system; the tests and
// the simulator use MemFS, which can fail or lose power at any operation.
type FS interface {
	List() ([]string, error)
	Open(name string) (File, int64, error)
	Create(name string) (File, error)
	Remove(name string) error
	SyncDir() error
}

type osFS struct{ dir string }

func (o osFS) List() ([]string, error) {
	ents, err := os.ReadDir(o.dir)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range ents {
		if !e.IsDir() {
			out = append(out, e.Name())
		}
	}
	return out, nil
}

func (o osFS) Open(name string) (File, int64, error) {
	f, err := os.OpenFile(filepath.Join(o.dir, name), os.O_RDWR, 0o644)
	if err != nil {
		return nil, 0, err
	}
	fi, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, 0, err
	}
	return f, fi.Size(), nil
}

func (o osFS) Create(name string) (File, error) {
	return os.OpenFile(filepath.Join(o.dir, name), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
}

func (o osFS) Remove(name string) error { return os.Remove(filepath.Join(o.dir, name)) }

func (o osFS) SyncDir() error {
	d, err := os.Open(o.dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// ErrInjected is returned by every MemFS operation after the kill point.
var ErrInjected = errors.New("injected storage error")

// MemFS is a directory in memory which separates what was written from what was
// made durable.
type MemFS struct {
	files   map[string]*memFile
	durable map[string]*memFile // directory entries that survive a power loss
	budget  int                 // operations left before the kill point, -1: no kill point
	Ops     int                 // changing operations performed
}

type memFile struct {
	fs     *MemFS
	data   []byte
	synced []byte
}

// NewMemFS returns an empty directory.
func NewMemFS() *MemFS {
	return &MemFS{files: map[string]*memFile{}, durable: map[string]*memFile{}, budget: -1}
}

// KillAfter lets n more changing operations succeed; all later ones fail.
func (m *MemFS) KillAfter(n int) { m.budget = n }

// Reboot makes the directory usable again after a kill. If power was lost, every
// file falls back to its last synced content, plus as many of the unsynced
// trailing bytes as keep allows, and unsynced directory changes are undone.
func (m *MemFS) Reboot(powerLoss bool, keep func(unsynced int) int) {
	m.budget = -1
	if !powerLoss {
		return
	}
	m.files = map[string]*memFile{}
	for name, f := range m.durable {
		data := append([]byte(nil), f.synced...)
		if extra := len(f.data) - len(f.synced); extra > 0 {
			data = append(data, f.data[len(f.synced):len(f.synced)+keep(extra)]...)
		}
		f.data, f.synced = data, append([]byte(nil), data...)
		m.files[name] = f
	}
}

func (m *MemFS) spend() error {
	if m.budget == 0 {
		return ErrInjected
	}
	if m.budget > 0 {
		m.budget--
	}
	m.Ops++
	return nil
}

// Touch stands for one operation on a neighbouring file, such as the atomic
// replacement of the hard state.
func (m *MemFS) Touch() error { return m.spend() }

func (m *MemFS) List() ([]string, error) {
	var out []string
	for name := range m.files {
		out = append(out, name)
	}
	sort.Strings(out)
	return out, nil
}

func (m *MemFS) Open(name string) (File, int64, error) {
	f := m.files[name]
	if f == nil {
		return nil, 0, os.ErrNotExist
	}
	return f, int64(len(f.data)), nil
}

func (m *MemFS) Create(name string) (File, error) {
	if err := m.spend(); err != nil {
		return nil, err
	}
	f := &memFile{fs: m}
	m.files[name] = f
	return f, nil
}

func (m *MemFS) Remove(name string) error {
	if err := m.spend(); err != nil {
		return err
	}
	delete(m.files, name)
	return nil
}

func (m *MemFS) SyncDir() error {
	if err := m.spend(); err != nil {
		return err
	}
	m.durable = map[string]*memFile{}
	for name, f := range m.files {
		m.durable[name] = f
	}
	return nil
}

func (f *memFile) ReadAt(p []byte, off int64) (int, error) {
	if off > int64(len(f.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// WriteAt performs half of the write that meets the kill point.
func (f *memFile) WriteAt(p []byte, off int64) (int, error) {
	err := f.fs.spend()
	if err != nil {
		p = p[:len(p)/2]
	}
	if need := off + int64(len(p)); need > int64(len(f.data)) {
		f.data = append(f.data, make([]byte, need-int64(len(f.data)))...)
	}
	n := copy(f.data[off:], p)
	return n, err
}

func (f *memFile) Truncate(size int64) error {
	if err := f.fs.spend(); err != nil {
		return err
	}
	if size < int64(len(f.data)) {
		f.data = f.data[:size:size]
	}
	return nil
}

func (f *memFile) Sync() error {
	if err := f.fs.spend(); err != nil {
		return err
	}
	f.synced = append(f.synced[:0:0], f.data...)
	return nil
}

func (f *memFile) Close() error { return nil }
