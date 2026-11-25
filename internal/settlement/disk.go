package settlement

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

const (
	maxJSON    = 16 * 1024 * 1024
	maxPreview = 65536
)

func openLock(root string) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(root, ".owner"), os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("state is already open: %w", err)
	}
	return f, nil
}

func readJSON[T any](path string) (T, error) {
	var result T
	file, err := os.Open(path)
	if err != nil {
		return result, err
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return result, err
	}
	if !info.Mode().IsRegular() || info.Size() > maxJSON {
		return result, fmt.Errorf("%s: invalid record file", filepath.Base(path))
	}
	d := json.NewDecoder(io.LimitReader(file, maxJSON+1))
	if err := d.Decode(&result); err != nil {
		return result, fmt.Errorf("%s: %w", filepath.Base(path), err)
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return result, fmt.Errorf("%s: unexpected trailing record data", filepath.Base(path))
	}
	return result, nil
}

func writeJSON(path string, v any) error {
	return atomicFile(path, func(f *os.File) error {
		enc := json.NewEncoder(f)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(v); err != nil {
			return err
		}
		size, err := f.Seek(0, io.SeekCurrent)
		if err != nil {
			return err
		}
		if size > maxJSON {
			return errors.New("record exceeds size limit")
		}
		return nil
	})
}

func atomicFile(path string, write func(*os.File) error) error {
	parent := filepath.Dir(path)
	f, err := os.CreateTemp(parent, ".writing-*")
	if err != nil {
		return err
	}
	staging := f.Name()
	defer os.Remove(staging)

	if err := write(f); err != nil {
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
	if err := os.Rename(staging, path); err != nil {
		return err
	}
	return syncDirectory(parent)
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func scanDir(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			continue
		}
		id, ok := strings.CutSuffix(entry.Name(), ".json")
		if ok && ValidID(id) {
			ids = append(ids, id)
		}
	}
	return ids, nil
}

func removeRecord(path string) error {
	err := os.Remove(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(path))
}
