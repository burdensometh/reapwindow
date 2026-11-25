package settlement

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"time"
)

type Capacity struct {
	BlockSize int64  `json:"block_size"`
	Allocated uint64 `json:"allocated_bytes"`
	Available uint64 `json:"available_bytes"`
	FreeFiles uint64 `json:"free_inodes"`
	Files     uint64 `json:"inodes"`
}

type Storage struct {
	At          time.Time        `json:"at"`
	Version     int              `json:"version"`
	Capacity    Capacity         `json:"capacity"`
	Directories []UsageDirectory `json:"directories"`
	Complete    bool             `json:"complete"`
	Entries     int              `json:"entries"`
}

type UsageDirectory struct {
	Name           string `json:"name"`
	Entries        int    `json:"entries"`
	Files          int    `json:"files"`
	Bytes          uint64 `json:"bytes"`
	TemporaryFiles int    `json:"temporary_files"`
	Disappeared    int    `json:"disappeared"`
	BlockedBy      string `json:"blocked_by,omitempty"`
}

var budgetExceeded = errors.New("storage entry budget exhausted")

func (l *Ledger) Measure(ctx context.Context, maxEntries int) (Storage, error) {
	var disk syscall.Statfs_t
	if err := syscall.Statfs(l.root, &disk); err != nil {
		return Storage{}, err
	}
	report := Storage{
		At: time.Now().UTC(), Version: Version, Complete: true,
		Capacity: Capacity{
			BlockSize: disk.Bsize, Allocated: disk.Blocks * uint64(disk.Bsize),
			Available: disk.Bavail * uint64(disk.Bsize), FreeFiles: disk.Ffree, Files: disk.Files,
		},
		Directories: make([]UsageDirectory, 0, 6),
	}

	for _, name := range []string{"admitted", "progress", "history", "streams", "work", "policy"} {
		dir, err := measureOne(ctx, filepath.Join(l.root, name), maxEntries-report.Entries)
		report.Entries += dir.Entries
		if err != nil {
			dir.BlockedBy = err.Error()
			report.Complete = false
		}
		report.Directories = append(report.Directories, dir)
		if errors.Is(err, budgetExceeded) || ctx.Err() != nil {
			break
		}
	}
	return report, nil
}

func measureOne(ctx context.Context, path string, budget int) (UsageDirectory, error) {
	result := UsageDirectory{Name: filepath.Base(path)}
	err := filepath.WalkDir(path, func(current string, d fs.DirEntry, walkErr error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if errors.Is(walkErr, os.ErrNotExist) && current != path {
			result.Disappeared++
			return nil
		}
		if walkErr != nil {
			return walkErr
		}
		if current == path {
			return nil
		}
		if result.Entries == budget {
			return budgetExceeded
		}
		result.Entries++
		if !d.Type().IsRegular() {
			return nil
		}
		info, err := d.Info()
		if errors.Is(err, os.ErrNotExist) {
			result.Disappeared++
			return nil
		}
		if err != nil {
			return err
		}
		result.Files++
		if size := info.Size(); size > 0 {
			result.Bytes += uint64(size)
		}
		if matched, _ := filepath.Match(".writing-*", d.Name()); matched {
			result.TemporaryFiles++
		}
		return nil
	})
	return result, err
}

// ExportHeaders snapshots headers under one lock before a slow HTTP write.
func (l *Ledger) ExportHeaders(f Filter, maxRows int) ([]Header, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	rows := make([]Header, 0, min(maxRows, len(l.order)))
	for _, candidate := range l.order {
		if !f.Match(candidate) {
			continue
		}
		if len(rows) == maxRows {
			return rows, true
		}
		rows = append(rows, candidate)
	}
	return slices.Clip(rows), false
}
