package settlement

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"reapwindow/internal/drain"
	"reapwindow/internal/stages"
)

func (l *Ledger) Workdir(id, key string) (string, error) {
	if !ValidID(id) || !stages.ValidKey(key) {
		return "", errors.New("invalid work identity")
	}
	dir := filepath.Join(l.root, "work", id, key)
	return dir, os.MkdirAll(dir, 0700)
}

func (l *Ledger) ReleaseWork(id string) error {
	if !ValidID(id) {
		return errors.New("invalid work identity")
	}
	return os.RemoveAll(filepath.Join(l.root, "work", id))
}

// StartedStages reports the stage keys that left a private workspace behind,
// which is durable evidence the stage began before the service stopped.
func (l *Ledger) StartedStages(id string) (map[string]bool, error) {
	if !ValidID(id) {
		return nil, os.ErrNotExist
	}
	entries, err := os.ReadDir(filepath.Join(l.root, "work", id))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	started := make(map[string]bool, len(entries))
	for _, entry := range entries {
		if entry.IsDir() && stages.ValidKey(entry.Name()) {
			started[entry.Name()] = true
		}
	}
	return started, nil
}

func (l *Ledger) artifactPath(id, key string, stream drain.Stream) (string, error) {
	if !ValidID(id) || !stages.ValidKey(key) || !stream.Valid() {
		return "", os.ErrNotExist
	}
	return filepath.Join(l.root, "streams", id, key, string(stream)+".bin"), nil
}

func (l *Ledger) StoreArtifacts(id, key string, p drain.Pair) (ArtifactPair, error) {
	a, err := l.StoreArtifact(id, key, p.Stdout)
	if err != nil {
		return ArtifactPair{}, err
	}
	b, err := l.StoreArtifact(id, key, p.Stderr)
	if err != nil {
		return ArtifactPair{}, err
	}
	return ArtifactPair{Stdout: a, Stderr: b}, nil
}

func (l *Ledger) StoreArtifact(id, key string, stream drain.Snapshot) (Artifact, error) {
	path, err := l.artifactPath(id, key, stream.Stream)
	if err != nil {
		return Artifact{}, err
	}
	if stream.Offset < 0 || stream.Bytes-stream.Offset != int64(len(stream.Preview)) {
		return Artifact{}, errors.New("inconsistent stream range")
	}
	if len(stream.Preview) > maxPreview {
		return Artifact{}, errors.New("stream preview exceeds bound")
	}

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return Artifact{}, err
	}
	for _, parent := range []string{filepath.Dir(dir), filepath.Dir(filepath.Dir(dir))} {
		if err := syncDirectory(parent); err != nil {
			return Artifact{}, err
		}
	}

	if err := atomicFile(path, func(f *os.File) error {
		_, err := io.Copy(f, bytes.NewReader(stream.Preview))
		return err
	}); err != nil {
		return Artifact{}, err
	}
	sum := sha256.Sum256(stream.Preview)
	return Artifact{Offset: stream.Offset, Length: len(stream.Preview), SHA256: hex.EncodeToString(sum[:])}, nil
}

func (l *Ledger) ReadArtifact(id, key string, stream drain.Stream, expected Artifact) ([]byte, error) {
	if expected.SHA256 == "" {
		return nil, os.ErrNotExist
	}
	if err := validateArtifact(expected); err != nil {
		return nil, err
	}
	path, err := l.artifactPath(id, key, stream)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	data, err := io.ReadAll(io.LimitReader(f, int64(expected.Length)+1))
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(data)
	if len(data) != expected.Length || hex.EncodeToString(sum[:]) != expected.SHA256 {
		return nil, fmt.Errorf("artifact %s/%s/%s does not match receipt digest", id, key, stream)
	}
	return data, nil
}
