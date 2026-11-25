package launch

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"syscall"
	"time"
)

const materialFile = "material.dat"

func WorkerMain(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	inv, err := decode(args)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 126
	}
	if inv.Recipe.IgnoreTerm {
		signal.Ignore(syscall.SIGTERM)
	}
	if inv.Role == "tail" {
		err = runTail(inv.Recipe, stdout, stderr)
	} else {
		err = runStage(inv.Recipe, stdin, stdout, stderr)
	}
	if err != nil {
		fmt.Fprintln(stderr, "worker:", err)
		return 126
	}
	if inv.Role == "tail" {
		return 0
	}
	return inv.Recipe.ExitCode
}

func runStage(r Recipe, stdin io.Reader, stdout, stderr io.Writer) error {
	if r.HasDescendant() {
		if err := spawnTail(r, stdout, stderr); err != nil {
			return err
		}
	}

	delay(r.DelayMS)
	burnCPU(r.CPUMS)

	if r.Mode == Persist {
		if err := persist(r); err != nil {
			return err
		}
	}
	if r.UsesInput() {
		if err := consume(r, stdin, stdout, stderr); err != nil {
			return err
		}
	}
	if err := writePattern(stdout, r.StdoutBytes, r.BlockSize(), r.ChunkDelayMS, 'A'); err != nil {
		return err
	}
	if err := writePattern(stderr, r.StderrBytes, r.BlockSize(), r.ChunkDelayMS, 'a'); err != nil {
		return err
	}
	if r.Marker == "" {
		return nil
	}
	_, err := fmt.Fprintf(stdout, "\nstage:%s:%d\n", r.Marker, r.ExitCode)
	return err
}

func spawnTail(r Recipe, stdout, stderr io.Writer) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	cmd := exec.Command(exe, "worker", encode(r, "tail"))
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start tail: %w", err)
	}
	return cmd.Process.Release()
}

func runTail(r Recipe, stdout, stderr io.Writer) error {
	delay(r.TailDelayMS)
	burnCPU(r.ChildCPUMS)
	if err := writePattern(stdout, r.TailBytes, r.BlockSize(), 0, '0'); err != nil {
		return err
	}
	if err := writePattern(stderr, r.TailStderrBytes, r.BlockSize(), 0, 'a'); err != nil {
		return err
	}
	if r.Marker == "" {
		return nil
	}
	_, err := fmt.Fprintf(stdout, "\ntail:%s\n", r.Marker)
	return err
}

func consume(r Recipe, stdin io.Reader, stdout, stderr io.Writer) error {
	in := io.LimitReader(stdin, MaxBytes+1)
	h := sha256.New()
	var dst io.Writer = h
	if r.Mode == Relay {
		dst = io.MultiWriter(h, stdout)
	}
	n, err := io.Copy(dst, in)
	if err != nil {
		return err
	}
	if n > MaxBytes {
		return errors.New("input exceeds limit")
	}
	line := stdout
	if r.Mode == Relay {
		line = stderr
	}
	_, err = fmt.Fprintf(line, "input:%d:%x\n", n, h.Sum(nil))
	return err
}

func persist(r Recipe) error {
	f, err := os.OpenFile(materialFile, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	if err := writePattern(f, r.WriteBytes, r.BlockSize(), 0, 'A'); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func writePattern(dst io.Writer, n, blockSize, sleepMS int, first byte) error {
	if n == 0 {
		return nil
	}
	block := make([]byte, blockSize)
	for offset := 0; offset < n; {
		count := min(n-offset, len(block))
		for i := range block[:count] {
			block[i] = first + byte((offset+i)%10)
		}
		written, err := dst.Write(block[:count])
		offset += written
		if err != nil {
			return err
		}
		if written != count {
			return io.ErrShortWrite
		}
		if offset < n {
			delay(sleepMS)
		}
	}
	return nil
}

func delay(ms int) {
	if ms != 0 {
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}

func burnCPU(ms int) {
	if ms == 0 {
		return
	}
	begin := cpuNS()
	target := int64(ms) * int64(time.Millisecond)
	fallback := time.Now().Add(time.Duration(ms*4) * time.Millisecond)
	var sum uint64 = 17
	for time.Now().Before(fallback) {
		for i := 1; i < 5000; i++ {
			sum = (sum*6364136223846793005 + uint64(i)) ^ (sum >> 5)
		}
		if now := cpuNS(); now > 0 && now-begin >= target {
			break
		}
	}
	runtime.KeepAlive(sum)
}

func cpuNS() int64 {
	var usage syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &usage) != nil {
		return 0
	}
	return (usage.Utime.Sec+usage.Stime.Sec)*int64(time.Second) +
		(usage.Utime.Usec+usage.Stime.Usec)*int64(time.Microsecond)
}
