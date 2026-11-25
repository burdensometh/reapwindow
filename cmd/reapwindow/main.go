package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"reapwindow/internal/control"
	"reapwindow/internal/launch"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: reapwindow serve [options]")
		os.Exit(2)
	}

	switch os.Args[1] {
	case "worker":
		os.Exit(launch.WorkerMain(os.Args[2:], os.Stdin, os.Stdout, os.Stderr))
	case "serve":
		if err := serve(os.Args[2:]); err != nil {
			log.Print(err)
			os.Exit(1)
		}
	default:
		fmt.Fprintln(os.Stderr, "unknown command", os.Args[1])
		os.Exit(2)
	}
}

func serve(args []string) error {
	flags := flag.NewFlagSet("serve", flag.ContinueOnError)
	state := flags.String("state", "var/reapwindow", "private ledger directory")
	listen := flags.String("listen", "127.0.0.1:7080", "loopback address, port 0 selects a free port")
	parallel := flags.Int("parallel", 16, "maximum direct processes")
	poll := flags.Duration("poll", 30*time.Millisecond, "process sampling cadence")
	capture := flags.Int("preview", 8192, "maximum retained bytes per stream")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}

	host, _, err := net.SplitHostPort(*listen)
	if err != nil {
		return err
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return errors.New("listen address must use a loopback IP")
	}

	engine, err := control.Open(control.Config{
		StateDir:     *state,
		Parallel:     *parallel,
		Poll:         *poll,
		PreviewBytes: *capture,
	})
	if err != nil {
		return err
	}
	defer engine.Close()

	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}

	app := &http.Server{
		Handler:           engine.Handler(),
		ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout:       8 * time.Second,
		WriteTimeout:      12 * time.Second,
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    16 * 1024,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	done := make(chan error, 1)

	go func() {
		done <- app.Serve(listener)
	}()

	fmt.Printf("REAPWINDOW_LISTEN http://%s\n", listener.Addr().String())
	select {
	case err = <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		err = app.Shutdown(shutdown)
		if err != nil {
			app.Close()
		}
		if serveErr := <-done; !errors.Is(serveErr, http.ErrServerClosed) {
			return serveErr
		}
		if err != nil {
			return fmt.Errorf("shutdown %s: %w", strings.TrimSpace(listener.Addr().String()), err)
		}
		return nil
	}
}
