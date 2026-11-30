package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"sync-engine/internal/server"
)

func credentials(file string) (map[string]string, error) {
	if file == "" {
		token := os.Getenv("SQLRS_TOKEN")
		if token == "" {
			return nil, errors.New("set SQLRS_TOKEN or supply -auth-file with user tokens")
		}
		return map[string]string{"local": token}, nil
	}
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	var tokens map[string]string
	if err := json.Unmarshal(data, &tokens); err != nil {
		return nil, fmt.Errorf("read user tokens: %w", err)
	}
	return tokens, nil
}

func run() error {
	listen := flag.String("listen", "127.0.0.1:8080", "HTTP listen address")
	data := flag.String("data", "", "dedicated persistent state directory (required)")
	auth := flag.String("auth-file", "", "JSON map of user names to bearer tokens (default: SQLRS_TOKEN for user local)")
	flag.Parse()
	if flag.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}
	tokens, err := credentials(*auth)
	if err != nil {
		return err
	}
	s, err := server.Open(*data, tokens)
	if err != nil {
		return err
	}
	defer s.Close()
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	log.Printf("serving manifest v1 on %s", listener.Addr())
	httpServer := &http.Server{Handler: s, ReadHeaderTimeout: 10 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	drained := make(chan error, 1)
	go func() {
		<-ctx.Done()
		drained <- httpServer.Shutdown(context.Background())
	}()
	if err := httpServer.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return <-drained
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
