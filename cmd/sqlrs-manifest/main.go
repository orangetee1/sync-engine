package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"

	"sync-engine/internal/manifest"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("sqlrs-manifest", flag.ContinueOnError)
	flags.SetOutput(stderr)
	server := flags.String("server", "", "manifest v1 server URL")
	root := flags.String("root", "", "stable input directory")
	required := flags.String("required", "", "JSON file selecting paths under the root")
	known := flags.String("known-mid", "", "manifest ID from a previous run")
	flags.Usage = func() {
		fmt.Fprintln(stderr, "Usage: sqlrs-manifest --server URL --root DIR --required FILE [--known-mid ID]")
		flags.PrintDefaults()
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 || *server == "" || *root == "" || *required == "" {
		flags.Usage()
		return 2
	}
	if err := deliver(ctx, *server, *root, *required, *known, stdout); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

func deliver(ctx context.Context, server, root, required, known string, stdout io.Writer) error {
	client, err := manifest.NewClient(server, os.Getenv("SQLRS_TOKEN"))
	if err != nil {
		return err
	}
	paths, err := manifest.LoadRequired(required)
	if err != nil {
		return err
	}
	result, err := client.Deliver(ctx, root, paths, known)
	if err != nil {
		return err
	}
	return json.NewEncoder(stdout).Encode(result)
}
