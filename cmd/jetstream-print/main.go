package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/bluesky-social/space-sync/jetstream"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "jetstream-print: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("jetstream-print", flag.ContinueOnError)
	host := flags.String("host", "http://127.0.0.1:3002", "Spaces root endpoint; use -public for public Jetstream")
	snapshotOnly := flags.Bool("snapshot-only", false, "print the complete sealed archive and exit; excludes active, unsealed events")
	public := flags.Bool("public", false, "use public Jetstream endpoints instead of Spaces endpoints")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}

	options := []jetstream.Option{jetstream.WithAfterSeq(0)}
	if !*public {
		options = append(options, jetstream.WithSpaces())
	}
	if *snapshotOnly {
		options = append(options, jetstream.WithSnapshotOnly())
	}
	client, err := jetstream.Subscribe(*host, options...)
	if err != nil {
		return err
	}
	defer func() { _ = client.Close() }()

	output := bufio.NewWriterSize(os.Stdout, 64*1024)
	encoder := json.NewEncoder(output)
	for batch, err := range client.Events(ctx) {
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if errors.Is(err, jetstream.ErrFatal) {
				return err
			}
			fmt.Fprintf(os.Stderr, "jetstream-print: %v\n", err)
			continue
		}
		for _, event := range batch.Events() {
			if err := encoder.Encode(event); err != nil {
				return fmt.Errorf("writing event %d: %w", event.Seq, err)
			}
		}
		if err := output.Flush(); err != nil {
			return fmt.Errorf("flushing events: %w", err)
		}
	}
	return nil
}
