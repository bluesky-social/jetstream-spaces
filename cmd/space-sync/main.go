package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/spaces"
	"github.com/bluesky-social/jetstream/archive"
	"github.com/bluesky-social/space-sync/spacesync"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/urfave/cli/v3"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	context.AfterFunc(ctx, stop)
	if err := newApp().Run(ctx, os.Args); err != nil {
		fmt.Fprintf(os.Stderr, "space-sync: %v\n", err)
		os.Exit(1)
	}
}

func newApp() *cli.Command {
	return &cli.Command{
		Name:  "space-sync",
		Usage: "backfill every known app space into one Jetstream-compatible archive and live stream",
		Description: "The app owns discovery and public signed-notification ingress. " +
			"This private service retains a durable local archive and serves the standard space-aware Jetstream client. " +
			"The host app provides user-delegated authorization through a shared broker secret; " +
			"space-sync holds no OAuth sessions or app client keys.",
		Writer:    os.Stderr,
		ErrWriter: os.Stderr,
		Flags: []cli.Flag{
			&cli.StringFlag{Name: "app-url", Value: "http://127.0.0.1:3000", Usage: "private root app URL serving the catalogue and authorization provider"},
			&cli.StringFlag{Name: "listen", Value: "127.0.0.1:3002", Usage: "private listener for archive, live stream, status and signed notifications"},
			&cli.StringFlag{Name: "data-dir", Value: "./data/space-sync", Sources: cli.EnvVars("SPACE_SYNC_DATA_DIR"), Usage: "durable local segments, source state and verified staging directory"},
			&cli.StringFlag{Name: "debug-listen", Sources: cli.EnvVars("SPACE_SYNC_DEBUG_LISTEN"), Usage: "optional private metrics/debug listener"},
			&cli.StringFlag{Name: "log-level", Value: "info", Sources: cli.EnvVars("SPACE_SYNC_LOG_LEVEL"), Usage: "log level: debug, info, warn, error"},
			&cli.StringFlag{Name: "public-jetstream-url", Required: true, Sources: cli.EnvVars("SPACE_SYNC_PUBLIC_JETSTREAM_URL"), Usage: "canonical root public-network Jetstream endpoint for genuine account updates"},
			&cli.DurationFlag{Name: "reconcile-interval", Value: time.Minute, Usage: "positive catalogue and writer reconciliation interval"},
			&cli.StringFlag{Name: "broker-token-file", Sources: cli.EnvVars("SPACE_SYNC_BROKER_TOKEN_FILE"), Usage: "file containing the shared broker secret"},
			&cli.IntFlag{Name: "max-concurrent-spaces", Value: 256, Usage: "maximum concurrent space operations"},
			&cli.IntFlag{Name: "max-concurrent-per-host", Value: 16, Usage: "maximum concurrent operations for one upstream host"},
			&cli.IntFlag{Name: "max-acquisitions-per-second", Value: 100, Usage: "maximum credential acquisitions per second, including startup"},
			&cli.IntFlag{Name: "did-cache-size", Value: 250000, Usage: "maximum cached DID and handle entries"},
			&cli.DurationFlag{Name: "full-inventory-interval", Value: 24 * time.Hour, Usage: "interval between complete inventories for writer withdrawal"},
			&cli.StringFlag{Name: "plc-url", Usage: "optional configured PLC directory root URL"},
			&cli.BoolFlag{Name: "allow-loopback-upstreams", Usage: "explicit development-only exception for HTTP loopback PDS, authority and public-stream fixtures"},
			&cli.BoolFlag{Name: "relay-only", Sources: cli.EnvVars("SPACE_SYNC_RELAY_ONLY"), Usage: "skip proactive backfill: register for notifications from every space and relay verified writes from notified writers onward"},
		},
		Action: runSync,
	}
}

func runSync(ctx context.Context, cmd *cli.Command) error {
	if cmd.Args().Len() != 0 {
		return fmt.Errorf("unexpected arguments")
	}
	appURL, err := spacesync.LocalRootURL(cmd.String("app-url"))
	if err != nil {
		return fmt.Errorf("invalid --app-url: %w", err)
	}
	if err := spacesync.ValidateLocalListen(cmd.String("listen")); err != nil {
		return fmt.Errorf("invalid --listen: %w", err)
	}
	if address := cmd.String("debug-listen"); address != "" {
		if err := spacesync.ValidateLocalListen(address); err != nil {
			return fmt.Errorf("invalid --debug-listen: %w", err)
		}
	}
	interval := cmd.Duration("reconcile-interval")
	if interval <= 0 {
		return fmt.Errorf("--reconcile-interval must be positive")
	}
	if cmd.String("data-dir") == "" {
		return fmt.Errorf("--data-dir must not be empty")
	}
	for _, name := range []string{"max-concurrent-spaces", "max-concurrent-per-host", "max-acquisitions-per-second", "did-cache-size"} {
		if cmd.Int(name) <= 0 {
			return fmt.Errorf("--%s must be positive", name)
		}
	}
	if cmd.Duration("full-inventory-interval") <= 0 {
		return fmt.Errorf("--full-inventory-interval must be positive")
	}
	publicURL, err := rootURL(cmd.String("public-jetstream-url"))
	if err != nil {
		return fmt.Errorf("invalid --public-jetstream-url: %w", err)
	}
	const brokerFileError = "--broker-token-file (SPACE_SYNC_BROKER_TOKEN_FILE) must name a file that contains the broker secret"
	secret, err := os.ReadFile(cmd.String("broker-token-file"))
	if err != nil || len(strings.TrimSpace(string(secret))) == 0 {
		return errors.New(brokerFileError)
	}
	authorization, err := spacesync.NewHTTPAuthorizationSource(appURL, strings.TrimSpace(string(secret)))
	if err != nil {
		return err
	}
	client := spacesync.DefaultHTTPClient(cmd.Bool("allow-loopback-upstreams"))
	var logLevel slog.Level
	if err := logLevel.UnmarshalText([]byte(cmd.String("log-level"))); err != nil {
		return fmt.Errorf("invalid --log-level: %w", err)
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: logLevel}))
	slog.SetDefault(logger)
	registry := prometheus.NewRegistry()
	dir := identity.NewDefaultDirectory(cmd.Int("did-cache-size"))
	base := dir.Inner.(*identity.BaseDirectory)
	// Keep the default resolver and cache, but apply the source network policy to
	// DID, handle and PLC HTTP traffic too, including the explicit fixture opt-in.
	base.HTTPClient = *client
	base.PLCClient = client
	if configured := cmd.String("plc-url"); configured != "" {
		plcURL, err := rootURL(configured)
		if err != nil {
			return fmt.Errorf("invalid --plc-url: %w", err)
		}
		base.PLCURL = plcURL.String()
	}
	source, err := spacesync.New(spacesync.Options{
		Directory:                dir,
		Authorization:            authorization,
		Client:                   spaces.NewClient(spaces.ClientOptions{Directory: dir, HTTPClient: client}),
		AppURL:                   appURL.String(),
		DataDir:                  cmd.String("data-dir"),
		ReconcileInterval:        interval,
		PublicJetstreamURL:       publicURL.String(),
		AllowLoopback:            cmd.Bool("allow-loopback-upstreams"),
		Diagnostics:              os.Stderr,
		MaxConcurrentSpaces:      cmd.Int("max-concurrent-spaces"),
		MaxConcurrentPerHost:     cmd.Int("max-concurrent-per-host"),
		MaxAcquisitionsPerSecond: cmd.Int("max-acquisitions-per-second"),
		FullInventoryInterval:    cmd.Duration("full-inventory-interval"),
		RelayOnly:                cmd.Bool("relay-only"),
		MetricsRegisterer:        registry,
		Logger:                   logger,
	})
	if err != nil {
		return err
	}
	runtime, err := archive.New(archive.Config{
		DataDir:         cmd.String("data-dir"),
		Addr:            cmd.String("listen"),
		DebugAddr:       cmd.String("debug-listen"),
		MetricsRegistry: registry,
		LogLevel:        cmd.String("log-level"),
		LogOutput:       os.Stderr,
		Upstream:        source,
		Routes:          source.Routes(),
	})
	if err != nil {
		return err
	}
	runErr := runtime.Run(ctx)
	closeErr := runtime.Close()
	if errors.Is(runErr, context.Canceled) && ctx.Err() != nil {
		runErr = nil
	}
	return errors.Join(runErr, closeErr)
}

func rootURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return nil, fmt.Errorf("expected an absolute root http or https URL without credentials, query, or fragment")
	}
	u.Path = ""
	return u, nil
}
