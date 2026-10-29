package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/spaces"
	"github.com/bluesky-social/jetstream/archive"
	"github.com/bluesky-social/space-sync/identitycache"
	"github.com/bluesky-social/space-sync/localnet"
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
		Description: "The app connects over a local authenticated WebSocket to supply its catalogue and delegated authorization. " +
			"space-sync receives signed authority notifications on a separate public listener and retains a private archive. " +
			"space-sync holds no OAuth sessions or app client keys.",
		Writer:    os.Stderr,
		ErrWriter: os.Stderr,
		Flags: []cli.Flag{
			&cli.StringFlag{Name: "app-listen", Value: "127.0.0.1:3003", Sources: cli.EnvVars("SPACE_SYNC_APP_LISTEN"), Usage: "local listener for the app WebSocket"},
			&cli.StringFlag{Name: "notification-listen", Value: ":3004", Sources: cli.EnvVars("SPACE_SYNC_NOTIFICATION_LISTEN"), Usage: "public HTTP listener for DID discovery and signed authority callbacks"},
			&cli.StringFlag{Name: "public-origin", Required: true, Sources: cli.EnvVars("SPACE_SYNC_PUBLIC_ORIGIN"), Usage: "public HTTPS DNS origin used to derive the notification identity and publish its DID document"},
			&cli.StringFlag{Name: "listen", Value: "127.0.0.1:3002", Usage: "private listener for archive, live stream and status"},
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
	for _, name := range []string{"listen", "app-listen"} {
		if err := localnet.ValidateLocalListen(cmd.String(name)); err != nil {
			return fmt.Errorf("invalid --%s: %w", name, err)
		}
	}
	if address := cmd.String("debug-listen"); address != "" {
		if err := localnet.ValidateLocalListen(address); err != nil {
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
	publicURL, err := localnet.RootURL(cmd.String("public-jetstream-url"))
	if err != nil {
		return fmt.Errorf("invalid --public-jetstream-url: %w", err)
	}
	const brokerFileError = "--broker-token-file (SPACE_SYNC_BROKER_TOKEN_FILE) must name a file that contains the broker secret"
	secret, err := os.ReadFile(cmd.String("broker-token-file"))
	if err != nil || len(strings.TrimSpace(string(secret))) == 0 {
		return errors.New(brokerFileError)
	}
	client := spacesync.DefaultHTTPClient(cmd.Bool("allow-loopback-upstreams"))
	var logLevel slog.Level
	if err := logLevel.UnmarshalText([]byte(cmd.String("log-level"))); err != nil {
		return fmt.Errorf("invalid --log-level: %w", err)
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: logLevel}))
	slog.SetDefault(logger)
	registry := prometheus.NewRegistry()
	dir := identitycache.NewDefaultDirectory(cmd.Int("did-cache-size"))
	base := dir.Inner.(*identity.BaseDirectory)
	// Keep the default resolver and cache, but apply the source network policy to
	// DID, handle and PLC HTTP traffic too, including the explicit fixture opt-in.
	base.HTTPClient = *client
	base.PLCClient = client
	if configured := cmd.String("plc-url"); configured != "" {
		plcURL, err := localnet.RootURL(configured)
		if err != nil {
			return fmt.Errorf("invalid --plc-url: %w", err)
		}
		base.PLCURL = plcURL.String()
	}
	source, err := spacesync.New(spacesync.Options{
		Directory:                dir,
		BrokerSecret:             strings.TrimSpace(string(secret)),
		PublicOrigin:             cmd.String("public-origin"),
		Client:                   spaces.NewClient(spaces.ClientOptions{Directory: dir, HTTPClient: client}),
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
	defer func() { _ = source.Close() }()
	appListener, err := net.Listen("tcp", cmd.String("app-listen"))
	if err != nil {
		return fmt.Errorf("opening app listener: %w", err)
	}
	defer func() { _ = appListener.Close() }()
	notificationListener, err := net.Listen("tcp", cmd.String("notification-listen"))
	if err != nil {
		return fmt.Errorf("opening notification listener: %w", err)
	}
	defer func() { _ = notificationListener.Close() }()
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
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	appMux := http.NewServeMux()
	for _, route := range source.AppRoutes() {
		appMux.Handle(route.Pattern, route.Handler)
	}
	notificationMux := http.NewServeMux()
	for _, route := range source.PublicRoutes() {
		notificationMux.Handle(route.Pattern, route.Handler)
	}
	servers := []*http.Server{
		{Handler: appMux, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute, MaxHeaderBytes: 16 << 10},
		{Handler: notificationMux, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: time.Minute, MaxHeaderBytes: 16 << 10},
	}
	listeners := []net.Listener{appListener, notificationListener}
	serverErrors := make(chan error, len(servers))
	var wg sync.WaitGroup
	for i, server := range servers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := server.Serve(listeners[i]); err != nil && !errors.Is(err, http.ErrServerClosed) {
				serverErrors <- err
				cancel()
			}
		}()
	}
	logger.Info("HTTP listeners started", "app", appListener.Addr().String(), "notifications", notificationListener.Addr().String(), "archive", cmd.String("listen"))
	runErr := runtime.Run(ctx)
	cancel()
	sourceCloseErr := source.Close()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	var shutdownErr error
	for _, server := range servers {
		if err := server.Shutdown(shutdownCtx); err != nil {
			shutdownErr = errors.Join(shutdownErr, err)
			_ = server.Close()
		}
	}
	wg.Wait()
	close(serverErrors)
	for err := range serverErrors {
		shutdownErr = errors.Join(shutdownErr, err)
	}
	closeErr := runtime.Close()
	if errors.Is(runErr, context.Canceled) && ctx.Err() != nil {
		runErr = nil
	}
	return errors.Join(runErr, sourceCloseErr, closeErr, shutdownErr)
}
