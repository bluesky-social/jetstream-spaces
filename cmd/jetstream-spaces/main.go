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
	"syscall"
	"time"

	"github.com/bluesky-social/jetstream-spaces/identitycache"
	"github.com/bluesky-social/jetstream-spaces/internal/appwire"
	"github.com/bluesky-social/jetstream-spaces/jetstream/archive"
	"github.com/bluesky-social/jetstream-spaces/jetstreamspaces"
	"github.com/bluesky-social/jetstream-spaces/spaces"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/urfave/cli/v3"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	context.AfterFunc(ctx, stop) // Unregister signal handling after first interrupt so a second signal exits immediately.
	if err := newApp().Run(ctx, os.Args); err != nil {
		fmt.Fprintf(os.Stderr, "jetstream-spaces: %v\n", err)
		os.Exit(1)
	}
}

func newApp() *cli.Command {
	return &cli.Command{
		Name:  "jetstream-spaces",
		Usage: "backfill every known app space into one Jetstream-shaped archive and live stream",
		Description: "The app connects over a local authenticated WebSocket to supply its catalogue and delegated authorization. " +
			"jetstream-spaces receives token-authenticated authority callbacks on a separate public listener and retains a private archive. " +
			"jetstream-spaces holds no OAuth sessions or app client keys.",
		Writer:    os.Stderr,
		ErrWriter: os.Stderr,
		Flags: []cli.Flag{
			&cli.StringFlag{Name: "notification-listen", Value: ":3004", Sources: cli.EnvVars("JETSTREAM_SPACES_NOTIFICATION_LISTEN"), Usage: "public HTTP listener for registration confirmation and token callbacks"},
			&cli.StringFlag{Name: "public-origin", Required: true, Sources: cli.EnvVars("JETSTREAM_SPACES_PUBLIC_ORIGIN"), Usage: "public HTTPS origin registered for notification callbacks"},
			&cli.StringFlag{Name: "addr", Aliases: []string{"listen"}, Value: "127.0.0.1:3002", Sources: cli.EnvVars("JETSTREAM_SPACES_ADDR"), Usage: "private listener for app control, archive, live stream and status"},
			&cli.StringFlag{Name: "data-dir", Value: "./data/jetstream-spaces", Sources: cli.EnvVars("JETSTREAM_SPACES_DATA_DIR"), Usage: "durable local segments, source state and verified staging directory"},
			&cli.StringFlag{Name: "debug-addr", Aliases: []string{"debug-listen"}, Sources: cli.EnvVars("JETSTREAM_SPACES_DEBUG_ADDR", "JETSTREAM_SPACES_DEBUG_LISTEN"), Usage: "optional private metrics/debug listener"},
			&cli.StringFlag{Name: "log-level", Value: "info", Sources: cli.EnvVars("JETSTREAM_SPACES_LOG_LEVEL"), Usage: "log level: debug, info, warn, error"},
			&cli.StringFlag{Name: "public-jetstream-url", Required: true, Sources: cli.EnvVars("JETSTREAM_SPACES_PUBLIC_JETSTREAM_URL"), Usage: "canonical root public-network Jetstream endpoint for genuine account updates"},
			&cli.DurationFlag{Name: "reconcile-interval", Value: time.Minute, Sources: cli.EnvVars("JETSTREAM_SPACES_RECONCILE_INTERVAL"), Usage: "positive catalogue and writer reconciliation interval"},
			&cli.StringFlag{Name: "broker-token-file", Sources: cli.EnvVars("JETSTREAM_SPACES_BROKER_TOKEN_FILE"), Usage: "file containing the shared broker secret"},
			&cli.IntFlag{Name: "max-concurrent-spaces", Value: 256, Sources: cli.EnvVars("JETSTREAM_SPACES_MAX_CONCURRENT_SPACES"), Usage: "maximum concurrent space operations"},
			&cli.IntFlag{Name: "max-concurrent-per-host", Value: 16, Sources: cli.EnvVars("JETSTREAM_SPACES_MAX_CONCURRENT_PER_HOST"), Usage: "maximum concurrent operations for one upstream host"},
			&cli.IntFlag{Name: "max-acquisitions-per-second", Value: 100, Sources: cli.EnvVars("JETSTREAM_SPACES_MAX_ACQUISITIONS_PER_SECOND"), Usage: "maximum credential acquisitions per second, including startup"},
			&cli.IntFlag{Name: "did-cache-size", Value: 250000, Sources: cli.EnvVars("JETSTREAM_SPACES_DID_CACHE_SIZE"), Usage: "maximum cached DID and handle entries"},
			&cli.DurationFlag{Name: "full-inventory-interval", Value: 24 * time.Hour, Sources: cli.EnvVars("JETSTREAM_SPACES_FULL_INVENTORY_INTERVAL"), Usage: "interval between complete inventories for writer withdrawal"},
			&cli.StringFlag{Name: "plc-url", Sources: cli.EnvVars("JETSTREAM_SPACES_PLC_URL"), Usage: "optional configured PLC directory root URL"},
			// Intentionally CLI-only: enabling loopback/HTTP upstreams weakens SSRF protections and should require an explicit command-line flag.
			&cli.BoolFlag{Name: "allow-loopback-upstreams", Usage: "explicit development-only exception for HTTP loopback PDS, authority and public-stream fixtures, and an http://localhost:<port> public origin"},
			&cli.BoolFlag{Name: "relay-only", Sources: cli.EnvVars("JETSTREAM_SPACES_RELAY_ONLY"), Usage: "skip proactive backfill: register for notifications from every space and relay verified writes from notified writers onward"},
		},
		Action: runSync,
	}
}

func runSync(ctx context.Context, cmd *cli.Command) error {
	if cmd.Args().Len() != 0 {
		return fmt.Errorf("unexpected arguments")
	}
	listenLocal, err := appwire.ValidateListenAddr(cmd.String("addr"))
	if err != nil {
		return fmt.Errorf("invalid --addr: %w", err)
	}
	debugAddr := cmd.String("debug-addr")
	debugLocal := true
	if debugAddr != "" {
		debugLocal, err = appwire.ValidateListenAddr(debugAddr)
		if err != nil {
			return fmt.Errorf("invalid --debug-addr: %w", err)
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
	publicURL, err := appwire.RootURL(cmd.String("public-jetstream-url"))
	if err != nil {
		return fmt.Errorf("invalid --public-jetstream-url: %w", err)
	}
	const brokerFileError = "--broker-token-file (JETSTREAM_SPACES_BROKER_TOKEN_FILE) must name a file that contains the broker secret"
	secret, err := os.ReadFile(cmd.String("broker-token-file"))
	brokerSecret := strings.TrimSpace(string(secret))
	if err != nil || brokerSecret == "" {
		return errors.New(brokerFileError)
	}
	client := jetstreamspaces.DefaultHTTPClient(cmd.Bool("allow-loopback-upstreams"))
	var logLevel slog.Level
	if err := logLevel.UnmarshalText([]byte(cmd.String("log-level"))); err != nil {
		return fmt.Errorf("invalid --log-level: %w", err)
	}
	logger := slog.New(slog.NewJSONHandler(cmd.ErrWriter, &slog.HandlerOptions{Level: logLevel}))
	slog.SetDefault(logger)
	if !listenLocal {
		logger.Warn("private listener is not bound to a loopback or private address; ensure firewall or container network isolation restricts access", "flag", "--addr", "address", cmd.String("addr"))
	}
	if debugAddr != "" && !debugLocal {
		logger.Warn("private listener is not bound to a loopback or private address; ensure firewall or container network isolation restricts access", "flag", "--debug-addr", "address", debugAddr)
	}
	registry := prometheus.NewRegistry()
	dir := identitycache.NewDefaultDirectory(cmd.Int("did-cache-size"))
	// Keep the default resolver and cache, but apply the source network policy to
	// DID, handle and PLC HTTP traffic too, including the explicit fixture opt-in.
	dir.SetHTTPClient(client)
	if configured := cmd.String("plc-url"); configured != "" {
		plcURL, err := appwire.RootURL(configured)
		if err != nil {
			return fmt.Errorf("invalid --plc-url: %w", err)
		}
		dir.SetPLCURL(plcURL.String())
	}
	source, err := jetstreamspaces.New(jetstreamspaces.Options{
		Directory:                dir,
		BrokerSecret:             brokerSecret,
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
	notificationListener, err := net.Listen("tcp", cmd.String("notification-listen"))
	if err != nil {
		return fmt.Errorf("opening notification listener: %w", err)
	}
	defer func() { _ = notificationListener.Close() }()
	runtime, err := archive.New(archive.Config{
		DataDir:         cmd.String("data-dir"),
		Addr:            cmd.String("addr"),
		DebugAddr:       cmd.String("debug-addr"),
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
	notificationMux := http.NewServeMux()
	for _, route := range source.PublicRoutes() {
		notificationMux.Handle(route.Pattern, route.Handler)
	}
	notificationServer := &http.Server{
		Handler: notificationMux, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second,
		WriteTimeout: 15 * time.Second, IdleTimeout: time.Minute, MaxHeaderBytes: 16 << 10,
	}
	notificationDone := make(chan error, 1)
	go func() {
		err := notificationServer.Serve(notificationListener)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		notificationDone <- err
		if err != nil {
			cancel()
		}
	}()
	logger.Info("HTTP listeners started", "private", cmd.String("addr"), "notifications", notificationListener.Addr().String())
	runErr := runtime.Run(ctx)
	cancel()
	sourceCloseErr := source.Close()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	shutdownErr := notificationServer.Shutdown(shutdownCtx)
	if shutdownErr != nil {
		_ = notificationServer.Close()
	}
	shutdownErr = errors.Join(shutdownErr, <-notificationDone)
	closeErr := runtime.Close()
	if errors.Is(runErr, context.Canceled) && ctx.Err() != nil {
		runErr = nil
	}
	return errors.Join(runErr, sourceCloseErr, closeErr, shutdownErr)
}
