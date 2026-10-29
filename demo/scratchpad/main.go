package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/urfave/cli/v3"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := scratchpadCommand().Run(ctx, os.Args); err != nil {
		fmt.Fprintf(os.Stderr, "scratchpad: %v\n", err)
		os.Exit(1)
	}
}

func scratchpadCommand() *cli.Command {
	return &cli.Command{
		Name: "scratchpad", Usage: "run the blob-backed private scratchpad with space-sync",
		Flags: []cli.Flag{
			&cli.StringFlag{Name: "listen", Value: "127.0.0.1:3003", Sources: cli.EnvVars("SCRATCHPAD_LISTEN"), Usage: "HTTP listener behind the public HTTPS proxy"},
			&cli.StringFlag{Name: "pds-url", Required: true, Sources: cli.EnvVars("SCRATCHPAD_PDS_URL"), Usage: "HTTPS root URL of a Spaces-capable PDS"},
			&cli.StringFlag{Name: "public-url", Required: true, Sources: cli.EnvVars("SCRATCHPAD_PUBLIC_URL"), Usage: "public HTTPS root URL for OAuth and pages"},
			&cli.StringFlag{Name: "oauth-client-mode", Value: "confidential", Sources: cli.EnvVars("SCRATCHPAD_OAUTH_CLIENT_MODE"), Usage: "OAuth client mode: public or confidential"},
			&cli.StringFlag{Name: "space-sync-url", Value: "http://127.0.0.1:3004", Sources: cli.EnvVars("SCRATCHPAD_SPACE_SYNC_URL"), Usage: "private root URL of the matching space-sync daemon"},
			&cli.StringFlag{Name: "space-sync-app-url", Value: "http://127.0.0.1:3005", Sources: cli.EnvVars("SCRATCHPAD_SPACE_SYNC_APP_URL"), Usage: "private root URL of the daemon app WebSocket listener"},
			&cli.StringFlag{Name: "broker-token-file", Required: true, Sources: cli.EnvVars("SCRATCHPAD_BROKER_TOKEN_FILE"), Usage: "file containing the secret shared with space-sync"},
			&cli.StringFlag{Name: "data-dir", Value: "./data/scratchpad", Sources: cli.EnvVars("SCRATCHPAD_DATA_DIR"), Usage: "private durable directory for OAuth and synchronized record metadata"},
			&cli.StringFlag{Name: "space-type", Value: "com.example.scratchpadspace", Sources: cli.EnvVars("SCRATCHPAD_SPACE_TYPE"), Usage: "published space schema identifier"},
			&cli.StringFlag{Name: "collection", Value: "com.example.scratchpadnote", Sources: cli.EnvVars("SCRATCHPAD_COLLECTION"), Usage: "published blob-backed note schema identifier"},
			&cli.StringFlag{Name: "log-level", Value: "info", Sources: cli.EnvVars("SCRATCHPAD_LOG_LEVEL"), Usage: "log level: debug, info, warn, error"},
		},
		Action: func(ctx context.Context, cmd *cli.Command) error {
			var level slog.Level
			if err := level.UnmarshalText([]byte(cmd.String("log-level"))); err != nil {
				return fmt.Errorf("invalid --log-level: %w", err)
			}
			slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})))
			return runScratchpad(ctx, Config{
				Listen: cmd.String("listen"), PDSURL: cmd.String("pds-url"), PublicURL: cmd.String("public-url"),
				OAuthClientMode: cmd.String("oauth-client-mode"), SyncURL: cmd.String("space-sync-url"),
				SyncAppURL: cmd.String("space-sync-app-url"), BrokerTokenFile: cmd.String("broker-token-file"), DataDir: cmd.String("data-dir"),
				SpaceType: cmd.String("space-type"), Collection: cmd.String("collection"),
			})
		},
	}
}

func runScratchpad(ctx context.Context, cfg Config) error {
	app, err := newScratchpadApp(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() {
		if err := app.store.Close(); err != nil {
			slog.Error("could not close app database", "err", err)
		}
	}()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	handler, err := app.Handler()
	if err != nil {
		return err
	}
	server := &http.Server{
		Addr: app.cfg.Listen, Handler: handler,
		ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 30 * time.Second,
		WriteTimeout: 45 * time.Second, IdleTimeout: time.Minute,
	}
	results := make(chan error, 3)
	syncDone := make(chan struct{})
	go func() {
		defer close(syncDone)
		results <- app.appClient.Run(ctx)
	}()
	projectionDone := make(chan struct{})
	go func() {
		defer close(projectionDone)
		results <- app.runProjection(ctx)
	}()
	go func() { results <- server.ListenAndServe() }()
	slog.Info("scratchpad started", "listen", cfg.Listen, "sync_url", cfg.SyncURL)
	var runErr error
	select {
	case <-ctx.Done():
	case runErr = <-results:
	}
	cancel()
	shutdown, stop := context.WithTimeout(context.Background(), 15*time.Second)
	defer stop()
	shutdownErr := server.Shutdown(shutdown)
	select {
	case <-projectionDone:
	case <-shutdown.Done():
		shutdownErr = errors.Join(shutdownErr, errors.New("stream consumer did not stop before shutdown"))
	}
	select {
	case <-syncDone:
	case <-shutdown.Done():
		shutdownErr = errors.Join(shutdownErr, errors.New("app connection did not stop before shutdown"))
	}
	if errors.Is(runErr, http.ErrServerClosed) || errors.Is(runErr, context.Canceled) {
		runErr = nil
	}
	return errors.Join(runErr, shutdownErr)
}
