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
	if err := demoCommand().Run(ctx, os.Args); err != nil {
		fmt.Fprintf(os.Stderr, "demo: %v\n", err)
		os.Exit(1)
	}
}

func demoCommand() *cli.Command {
	return &cli.Command{
		Name: "demo", Usage: "run the private text-post demo against an existing Spaces PDS",
		Flags: []cli.Flag{
			&cli.StringFlag{Name: "listen", Value: "127.0.0.1:3000", Sources: cli.EnvVars("DEMO_LISTEN"), Usage: "HTTP listener behind the public HTTPS proxy"},
			&cli.StringFlag{Name: "pds-url", Required: true, Sources: cli.EnvVars("DEMO_PDS_URL"), Usage: "HTTPS root URL of the existing Spaces PDS"},
			&cli.StringFlag{Name: "public-url", Required: true, Sources: cli.EnvVars("DEMO_PUBLIC_URL"), Usage: "public HTTPS root URL for OAuth and pages"},
			&cli.StringFlag{Name: "oauth-client-mode", Value: "confidential", Sources: cli.EnvVars("DEMO_OAUTH_CLIENT_MODE"), Usage: "OAuth client mode: public or confidential"},
			&cli.StringFlag{Name: "space-sync-url", Value: "http://127.0.0.1:3002", Sources: cli.EnvVars("DEMO_SPACE_SYNC_URL"), Usage: "private root URL of the space-sync daemon"},
			&cli.StringFlag{Name: "space-sync-app-url", Value: "http://127.0.0.1:3003", Sources: cli.EnvVars("DEMO_SPACE_SYNC_APP_URL"), Usage: "private root URL of the daemon app WebSocket listener"},
			&cli.StringFlag{Name: "broker-token-file", Required: true, Sources: cli.EnvVars("DEMO_BROKER_TOKEN_FILE"), Usage: "file with the same shared secret used by space-sync"},
			&cli.StringFlag{Name: "data-dir", Value: "./data/demo", Sources: cli.EnvVars("DEMO_DATA_DIR"), Usage: "private directory for saved sessions and posts"},
			&cli.StringFlag{Name: "space-type", Value: "com.example.privatefeed", Sources: cli.EnvVars("DEMO_SPACE_TYPE"), Usage: "NSID of this app's space type declaration"},
			&cli.StringFlag{Name: "post-collection", Value: "com.example.privatepost", Sources: cli.EnvVars("DEMO_POST_COLLECTION"), Usage: "NSID of this app's text-post record schema"},
			&cli.StringFlag{Name: "log-level", Value: "info", Sources: cli.EnvVars("DEMO_LOG_LEVEL"), Usage: "log level: debug, info, warn, error"},
		},
		Action: func(ctx context.Context, cmd *cli.Command) error {
			var level slog.Level
			if err := level.UnmarshalText([]byte(cmd.String("log-level"))); err != nil {
				return fmt.Errorf("invalid --log-level: %w", err)
			}
			slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})))
			return runDemo(ctx, Config{
				Listen: cmd.String("listen"), PDSURL: cmd.String("pds-url"), PublicURL: cmd.String("public-url"),
				OAuthClientMode: cmd.String("oauth-client-mode"),
				SyncURL:         cmd.String("space-sync-url"), SyncAppURL: cmd.String("space-sync-app-url"), BrokerTokenFile: cmd.String("broker-token-file"),
				DataDir: cmd.String("data-dir"), SpaceType: cmd.String("space-type"), PostCollection: cmd.String("post-collection"),
			})
		},
	}
}

func runDemo(ctx context.Context, cfg Config) error {
	app, err := newDemoApp(ctx, cfg)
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
		ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 20 * time.Second,
		WriteTimeout: 30 * time.Second, IdleTimeout: time.Minute,
	}
	errorsC := make(chan error, 3)
	syncDone := make(chan struct{})
	go func() {
		defer close(syncDone)
		errorsC <- app.appClient.Run(ctx)
	}()
	projectionDone := make(chan struct{})
	go func() {
		defer close(projectionDone)
		errorsC <- app.runProjection(ctx)
	}()
	go func() { errorsC <- server.ListenAndServe() }()
	slog.Info("demo started", "listen", app.cfg.Listen, "pds", app.cfg.PDSURL, "public_url", app.cfg.PublicURL)
	var runErr error
	select {
	case <-ctx.Done():
	case runErr = <-errorsC:
	}
	cancel()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	shutdownErr := server.Shutdown(shutdownCtx)
	select {
	case <-projectionDone:
	case <-shutdownCtx.Done():
		shutdownErr = errors.Join(shutdownErr, errors.New("stream consumer did not stop before the shutdown deadline"))
	}
	select {
	case <-syncDone:
	case <-shutdownCtx.Done():
		shutdownErr = errors.Join(shutdownErr, errors.New("app connection did not stop before shutdown"))
	}
	if errors.Is(runErr, http.ErrServerClosed) || errors.Is(runErr, context.Canceled) {
		runErr = nil
	}
	if runErr != nil {
		slog.Error("demo stopped", "err", runErr)
	} else {
		slog.Info("demo stopped")
	}
	return errors.Join(runErr, shutdownErr)
}
