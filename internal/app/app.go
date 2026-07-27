package app

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"golang.org/x/sync/errgroup"

	"order-service/internal/repositories"
	"order-service/internal/server"

	"order-service/config"
	"order-service/internal/consumers"
	"order-service/internal/producers"
)

type App struct {
	logger        *slog.Logger
	orderConsumer *consumers.OrderConsumer
	dlqOrderProducer *producers.DlqOrderProducer
	httpServer    *server.Server
	cfg *config.Config
}

func NewApp(cfg config.Config) (*App, error) {
	logger := newLogger()

	orderRepo, err := repositories.New(cfg.Postgres, logger)
	if err != nil {
		return nil, fmt.Errorf("repository init failed: %w", err)
	}

	dlqOrderProducer, err := producers.New(cfg.Producer, logger)
	if err != nil {
		return nil, fmt.Errorf("dlq producer init failed: %w", err)
	}

	orderConsumer, err := consumers.New(orderRepo, dlqOrderProducer, logger, cfg.Consumer)
	if err != nil {
		return nil, fmt.Errorf("consumer init failed: %w", err)
	}

	httpServer, err := server.New(cfg.HTTP, orderRepo, logger)
	if err != nil {
		return nil, fmt.Errorf("server init failed: %w", err)
	}

	return &App{
		logger:        logger,
		orderConsumer: orderConsumer,
		dlqOrderProducer:   dlqOrderProducer,
		httpServer:    httpServer,
		cfg: &cfg,
	}, nil
}

func (app *App) Run() error {
	ctx, cancel := signal.NotifyContext(
		context.Background(),
		syscall.SIGINT,
		syscall.SIGTERM,
	)
	defer cancel()

	// errgroup запускает горутины и собирает ошибки
	// если одна горутина падает — ctx отменяется для всех
	g, ctx := errgroup.WithContext(ctx)

	g.Go(func() error {
		return app.httpServer.Run(ctx)
	})

	g.Go(func() error {
		return app.orderConsumer.Run(ctx)
	})

	app.logger.Info("application started")

	if err := g.Wait(); err != nil {
		return fmt.Errorf("application error: %w", err)
	}

	app.shutdown()
	return nil
}

func (app *App) shutdown() {
	app.logger.Info("shutting down...")

	if err := app.orderConsumer.Close(); err != nil {
		app.logger.Error("failed to close consumer",
			slog.String("error", err.Error()),
		)
	}

	if err := app.orderConsumer.Close(); err != nil {
		app.logger.Error("failed to close dlq producer",
			slog.String("error", err.Error()),
		)
	}

	app.logger.Info("shutdown complete")
}

func newLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
}