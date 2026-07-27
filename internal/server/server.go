package server

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"order-service/config"
	"order-service/internal/handlers"
	"order-service/internal/repositories"
)

type Server struct {
	cfg    *config.HttpConfig
	server *http.Server
	logger *slog.Logger
}

func New(cfg config.HttpConfig, repo repositories.OrderRepository, logger *slog.Logger) (*Server, error) {
	
	mux := http.NewServeMux()
	registerRoutes(mux, repo, logger)

	httpServer := &http.Server{
		Addr:         net.JoinHostPort(cfg.Host, cfg.Port),
		Handler:      mux,
		ReadTimeout:  time.Duration(10) * time.Second,
		WriteTimeout: time.Duration(10) * time.Second,
	}

	return &Server{
		cfg:    &cfg,
		server: httpServer,
		logger: logger,
	}, nil
}

func registerRoutes(mux *http.ServeMux, repo repositories.OrderRepository, logger *slog.Logger) {
	orderHandler := handlers.NewOrderHandler(repo, logger)
	mux.HandleFunc("GET /api/orders/{order_uid}", orderHandler.GetOrder)
	mux.HandleFunc("/", handlers.ServeHTML)
}

// Run запускает сервер, блокируется до отмены ctx
func (s *Server) Run(ctx context.Context) error {
	s.logger.Info("server started",
		slog.String("addr", s.server.Addr),
	)

	// запускаем сервер в горутине
	errCh := make(chan error, 1)
	go func() {
		if err := s.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
	}()

	// ждём отмены контекста или ошибки сервера
	select {
	case <-ctx.Done():
		return s.gracefulShutdown()
	case err := <-errCh:
		return fmt.Errorf("server error: %w", err)
	}
}

func (s *Server) gracefulShutdown() error {
	s.logger.Info("server shutting down...")

	// даём 5 секунд на завершение текущих запросов
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := s.server.Shutdown(ctx); err != nil {
		return fmt.Errorf("server shutdown error: %w", err)
	}

	s.logger.Info("server stopped")
	return nil
}