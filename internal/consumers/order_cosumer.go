package consumers

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"

	"order-service/internal/models"
	"order-service/internal/repositories"

	"order-service/config"
	"order-service/internal/producers"
)

type OrderConsumer struct {
	cfg    config.ConsumerConfig
	reader *kafka.Reader
	repo   repositories.OrderRepository
	dlq    *producers.DlqOrderProducer
	logger *slog.Logger
}

func New(
	repo repositories.OrderRepository,
	dlqProducer *producers.DlqOrderProducer,
	logger *slog.Logger,
	cfg config.ConsumerConfig,
) (*OrderConsumer, error) {


	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        cfg.Brokers,
		Topic:          cfg.Topic,
		GroupID:        cfg.GroupID,
		MinBytes:       1,
		MaxBytes:       10e6,
		CommitInterval: 0,
	})

	return &OrderConsumer{
		cfg:    cfg,
		reader: reader,
		repo:   repo,
		dlq:    dlqProducer,
		logger: logger,
	}, nil
}

func (c *OrderConsumer) Run(ctx context.Context) error {
	c.logger.Info("consumer started",
		slog.String("topic", c.cfg.Topic),
		slog.String("group_id", c.cfg.GroupID),
	)

	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil // штатное завершение
			}
			return fmt.Errorf("fetch message error: %w", err)
		}

		c.processMessage(ctx, msg)
	}
}

func (c *OrderConsumer) processMessage(ctx context.Context, msg kafka.Message) {
	var order models.Order
	if err := json.Unmarshal(msg.Value, &order); err != nil {
		c.logger.Error("failed to unmarshal message",
			slog.String("error", err.Error()),
		)
		c.sendToDLQ(ctx, msg, err)
		c.commit(ctx, msg)
		return
	}

	if err := c.saveWithRetry(ctx, &order); err != nil {
		c.logger.Error("failed to save order after retries",
			slog.String("order_uid", order.OrderUID),
			slog.String("error", err.Error()),
		)
		c.sendToDLQ(ctx, msg, err)
	}

	c.commit(ctx, msg)
}

func (c *OrderConsumer) saveWithRetry(ctx context.Context, order *models.Order) error {
	var lastErr error
	delay := time.Second

	for attempt := 1; attempt <= c.cfg.MaxRetry; attempt++ {
		if err := c.repo.Save(ctx, order); err != nil {
			lastErr = err
			c.logger.Warn("save attempt failed",
				slog.Int("attempt", attempt),
				slog.Int("max", c.cfg.MaxRetry),
				slog.String("error", err.Error()),
			)

			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(delay):
			}

			delay *= 2
			continue
		}
		return nil
	}

	return fmt.Errorf("all %d attempts failed, last error: %w", c.cfg.MaxRetry, lastErr)
}

func (c *OrderConsumer) sendToDLQ(ctx context.Context, msg kafka.Message, reason error) {
	if err := c.dlq.Send(ctx, msg.Key, msg.Value, reason); err != nil {
		c.logger.Error("failed to send message to DLQ",
			slog.String("error", err.Error()),
		)
	}
}

func (c *OrderConsumer) commit(ctx context.Context, msg kafka.Message) {
	if err := c.reader.CommitMessages(ctx, msg); err != nil {
		c.logger.Error("failed to commit message",
			slog.String("error", err.Error()),
		)
	}
}

func (c *OrderConsumer) Close() error {
	return c.reader.Close()
}