package producers

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"

	"order-service/config"
)

type DlqOrderProducer struct {
	cfg    *config.ProducerConfig
	writer *kafka.Writer
	logger *slog.Logger
}

func New(cfg config.ProducerConfig, logger *slog.Logger) (*DlqOrderProducer, error) {
	writer := &kafka.Writer{
		Addr:         kafka.TCP(cfg.Brokers...),
		Topic:        cfg.Topic,
		Balancer:     &kafka.LeastBytes{},
		WriteTimeout: 10 * time.Second,
	}

	return &DlqOrderProducer{
		cfg:    &cfg,
		writer: writer,
		logger: logger,
	}, nil
}

func (producer *DlqOrderProducer) Send(ctx context.Context, key, value []byte, reason error) error {
	msg := kafka.Message{
		Key:   key,
		Value: value,
		Headers: []kafka.Header{
			{Key: "error", Value: []byte(reason.Error())},
			{Key: "timestamp", Value: []byte(time.Now().UTC().Format(time.RFC3339))},
		},
	}

	if err := producer.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("failed to write to DLQ: %w", err)
	}

	producer.logger.Warn("message sent to DLQ",
		slog.String("topic", producer.cfg.Topic),
		slog.String("reason", reason.Error()),
	)

	return nil
}

func (producer *DlqOrderProducer) Close() error {
	return producer.writer.Close()
}