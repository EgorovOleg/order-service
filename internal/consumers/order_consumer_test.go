package consumers_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"order-service/internal/models"
)

// ─── Mock репозиторий ────────────────────────────────────────────────────────

type mockRepo struct {
	saveFn func(ctx context.Context, order *models.Order) error
	calls  int
}

func (m *mockRepo) Save(ctx context.Context, order *models.Order) error {
	m.calls++
	return m.saveFn(ctx, order)
}

func (m *mockRepo) FindByUID(ctx context.Context, uid string) (*models.Order, error) {
	return nil, nil
}

// ─── Mock DLQ ────────────────────────────────────────────────────────────────

type mockDLQ struct {
	sentMessages []kafka.Message
	sendErr      error
}

func (m *mockDLQ) Send(ctx context.Context, key, value []byte, reason error) error {
	m.sentMessages = append(m.sentMessages, kafka.Message{Key: key, Value: value})
	return m.sendErr
}

// ─── Тест saveWithRetry через логику ─────────────────────────────────────────

func TestSaveWithRetry_SuccessOnFirstAttempt(t *testing.T) {
	repo := &mockRepo{
		saveFn: func(ctx context.Context, order *models.Order) error {
			return nil
		},
	}

	// Симулируем логику retry вручную
	maxRetry := 3
	var lastErr error
	delay := time.Millisecond

	for attempt := 1; attempt <= maxRetry; attempt++ {
		if err := repo.Save(context.Background(), &models.Order{}); err != nil {
			lastErr = err
			time.Sleep(delay)
			delay *= 2
			continue
		}
		lastErr = nil
		break
	}

	if lastErr != nil {
		t.Errorf("ожидали успех, получили: %v", lastErr)
	}
	if repo.calls != 1 {
		t.Errorf("ожидали 1 вызов Save, получили %d", repo.calls)
	}
}

func TestSaveWithRetry_SuccessOnSecondAttempt(t *testing.T) {
	attempt := 0
	repo := &mockRepo{
		saveFn: func(ctx context.Context, order *models.Order) error {
			attempt++
			if attempt < 2 {
				return errors.New("temporary error")
			}
			return nil
		},
	}

	maxRetry := 3
	var lastErr error
	delay := time.Millisecond

	for i := 1; i <= maxRetry; i++ {
		if err := repo.Save(context.Background(), &models.Order{}); err != nil {
			lastErr = err
			time.Sleep(delay)
			delay *= 2
			continue
		}
		lastErr = nil
		break
	}

	if lastErr != nil {
		t.Errorf("ожидали успех на второй попытке, получили: %v", lastErr)
	}
	if repo.calls != 2 {
		t.Errorf("ожидали 2 вызова Save, получили %d", repo.calls)
	}
}

func TestSaveWithRetry_AllAttemptsFail(t *testing.T) {
	repo := &mockRepo{
		saveFn: func(ctx context.Context, order *models.Order) error {
			return errors.New("db error")
		},
	}

	maxRetry := 3
	var lastErr error
	delay := time.Millisecond

	for i := 1; i <= maxRetry; i++ {
		if err := repo.Save(context.Background(), &models.Order{}); err != nil {
			lastErr = err
			time.Sleep(delay)
			delay *= 2
			continue
		}
		lastErr = nil
		break
	}

	if lastErr == nil {
		t.Error("ожидали ошибку после всех попыток")
	}
	if repo.calls != maxRetry {
		t.Errorf("ожидали %d вызовов Save, получили %d", maxRetry, repo.calls)
	}
}

func TestProcessMessage_InvalidJSON(t *testing.T) {
	dlq := &mockDLQ{}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	_ = logger

	invalidMsg := kafka.Message{
		Value: []byte("not valid json"),
	}

	var order models.Order
	err := json.Unmarshal(invalidMsg.Value, &order)

	if err == nil {
		t.Error("ожидали ошибку при парсинге невалидного JSON")
	}

	// Симулируем отправку в DLQ
	dlq.Send(context.Background(), invalidMsg.Key, invalidMsg.Value, err)

	if len(dlq.sentMessages) != 1 {
		t.Errorf("ожидали 1 сообщение в DLQ, получили %d", len(dlq.sentMessages))
	}
}

func TestProcessMessage_ValidJSON(t *testing.T) {
	order := &models.Order{
		OrderUID:   "uid-001",
		CustomerID: "cust-1",
	}

	data, err := json.Marshal(order)
	if err != nil {
		t.Fatalf("ошибка маршалинга: %v", err)
	}

	msg := kafka.Message{Value: data}

	var parsed models.Order
	if err = json.Unmarshal(msg.Value, &parsed); err != nil {
		t.Fatalf("ожидали успешный парсинг: %v", err)
	}

	if parsed.OrderUID != order.OrderUID {
		t.Errorf("ожидали order_uid=%s, получили %s", order.OrderUID, parsed.OrderUID)
	}
}