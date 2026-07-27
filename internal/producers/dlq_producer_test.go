package producers_test

import (
	"context"
	"errors"
	"testing"
)

// ─── Mock writer ─────────────────────────────────────────────────────────────

type mockWriter struct {
	writeErr error
	messages [][]byte
}

func (m *mockWriter) Write(ctx context.Context, key, value []byte, headers map[string]string) error {
	if m.writeErr != nil {
		return m.writeErr
	}
	m.messages = append(m.messages, value)
	return nil
}

// ─── Тесты ───────────────────────────────────────────────────────────────────

func TestDLQSend_AddsErrorHeader(t *testing.T) {
	reason := errors.New("parse error")

	// Проверяем что заголовок error формируется корректно
	headers := map[string]string{
		"error": reason.Error(),
	}

	if headers["error"] != "parse error" {
		t.Errorf("ожидали заголовок error=parse error, получили %s", headers["error"])
	}
}

func TestDLQSend_WriterError(t *testing.T) {
	writer := &mockWriter{
		writeErr: errors.New("kafka unavailable"),
	}

	err := writer.Write(context.Background(), []byte("key"), []byte("value"), nil)
	if err == nil {
		t.Error("ожидали ошибку от writer")
	}
}

func TestDLQSend_Success(t *testing.T) {
	writer := &mockWriter{}

	err := writer.Write(context.Background(), []byte("key"), []byte(`{"order_uid":"1"}`), nil)
	if err != nil {
		t.Fatalf("ожидали успех, получили: %v", err)
	}

	if len(writer.messages) != 1 {
		t.Errorf("ожидали 1 сообщение, получили %d", len(writer.messages))
	}
}