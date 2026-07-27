//go:build integration

package handlers_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"order-service/config"
	"order-service/internal/handlers"
	"order-service/internal/models"
	"order-service/internal/repositories"
)

func newIntegrationHandler(t *testing.T) (*handlers.OrderHandler, repositories.OrderRepository) {
	t.Helper()

	connStr := os.Getenv("CONNECTION_STRING")
	if connStr == "" {
		t.Skip("CONNECTION_STRING не задана")
	}

	cfg := config.PostgresConfig{ConnectionString: connStr}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	repo, err := repositories.New(cfg, logger)
	if err != nil {
		t.Fatalf("репозиторий: %v", err)
	}

	return handlers.NewOrderHandler(repo, logger), repo
}

func TestIntegration_Handler_GetOrder_Success(t *testing.T) {
	handler, repo := newIntegrationHandler(t)
	ctx := context.Background()

	// Сохраняем тестовый заказ
	order := testOrderWithUID("handler-integ-001")
	if err := repo.Save(ctx, order); err != nil {
		t.Fatalf("Save: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/orders/handler-integ-001", nil)
	req.SetPathValue("order_uid", "handler-integ-001")

	rr := httptest.NewRecorder()
	handler.GetOrder(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("ожидали 200, получили %d, body: %s", rr.Code, rr.Body.String())
	}

	var got models.Order
	if err := json.NewDecoder(rr.Body).Decode(&got); err != nil {
		t.Fatalf("декодирование ответа: %v", err)
	}

	if got.OrderUID != order.OrderUID {
		t.Errorf("order_uid: ожидали %s, получили %s", order.OrderUID, got.OrderUID)
	}
}

func TestIntegration_Handler_GetOrder_NotFound(t *testing.T) {
	handler, _ := newIntegrationHandler(t)

	req := httptest.NewRequest(http.MethodGet, "/api/orders/does-not-exist", nil)
	req.SetPathValue("order_uid", "does-not-exist")

	rr := httptest.NewRecorder()
	handler.GetOrder(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("ожидали 404, получили %d", rr.Code)
	}
}

func TestIntegration_Handler_GetOrder_EmptyUID(t *testing.T) {
	handler, _ := newIntegrationHandler(t)

	req := httptest.NewRequest(http.MethodGet, "/api/orders/", nil)
	rr := httptest.NewRecorder()
	handler.GetOrder(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("ожидали 400, получили %d", rr.Code)
	}
}