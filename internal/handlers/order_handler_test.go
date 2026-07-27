package handlers_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"order-service/internal/handlers"
	"order-service/internal/models"
	"order-service/internal/repositories"
)

// ─── Mock репозиторий ────────────────────────────────────────────────────────

type mockOrderRepo struct {
	findFn func(ctx context.Context, uid string) (*models.Order, error)
	saveFn func(ctx context.Context, order *models.Order) error
}

func (m *mockOrderRepo) FindByUID(ctx context.Context, uid string) (*models.Order, error) {
	return m.findFn(ctx, uid)
}

func (m *mockOrderRepo) Save(ctx context.Context, order *models.Order) error {
	return m.saveFn(ctx, order)
}

// ─── Хелперы ─────────────────────────────────────────────────────────────────

func newLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stdout, nil))
}

func testOrder() *models.Order {
	return &models.Order{
		OrderUID:        "test-uid-123",
		TrackNumber:     "TRACK123",
		Entry:           "WBIL",
		CustomerID:      "customer-1",
		DeliveryService: "meest",
		Locale:          "en",
		DateCreated:     time.Now(),
		Delivery: models.Delivery{
			Name:    "John Doe",
			Phone:   "+79001234567",
			Zip:     "123456",
			City:    "Moscow",
			Address: "Lenina 1",
			Region:  "Moscow",
			Email:   "john@example.com",
		},
		Payment: models.Payment{
			Transaction:  "tx-123",
			Currency:     "USD",
			Provider:     "wbpay",
			Amount:       1000,
			Bank:         "alpha",
			DeliveryCost: 100,
			GoodsTotal:   900,
		},
		Items: []models.Item{
			{
				ChrtID:     1,
				Name:       "Item 1",
				Brand:      "Brand",
				Price:      500,
				TotalPrice: 450,
				Sale:       10,
				Size:       "0",
			},
		},
	}
}

// ─── Тесты GetOrder ──────────────────────────────────────────────────────────

func TestGetOrder_Success(t *testing.T) {
	order := testOrder()

	repo := &mockOrderRepo{
		findFn: func(ctx context.Context, uid string) (*models.Order, error) {
			return order, nil
		},
	}

	handler := handlers.NewOrderHandler(repo, newLogger())

	req := httptest.NewRequest(http.MethodGet, "/api/orders/test-uid-123", nil)
	// Устанавливаем PathValue (Go 1.22+)
	req.SetPathValue("order_uid", "test-uid-123")

	rr := httptest.NewRecorder()
	handler.GetOrder(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("ожидали 200, получили %d", rr.Code)
	}

	var got models.Order
	if err := json.NewDecoder(rr.Body).Decode(&got); err != nil {
		t.Fatalf("не удалось декодировать ответ: %v", err)
	}

	if got.OrderUID != order.OrderUID {
		t.Errorf("ожидали order_uid=%s, получили %s", order.OrderUID, got.OrderUID)
	}
	if got.CustomerID != order.CustomerID {
		t.Errorf("ожидали customer_id=%s, получили %s", order.CustomerID, got.CustomerID)
	}
	if len(got.Items) != len(order.Items) {
		t.Errorf("ожидали %d items, получили %d", len(order.Items), len(got.Items))
	}
}

func TestGetOrder_EmptyUID(t *testing.T) {
	repo := &mockOrderRepo{}
	handler := handlers.NewOrderHandler(repo, newLogger())

	req := httptest.NewRequest(http.MethodGet, "/api/orders/", nil)
	// order_uid не задан
	rr := httptest.NewRecorder()
	handler.GetOrder(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("ожидали 400, получили %d", rr.Code)
	}

	var resp map[string]string
	json.NewDecoder(rr.Body).Decode(&resp)

	if resp["error"] == "" {
		t.Error("ожидали поле error в ответе")
	}
}

func TestGetOrder_NotFound(t *testing.T) {
	repo := &mockOrderRepo{
		findFn: func(ctx context.Context, uid string) (*models.Order, error) {
			return nil, repositories.ErrOrderNotFound
		},
	}

	handler := handlers.NewOrderHandler(repo, newLogger())

	req := httptest.NewRequest(http.MethodGet, "/api/orders/unknown-uid", nil)
	req.SetPathValue("order_uid", "unknown-uid")

	rr := httptest.NewRecorder()
	handler.GetOrder(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("ожидали 404, получили %d", rr.Code)
	}
}

func TestGetOrder_InternalError(t *testing.T) {
	repo := &mockOrderRepo{
		findFn: func(ctx context.Context, uid string) (*models.Order, error) {
			return nil, errors.New("db connection lost")
		},
	}

	handler := handlers.NewOrderHandler(repo, newLogger())

	req := httptest.NewRequest(http.MethodGet, "/api/orders/some-uid", nil)
	req.SetPathValue("order_uid", "some-uid")

	rr := httptest.NewRecorder()
	handler.GetOrder(rr, req)

	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("ожидали 500, получили %d", rr.Code)
	}
}

func TestGetOrder_ResponseContentType(t *testing.T) {
	order := testOrder()

	repo := &mockOrderRepo{
		findFn: func(ctx context.Context, uid string) (*models.Order, error) {
			return order, nil
		},
	}

	handler := handlers.NewOrderHandler(repo, newLogger())

	req := httptest.NewRequest(http.MethodGet, "/api/orders/test-uid-123", nil)
	req.SetPathValue("order_uid", "test-uid-123")

	rr := httptest.NewRecorder()
	handler.GetOrder(rr, req)

	ct := rr.Header().Get("Content-Type")
	if ct != "application/json" {
		t.Errorf("ожидали Content-Type application/json, получили %s", ct)
	}
}