//go:build integration

package repositories_test

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	"order-service/config"
	"order-service/internal/models"
	"order-service/internal/repositories"
)

// Запуск: go test -tags=integration ./internal/repositories/...
// Переменная окружения: CONNECTION_STRING=postgres://...

func newTestRepo(t *testing.T) repositories.OrderRepository {
	t.Helper()

	connStr := os.Getenv("CONNECTION_STRING")
	if connStr == "" {
		t.Skip("CONNECTION_STRING не задана, пропускаем интеграционный тест")
	}

	cfg := config.PostgresConfig{ConnectionString: connStr}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	repo, err := repositories.New(cfg, logger)
	if err != nil {
		t.Fatalf("не удалось создать репозиторий: %v", err)
	}

	return repo
}

func testOrderWithUID(uid string) *models.Order {
	return &models.Order{
		OrderUID:          uid,
		TrackNumber:       "TRACK-" + uid,
		Entry:             "WBIL",
		Locale:            "en",
		InternalSignature: "",
		CustomerID:        "cust-integration",
		DeliveryService:   "meest",
		ShardKey:          "9",
		SmID:              99,
		DateCreated:       time.Now().UTC().Truncate(time.Second),
		OofShard:          "1",
		Delivery: models.Delivery{
			Name:    "Integration Test",
			Phone:   "+79000000000",
			Zip:     "000000",
			City:    "TestCity",
			Address: "Test St 1",
			Region:  "TestRegion",
			Email:   "test@test.com",
		},
		Payment: models.Payment{
			Transaction:  "tx-" + uid,
			RequestID:    "",
			Currency:     "USD",
			Provider:     "wbpay",
			Amount:       1500,
			PaymentDT:    time.Now().Unix(),
			Bank:         "testbank",
			DeliveryCost: 200,
			GoodsTotal:   1300,
			CustomFee:    0,
		},
		Items: []models.Item{
			{
				ChrtID:      100001,
				TrackNumber: "TRACK-" + uid,
				Price:       700,
				RID:         "rid-001",
				Name:        "Test Item 1",
				Sale:        10,
				Size:        "L",
				TotalPrice:  630,
				NmID:        200001,
				Brand:       "TestBrand",
				Status:      202,
			},
			{
				ChrtID:      100002,
				TrackNumber: "TRACK-" + uid,
				Price:       600,
				RID:         "rid-002",
				Name:        "Test Item 2",
				Sale:        5,
				Size:        "M",
				TotalPrice:  570,
				NmID:        200002,
				Brand:       "TestBrand",
				Status:      202,
			},
		},
	}
}

// ─── Save ─────────────────────────────────────────────────────────────────────

func TestIntegration_Save_Success(t *testing.T) {
	repo := newTestRepo(t)
	ctx := context.Background()

	order := testOrderWithUID("integ-save-001")

	if err := repo.Save(ctx, order); err != nil {
		t.Fatalf("Save вернул ошибку: %v", err)
	}
}

func TestIntegration_Save_Idempotent(t *testing.T) {
	repo := newTestRepo(t)
	ctx := context.Background()

	order := testOrderWithUID("integ-idempotent-001")

	// Первый Save
	if err := repo.Save(ctx, order); err != nil {
		t.Fatalf("первый Save вернул ошибку: %v", err)
	}

	// Второй Save — ON CONFLICT DO NOTHING, не должен упасть
	if err := repo.Save(ctx, order); err != nil {
		t.Fatalf("второй Save (idempotent) вернул ошибку: %v", err)
	}
}

// ─── FindByUID ────────────────────────────────────────────────────────────────

func TestIntegration_FindByUID_Success(t *testing.T) {
	repo := newTestRepo(t)
	ctx := context.Background()

	original := testOrderWithUID("integ-find-001")

	if err := repo.Save(ctx, original); err != nil {
		t.Fatalf("Save вернул ошибку: %v", err)
	}

	found, err := repo.FindByUID(ctx, original.OrderUID)
	if err != nil {
		t.Fatalf("FindByUID вернул ошибку: %v", err)
	}

	// Проверяем основные поля
	if found.OrderUID != original.OrderUID {
		t.Errorf("order_uid: ожидали %s, получили %s", original.OrderUID, found.OrderUID)
	}
	if found.CustomerID != original.CustomerID {
		t.Errorf("customer_id: ожидали %s, получили %s", original.CustomerID, found.CustomerID)
	}
	if found.TrackNumber != original.TrackNumber {
		t.Errorf("track_number: ожидали %s, получили %s", original.TrackNumber, found.TrackNumber)
	}

	// Delivery
	if found.Delivery.Name != original.Delivery.Name {
		t.Errorf("delivery.name: ожидали %s, получили %s", original.Delivery.Name, found.Delivery.Name)
	}
	if found.Delivery.Email != original.Delivery.Email {
		t.Errorf("delivery.email: ожидали %s, получили %s", original.Delivery.Email, found.Delivery.Email)
	}

	// Payment
	if found.Payment.Amount != original.Payment.Amount {
		t.Errorf("payment.amount: ожидали %d, получили %d", original.Payment.Amount, found.Payment.Amount)
	}
	if found.Payment.Currency != original.Payment.Currency {
		t.Errorf("payment.currency: ожидали %s, получили %s", original.Payment.Currency, found.Payment.Currency)
	}

	// Items
	if len(found.Items) != len(original.Items) {
		t.Errorf("items: ожидали %d, получили %d", len(original.Items), len(found.Items))
	}
}

func TestIntegration_FindByUID_NotFound(t *testing.T) {
	repo := newTestRepo(t)
	ctx := context.Background()

	_, err := repo.FindByUID(ctx, "non-existent-uid-99999")
	if err == nil {
		t.Fatal("ожидали ошибку для несуществующего заказа")
	}
}

// ─── Save + Find полная проверка полей ───────────────────────────────────────

func TestIntegration_SaveAndFind_AllFields(t *testing.T) {
	repo := newTestRepo(t)
	ctx := context.Background()

	original := testOrderWithUID("integ-allfields-001")

	if err := repo.Save(ctx, original); err != nil {
		t.Fatalf("Save: %v", err)
	}

	found, err := repo.FindByUID(ctx, original.OrderUID)
	if err != nil {
		t.Fatalf("FindByUID: %v", err)
	}

	// Order fields
	checks := []struct {
		field string
		got   any
		want  any
	}{
		{"order_uid", found.OrderUID, original.OrderUID},
		{"track_number", found.TrackNumber, original.TrackNumber},
		{"entry", found.Entry, original.Entry},
		{"locale", found.Locale, original.Locale},
		{"customer_id", found.CustomerID, original.CustomerID},
		{"delivery_service", found.DeliveryService, original.DeliveryService},
		{"shardkey", found.ShardKey, original.ShardKey},
		{"sm_id", found.SmID, original.SmID},
		{"oof_shard", found.OofShard, original.OofShard},
		// Delivery
		{"delivery.name", found.Delivery.Name, original.Delivery.Name},
		{"delivery.phone", found.Delivery.Phone, original.Delivery.Phone},
		{"delivery.zip", found.Delivery.Zip, original.Delivery.Zip},
		{"delivery.city", found.Delivery.City, original.Delivery.City},
		{"delivery.address", found.Delivery.Address, original.Delivery.Address},
		{"delivery.region", found.Delivery.Region, original.Delivery.Region},
		{"delivery.email", found.Delivery.Email, original.Delivery.Email},
		// Payment
		{"payment.transaction", found.Payment.Transaction, original.Payment.Transaction},
		{"payment.currency", found.Payment.Currency, original.Payment.Currency},
		{"payment.provider", found.Payment.Provider, original.Payment.Provider},
		{"payment.amount", found.Payment.Amount, original.Payment.Amount},
		{"payment.bank", found.Payment.Bank, original.Payment.Bank},
		{"payment.delivery_cost", found.Payment.DeliveryCost, original.Payment.DeliveryCost},
		{"payment.goods_total", found.Payment.GoodsTotal, original.Payment.GoodsTotal},
	}

	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("поле %s: ожидали %v, получили %v", c.field, c.want, c.got)
		}
	}
}