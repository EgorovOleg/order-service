package repositories

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"order-service/config"
	"order-service/internal/models"
)

var ErrOrderNotFound = errors.New("ордер не найден")

// ─── Константы кэша ───────────────────────────────────────────────────────────

const (
	cacheMaxSize = 100
	cacheTTL     = 5 * time.Minute
)

// ─── Cache ────────────────────────────────────────────────────────────────────

type cacheEntry struct {
	order     *models.Order
	expiresAt time.Time
}

func (e *cacheEntry) isExpired() bool {
	return time.Now().After(e.expiresAt)
}

type orderCache struct {
	mu      sync.RWMutex
	entries map[string]*cacheEntry
}

func newOrderCache() *orderCache {
	return &orderCache{
		entries: make(map[string]*cacheEntry, cacheMaxSize),
	}
}

// get возвращает заказ из кэша, если он есть и не протух
func (c *orderCache) get(uid string) (*models.Order, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	entry, ok := c.entries[uid]
	if !ok || entry.isExpired() {
		return nil, false
	}

	return entry.order, true
}

// set добавляет заказ в кэш.
// Если кэш заполнен — удаляем первую попавшуюся запись.
func (c *orderCache) set(order *models.Order) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Если уже есть — просто обновляем
	if _, exists := c.entries[order.OrderUID]; exists {
		c.entries[order.OrderUID] = &cacheEntry{
			order:     order,
			expiresAt: time.Now().Add(cacheTTL),
		}
		return
	}

	// Кэш заполнен — вытесняем любую протухшую запись
	// или если протухших нет — вытесняем любую
	if len(c.entries) >= cacheMaxSize {
		c.evict()
	}

	c.entries[order.OrderUID] = &cacheEntry{
		order:     order,
		expiresAt: time.Now().Add(cacheTTL),
	}
}

// evict удаляет одну запись: сначала ищет протухшую,
// если не нашёл — удаляет первую попавшуюся
// Вызывается под write lock
func (c *orderCache) evict() {
	// Ищем протухшую
	for uid, entry := range c.entries {
		if entry.isExpired() {
			delete(c.entries, uid)
			return
		}
	}

	// Протухших нет — удаляем первую попавшуюся
	for uid := range c.entries {
		delete(c.entries, uid)
		return
	}
}


type OrderRepository interface {
	Save(ctx context.Context, order *models.Order) error
	FindByUID(ctx context.Context, orderUID string) (*models.Order, error)
}

type orderRepository struct {
	cfg    *config.PostgresConfig
	pool   *pgxpool.Pool
	cache  *orderCache
	logger *slog.Logger
}

func New(cfg config.PostgresConfig, logger *slog.Logger) (OrderRepository, error) {
	pool, err := newPool(cfg.ConnectionString)
	if err != nil {
		return nil, fmt.Errorf("ошибка создания подключения в БД: %w", err)
	}

	logger.Info("подключение к бд установлено")

	repo := &orderRepository{
		cfg:    &cfg,
		pool:   pool,
		cache:  newOrderCache(),
		logger: logger,
	}

	// Наполняем кэш последними 100 заказами при старте
	if err = repo.warmUpCache(context.Background()); err != nil {
		// Не фатально — просто логируем
		logger.Warn("не удалось наполнить кэш при старте", slog.String("error", err.Error()))
	}

	return repo, nil
}

func newPool(connectionsString string) (*pgxpool.Pool, error) {
	ctx := context.Background()

	pool, err := pgxpool.New(ctx, connectionsString)
	if err != nil {
		return nil, fmt.Errorf("pgxpool.New ошибка: %w", err)
	}

	if err = pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping ошибка: %w", err)
	}

	return pool, nil
}

// warmUpCache загружает последние 100 заказов из БД в кэш
func (r *orderRepository) warmUpCache(ctx context.Context) error {
	r.logger.Info("наполнение кэша при старте...")

	rows, err := r.pool.Query(ctx, `
		SELECT
			o.order_uid, o.track_number, o.entry, o.locale,
			o.internal_signature, o.customer_id, o.delivery_service,
			o.shardkey, o.sm_id, o.date_created, o.oof_shard,

			d.name, d.phone, d.zip, d.city, d.address, d.region, d.email,

			p.transaction, p.request_id, p.currency, p.provider,
			p.amount, p.payment_dt, p.bank, p.delivery_cost, p.goods_total, p.custom_fee,

			i.chrt_id, i.track_number, i.price, i.rid,
			i.name, i.sale, i.size, i.total_price, i.nm_id, i.brand, i.status
		FROM orders o
			JOIN deliveries d ON d.order_uid = o.order_uid
			JOIN payments   p ON p.order_uid = o.order_uid
			JOIN items      i ON i.order_uid = o.order_uid
		WHERE o.order_uid IN (
			SELECT order_uid FROM orders
			ORDER BY date_created DESC
			LIMIT $1
		)`,
		cacheMaxSize,
	)
	if err != nil {
		return fmt.Errorf("ошибка запроса для прогрева кэша: %w", err)
	}
	defer rows.Close()

	// uid -> *Order чтобы склеить items
	orderMap := make(map[string]*models.Order, cacheMaxSize)

	for rows.Next() {
		var item models.Item
		var o models.Order

		err = rows.Scan(
			&o.OrderUID, &o.TrackNumber, &o.Entry, &o.Locale,
			&o.InternalSignature, &o.CustomerID, &o.DeliveryService,
			&o.ShardKey, &o.SmID, &o.DateCreated, &o.OofShard,
			&o.Delivery.Name, &o.Delivery.Phone, &o.Delivery.Zip,
			&o.Delivery.City, &o.Delivery.Address, &o.Delivery.Region,
			&o.Delivery.Email,
			&o.Payment.Transaction, &o.Payment.RequestID, &o.Payment.Currency,
			&o.Payment.Provider, &o.Payment.Amount, &o.Payment.PaymentDT,
			&o.Payment.Bank, &o.Payment.DeliveryCost, &o.Payment.GoodsTotal,
			&o.Payment.CustomFee,
			&item.ChrtID, &item.TrackNumber, &item.Price, &item.RID,
			&item.Name, &item.Sale, &item.Size, &item.TotalPrice,
			&item.NmID, &item.Brand, &item.Status,
		)
		if err != nil {
			return fmt.Errorf("ошибка сканирования при прогреве кэша: %w", err)
		}

		if existing, ok := orderMap[o.OrderUID]; ok {
			existing.Items = append(existing.Items, item)
		} else {
			o.Items = append(o.Items, item)
			orderMap[o.OrderUID] = &o
		}
	}

	if err = rows.Err(); err != nil {
		return fmt.Errorf("rows error при прогреве кэша: %w", err)
	}

	// Кладём все заказы в кэш
	for _, order := range orderMap {
		r.cache.set(order)
	}

	r.logger.Info("кэш наполнен при старте",
		slog.Int("загружено заказов", len(orderMap)),
	)

	return nil
}

// ─── Save ────────────────────────────────────────────────────────────────────

func (r *orderRepository) Save(ctx context.Context, order *models.Order) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("ошибка начала транзакции: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	if err = insertOrder(ctx, tx, order); err != nil {
		return err
	}
	if err = insertDelivery(ctx, tx, order); err != nil {
		return err
	}
	if err = insertPayment(ctx, tx, order); err != nil {
		return err
	}
	if err = insertItems(ctx, tx, order); err != nil {
		return err
	}

	if err = tx.Commit(ctx); err != nil {
		return fmt.Errorf("ошибка коммита транзакции: %w", err)
	}

	// Сохраняем в кэш только после успешного коммита
	r.cache.set(order)
	r.logger.Debug("заказ сохранён в кэш", slog.String("order_uid", order.OrderUID))

	return nil
}

// ─── FindByUID ───────────────────────────────────────────────────────────────

func (r *orderRepository) FindByUID(ctx context.Context, orderUID string) (*models.Order, error) {
	// Сначала смотрим в кэш
	if order, ok := r.cache.get(orderUID); ok {
		r.logger.Debug("заказ получен из кэша", slog.String("order_uid", orderUID))
		return order, nil
	}

	// Кэш промах — идём в БД
	r.logger.Debug("кэш промах, идём в БД", slog.String("order_uid", orderUID))

	order, err := r.queryOrderFromDB(ctx, orderUID)
	if err != nil {
		return nil, err
	}

	// Кладём в кэш для следующих запросов
	r.cache.set(order)

	return order, nil
}

// queryOrderFromDB делает запрос в БД и собирает заказ
func (r *orderRepository) queryOrderFromDB(ctx context.Context, orderUID string) (*models.Order, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT
			o.order_uid, o.track_number, o.entry, o.locale,
			o.internal_signature, o.customer_id, o.delivery_service,
			o.shardkey, o.sm_id, o.date_created, o.oof_shard,

			d.name, d.phone, d.zip, d.city, d.address, d.region, d.email,

			p.transaction, p.request_id, p.currency, p.provider,
			p.amount, p.payment_dt, p.bank, p.delivery_cost, p.goods_total, p.custom_fee,

			i.chrt_id, i.track_number, i.price, i.rid,
			i.name, i.sale, i.size, i.total_price, i.nm_id, i.brand, i.status
		FROM orders o
			JOIN deliveries d ON d.order_uid = o.order_uid
			JOIN payments   p ON p.order_uid = o.order_uid
			JOIN items      i ON i.order_uid = o.order_uid
		WHERE o.order_uid = $1`,
		orderUID,
	)
	if err != nil {
		return nil, fmt.Errorf("ошибка запроса заказа: %w", err)
	}
	defer rows.Close()

	var order *models.Order

	for rows.Next() {
		var item models.Item

		if order == nil {
			order = &models.Order{}
		}

		err = rows.Scan(
			&order.OrderUID, &order.TrackNumber, &order.Entry, &order.Locale,
			&order.InternalSignature, &order.CustomerID, &order.DeliveryService,
			&order.ShardKey, &order.SmID, &order.DateCreated, &order.OofShard,
			&order.Delivery.Name, &order.Delivery.Phone, &order.Delivery.Zip,
			&order.Delivery.City, &order.Delivery.Address, &order.Delivery.Region,
			&order.Delivery.Email,
			&order.Payment.Transaction, &order.Payment.RequestID, &order.Payment.Currency,
			&order.Payment.Provider, &order.Payment.Amount, &order.Payment.PaymentDT,
			&order.Payment.Bank, &order.Payment.DeliveryCost, &order.Payment.GoodsTotal,
			&order.Payment.CustomFee,
			&item.ChrtID, &item.TrackNumber, &item.Price, &item.RID,
			&item.Name, &item.Sale, &item.Size, &item.TotalPrice,
			&item.NmID, &item.Brand, &item.Status,
		)
		if err != nil {
			return nil, fmt.Errorf("ошибка сканирования строки заказа: %w", err)
		}

		order.Items = append(order.Items, item)
	}

	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("rows error: %w", err)
	}

	if order == nil {
		return nil, ErrOrderNotFound
	}

	return order, nil
}

// ─── Insert helpers ───────────────────────────────────────────────────────────

func insertOrder(ctx context.Context, tx pgx.Tx, order *models.Order) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO orders (
			order_uid, track_number, entry, locale,
			internal_signature, customer_id, delivery_service,
			shardkey, sm_id, date_created, oof_shard
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
		ON CONFLICT (order_uid) DO NOTHING`,
		order.OrderUID, order.TrackNumber, order.Entry, order.Locale,
		order.InternalSignature, order.CustomerID, order.DeliveryService,
		order.ShardKey, order.SmID, order.DateCreated, order.OofShard,
	)
	if err != nil {
		return fmt.Errorf("ошибка вставки ордера: %s  %w", order.OrderUID, err)
	}
	return nil
}

func insertDelivery(ctx context.Context, tx pgx.Tx, order *models.Order) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO deliveries (
			order_uid, name, phone, zip,
			city, address, region, email
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
		ON CONFLICT (order_uid) DO NOTHING`,
		order.OrderUID, order.Delivery.Name, order.Delivery.Phone,
		order.Delivery.Zip, order.Delivery.City, order.Delivery.Address,
		order.Delivery.Region, order.Delivery.Email,
	)
	if err != nil {
		return fmt.Errorf("ошибка вставки доставки: %w", err)
	}
	return nil
}

func insertPayment(ctx context.Context, tx pgx.Tx, order *models.Order) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO payments (
			transaction, order_uid, request_id, currency, provider,
			amount, payment_dt, bank, delivery_cost, goods_total, custom_fee
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
		ON CONFLICT (transaction) DO NOTHING`,
		order.Payment.Transaction, order.OrderUID, order.Payment.RequestID,
		order.Payment.Currency, order.Payment.Provider, order.Payment.Amount,
		order.Payment.PaymentDT, order.Payment.Bank, order.Payment.DeliveryCost,
		order.Payment.GoodsTotal, order.Payment.CustomFee,
	)
	if err != nil {
		return fmt.Errorf("ошибка вставки платежа транзакция: %s, ошибка %w", order.Payment.Transaction, err)
	}
	return nil
}

func insertItems(ctx context.Context, tx pgx.Tx, order *models.Order) error {
	for _, item := range order.Items {
		_, err := tx.Exec(ctx, `
			INSERT INTO items (
				chrt_id, order_uid, track_number, price, rid,
				name, sale, size, total_price, nm_id, brand, status
			) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
			ON CONFLICT (chrt_id) DO NOTHING`,
			item.ChrtID, order.OrderUID, item.TrackNumber, item.Price,
			item.RID, item.Name, item.Sale, item.Size, item.TotalPrice,
			item.NmID, item.Brand, item.Status,
		)
		if err != nil {
			return fmt.Errorf("ошибка вставки товара chrt_id=%d: %w", item.ChrtID, err)
		}
	}
	return nil
}