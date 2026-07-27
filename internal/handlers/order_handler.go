package handlers

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"order-service/internal/repositories"
)

type OrderHandler struct {
	repo   repositories.OrderRepository
	logger *slog.Logger
}

func NewOrderHandler(repo repositories.OrderRepository, logger *slog.Logger) *OrderHandler {
	return &OrderHandler{
		repo:   repo,
		logger: logger,
	}
}


func (handler *OrderHandler) GetOrder(resposneWriter http.ResponseWriter, request *http.Request) {
	orderUID := request.PathValue("order_uid") 
	if orderUID == "" {
		handler.writeError(resposneWriter, http.StatusBadRequest, "order_uid не заполнено")
		return
	}

	order, err := handler.repo.FindByUID(request.Context(), orderUID)
	if err != nil {
		if errors.Is(err, repositories.ErrOrderNotFound) {
			handler.writeError(resposneWriter, http.StatusNotFound, err.Error())
			return
		}

		handler.logger.Error("Ошибка получения ордера",
			slog.String("order_uid", orderUID),
			slog.String("error", err.Error()),
		)
		handler.writeError(resposneWriter, http.StatusInternalServerError, "internal server error")
		return
	}

	handler.writeJSON(resposneWriter, http.StatusOK, order)
}

func (h *OrderHandler) writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	if err := json.NewEncoder(w).Encode(v); err != nil {
		h.logger.Error("failed to encode response",
			slog.String("error", err.Error()),
		)
	}
}

func (h *OrderHandler) writeError(w http.ResponseWriter, status int, msg string) {
	h.writeJSON(w, status, map[string]string{"error": msg})
}