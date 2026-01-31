package handlers

import (
	"context"
	"net/http"
	"service/internal/queue"
	"service/internal/storage"
	"time"

	"github.com/gin-gonic/gin"
)

type OrderHandler struct {
	Producer *queue.OrderProducer
}

func NewOrderHandler(producer *queue.OrderProducer) *OrderHandler {
	return &OrderHandler{
		Producer: producer,
	}
}

func (h *OrderHandler) CreateOrder(c *gin.Context) {
	var order storage.Order

	if err := c.ShouldBindJSON(&order); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"status": "error",
			"error":  err.Error(),
		})
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := h.Producer.PushOrder(ctx, &order); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"status": "error",
			"error":  err.Error(),
		})
	}

	c.JSON(http.StatusAccepted, gin.H{
		"status": "ok",
	})

}
