package queue

import (
	"context"
	"encoding/json"
	"log"
	"service/internal/storage"

	"github.com/segmentio/kafka-go"
)

type OrderConsumer struct {
	reader *kafka.Reader
	db     *storage.Database
	cache  *storage.Cache
}

func NewOrderConsumer(broker string, topic string, db *storage.Database, cache *storage.Cache) *OrderConsumer {
	return &OrderConsumer{
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers: []string{broker},
			Topic:   topic,
			GroupID: "group ID",
		}),
		db:    db,
		cache: cache,
	}
}

func (c *OrderConsumer) Start(ctx context.Context) {
	log.Println("Consumer started...Waiting")
	for {
		msg, err := c.reader.ReadMessage(ctx)
		if err != nil {
			log.Printf("Error reading message: %v", err)
			continue
		}

		var order storage.Order
		if err := json.Unmarshal(msg.Value, &order); err != nil {
			log.Printf("Failed to unmarshal order: %v", err)
			continue
		}

		if err := c.db.Create(&order); err != nil {
			log.Printf("DB error: %v", err)
			continue
		}

		// 4. Пишем в Redis
		if err := c.cache.SetOrder(ctx, order.ID, msg.Value); err != nil {
			log.Printf("Cache error: %v", err)
		}

		log.Printf("Order %s successfully processed and cached", order.ID)
	}
}
