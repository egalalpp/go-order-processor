package queue

import (
	"context"
	"encoding/json"
	"service/internal/storage"

	"github.com/segmentio/kafka-go"
)

type OrderProducer struct {
	writer *kafka.Writer
}

func NewOrderProducer(broker, topic string) *OrderProducer {
	return &OrderProducer{
		writer: &kafka.Writer{
			Addr:     kafka.TCP(broker),
			Topic:    topic,
			Balancer: &kafka.LeastBytes{},
		},
	}
}

func (o *OrderProducer) PushOrder(ctx context.Context, order *storage.Order) error {
	data, err := json.Marshal(order)
	if err != nil {
		return err
	}

	return o.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(order.ID),
		Value: data,
	})
}

func (o *OrderProducer) Close() error {
	return o.writer.Close()
}
