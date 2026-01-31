package main

import (
	"context"
	"fmt"
	"log"
	handlers "service/internal/http"
	"service/internal/queue"
	"service/internal/storage"
	"sync"

	"github.com/gin-gonic/gin"
	"github.com/ilyakaznacheev/cleanenv"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

type Config struct {
	Postgres struct {
		URL string `env:"DB_URL" env-required:"true"`
	}
	Redis struct {
		Addr     string `env:"REDIS_ADDR" env-default:"localhost:6379"`
		Password string `env:"REDIS_PASSWORD" env-default:""`
		TTL      int    `env:"REDIS_TTL_SECONDS" env-default:"300"`
	}

	Kafka struct {
		Broker string `env:"KAFKA_BROKER" env-default:"localhost:9092"`
		Topic  string `env:"KAFKA_TOPIC" env-default:"orders_topic"`
	}
}

var (
	instance *Config
	doOnce   sync.Once
)

func GetConfig() *Config {
	doOnce.Do(func() {
		instance = &Config{}
		if err := cleanenv.ReadConfig(".env", instance); err != nil {
			log.Println("failed to read .env file")
			if err := cleanenv.ReadEnv(instance); err != nil {
				fmt.Println("failed to read")
			}
		}
	})
	return instance
}

func main() {
	cfg := GetConfig()
	db, err := gorm.Open(postgres.Open(cfg.Postgres.URL), &gorm.Config{})
	if err != nil {
		panic(err)
	}

	producer := queue.NewOrderProducer(cfg.Kafka.Broker, cfg.Kafka.Topic)

	orderHandler := handlers.NewOrderHandler(producer)
	database := storage.NewDatabase(db)
	cache := storage.NewCache(cfg.Redis.Addr, cfg.Redis.TTL)

	orderConsumer := queue.NewOrderConsumer(cfg.Kafka.Broker, cfg.Kafka.Topic, database, cache)
	go orderConsumer.Start(context.Background())

	r := gin.Default()
	r.POST("/order", orderHandler.CreateOrder)
	r.Run(":8089")
}

/*
curl -X POST http://localhost:8089/order \
     -H "Content-Type: application/json" \
     -d '{
       "id": "id",
       "name": "order name",
       "amount": amount,
       "status": "status"
     }'

*/
