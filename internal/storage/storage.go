package storage

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"
)

type Cache struct {
	client *redis.Client
	ttl    time.Duration
}

func NewCache(addr string, ttl int) *Cache {
	rdb := redis.NewClient(&redis.Options{
		Addr: addr,
	})

	return &Cache{
		client: rdb,
		ttl:    time.Duration(ttl) * time.Second,
	}
}

func (c *Cache) SetOrder(ctx context.Context, orderID string, data []byte) error {
	return c.client.Set(ctx, "order:"+orderID, data, c.ttl).Err()
}

type Order struct {
	ID     string  `gorm:"type:uuid;primaryKey" json:"id"`
	Name   string  `gorm:"not null" json:"name"`
	Amount float64 `gorm:"not null" json:"amount"`
	Status string  `gorm:"default:'created'" json:"status"`

	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

func NewDatabase(db *gorm.DB) *Database {
	if err := db.AutoMigrate(&Order{}); err != nil {
		panic(err)
	}
	return &Database{
		db: db,
	}
}

type Database struct {
	db *gorm.DB
}

func (db *Database) Create(order *Order) error {
	if result := db.db.Create(order); result.Error != nil {
		return fmt.Errorf("error %v", result.Error.Error())
	}
	return nil
}
