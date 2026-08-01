package main

import (
	"context"
	"database/sql"
	"log"
	"seckill-system/config"
	"seckill-system/internal/api"
	"seckill-system/internal/cache"
	"seckill-system/internal/mq"
	"seckill-system/internal/repository"
	"seckill-system/internal/service"
	"time"

	"github.com/gin-gonic/gin"
	_ "github.com/go-sql-driver/mysql"
)

func syncStockToRedis(repo *repository.OrderRepo, redis *cache.RedisClient) {
	log.Println("syncing stock from MySQL to Redis...")
	products, err := repo.ListAllProducts()
	if err != nil {
		log.Println("failed to list products:", err)
		return
	}
	for _, p := range products {
		err := redis.SetStock(context.Background(), p.ID, p.Stock)
		if err != nil {
			log.Printf("failed to sync stock for %s: %v", p.ID, err)
		} else {
			log.Printf("synced stock for %s: %d", p.ID, p.Stock)
		}
	}
	log.Println("stock sync completed")
}

func main() {

	db, err := sql.Open(
		"mysql",
		"root:123456@tcp(mysql:3306)/seckill",
	)

	if err != nil {
		panic(err)
	}

	db.SetMaxOpenConns(100)
	db.SetMaxIdleConns(20)
	db.SetConnMaxLifetime(time.Hour)

	if err := db.Ping(); err != nil {
		panic("db not connect:" + err.Error())
	}

	repo := repository.NewOrderRepo(db)

	redisClient := cache.NewRedisClient(config.RedisAddr)
	producer := mq.NewProducer(
		config.KafkaAddr,
	)

	defer producer.Close()

	syncStockToRedis(repo, redisClient)

	seckillSvc := service.NewSeckillService(
		redisClient,
		producer,
	)

	orderSvc := service.NewOrderService(repo)

	ctx := context.Background()

	for i := 0; i < config.KafkaConsumerNum; i++ {

		consumer := mq.NewConsumer(
			orderSvc,
			producer,
			redisClient,
		)

		go consumer.Start(ctx)

	}

	retryConsumer := mq.NewRetryConsumer(
		orderSvc,
		producer,
		redisClient,
	)

	go retryConsumer.Start(ctx)

	handler := api.NewSeckillHandler(seckillSvc)

	r := gin.Default()

	r.POST(
		"/seckill",
		handler.Seckill,
	)

	r.Run(":8080")
}
