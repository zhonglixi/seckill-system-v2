package service

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"seckill-system/internal/cache"
	"seckill-system/internal/model"

	"github.com/google/uuid"
)

type SeckillService struct {
	redis    *cache.RedisClient
	producer MessageProducer
}

func NewSeckillService(redis *cache.RedisClient, producer MessageProducer) *SeckillService {
	return &SeckillService{

		redis: redis,

		producer: producer,
	}
}

func (s *SeckillService) Seckill(
	ctx context.Context,
	userID string,
	productID string,
) error {

	res, err := s.redis.SecKill(
		context.Background(),
		[]string{
			"stock:" + productID,
			"buy:" + userID + ":" + productID,
		},
		userID,
	)

	if err != nil {
		return err
	}

	if res == -1 {
		return fmt.Errorf("stock empty")
	}

	if res == -2 {
		return fmt.Errorf("already bought")
	}

	event := model.OrderEvent{

		EventID: uuid.New().String(),

		EventType: "ORDER_CREATED",

		UserID: userID,

		ProductID: productID,
	}

	payload, err := json.Marshal(event)

	if err != nil {
		return err
	}

	log.Println(
		"send kafka event:",
		event.EventID,
	)

	err = s.producer.Send(
		context.Background(),
		"order-topic",
		event.EventID,
		payload,
	)

	if err != nil {
		log.Println(
			"producer error:",
			err,
		)
	}

	return err

}
