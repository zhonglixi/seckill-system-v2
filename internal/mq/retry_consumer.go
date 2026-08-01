package mq

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"seckill-system/internal/cache"
	"seckill-system/internal/model"
	"seckill-system/internal/service"

	"github.com/segmentio/kafka-go"
)

type RetryConsumer struct {
	Reader *kafka.Reader

	Svc service.OrderService

	Producer service.MessageProducer

	Redis *cache.RedisClient
}

func NewRetryConsumer(
	svc service.OrderService,
	producer service.MessageProducer,
	redis *cache.RedisClient,
) *RetryConsumer {

	return &RetryConsumer{

		Reader: kafka.NewReader(
			kafka.ReaderConfig{
				Brokers: []string{
					"kafka:9092",
				},
				GroupTopics: []string{
					"order-retry-topic",
				},
				GroupID: "order-retry-group",
				MinBytes: 1,
				MaxBytes: 10e6,
				StartOffset: kafka.FirstOffset,
				MaxWait: 5 * time.Second,
			},
		),

		Svc: svc,

		Producer: producer,

		Redis: redis,
	}

}

func (c *RetryConsumer) Start(ctx context.Context) {

	log.Println(
		"retry consumer started",
	)

	for {

		log.Println("waiting retry message...")

		log.Println("before fetch retry message")
		m, err := c.Reader.FetchMessage(ctx)

		if err != nil {

			log.Println(
				"fetch retry error:",
				err,
			)
			time.Sleep(time.Second)
			continue
		}

		log.Println(
			"after fetch retry message",
			string(m.Value),
		)

		log.Println(
			"retry fetch success:",
			string(m.Value),
		)

		var retryMsg model.RetryMessage

		err = json.Unmarshal(
			m.Value,
			&retryMsg,
		)

		if err != nil {

			log.Println(
				"invalid retry message:",
				err,
			)

			c.Reader.CommitMessages(
				ctx,
				m,
			)

			continue

		}

		// =====================
		// 判断是否到重试时间
		// =====================

		now := time.Now().Unix()

		if now < retryMsg.NextRetryTime {

			wait := retryMsg.NextRetryTime - now

			log.Println(
				"retry waiting:",
				wait,
				"seconds",
			)

			time.Sleep(
				time.Duration(wait) * time.Second,
			)

		}

		event := retryMsg.Event

		log.Println(
			"retry process:",
			event.EventID,
			"count:",
			retryMsg.RetryCount,
		)

		err = c.Svc.ProcessOrder(
			ctx,
			event.EventID,
			event.UserID,
			event.ProductID,
		)

		if err != nil {

			// 超过最大次数

			if retryMsg.RetryCount >= 4 {

				log.Println(
					"retry exceed limit:",
					event.EventID,
				)

				dlq := model.DLQMessage{

					Event: event,

					RetryCount: retryMsg.RetryCount,

					Reason: err.Error(),

					FailedAt: time.Now().Unix(),
				}

				if c.Redis != nil {
					log.Println("rollback stock for DLQ (retry):", event.ProductID, event.UserID)
					err := c.Redis.IncrStock(ctx, event.ProductID)
					if err != nil {
						log.Println("rollback stock failed:", err)
					}
					err = c.Redis.RemoveBuyLimit(ctx, event.UserID, event.ProductID)
					if err != nil {
						log.Println("remove buy limit failed:", err)
					}
				}

				SendDLQ(
					ctx,
					c.Producer,
					dlq,
				)

				c.Reader.CommitMessages(
					ctx,
					m,
				)

				continue
			}

			// 再次retry

			SendRetry(
				ctx,
				c.Producer,
				event,
				retryMsg.RetryCount+1,
				err.Error(),
			)

			err := c.Reader.CommitMessages(ctx, m)

			if err != nil {
				log.Println("commit retry offset failed:", err)
			}

			continue

		}

		// 成功

		log.Println(
			"retry success:",
			event.EventID,
		)

		err = c.Reader.CommitMessages(ctx, m)

		if err != nil {
			log.Println("commit retry offset failed:", err)
		}

	}

}
