package mq

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"time"

	"seckill-system/internal/cache"
	"seckill-system/internal/model"
	"seckill-system/internal/service"

	"github.com/segmentio/kafka-go"
)

type Consumer struct {
	Reader *kafka.Reader

	Svc service.OrderService

	Producer service.MessageProducer

	Redis *cache.RedisClient
}

func NewConsumer(
	svc service.OrderService,
	producer service.MessageProducer,
	redis *cache.RedisClient,
) *Consumer {

	return &Consumer{

		Reader: kafka.NewReader(
			kafka.ReaderConfig{
				Brokers: []string{
					"kafka:9092",
				},
				GroupTopics: []string{
					"order-topic",
				},
				GroupID: "order-group",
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

func (c *Consumer) Start(ctx context.Context) {

	log.Println(
		"kafka consumer started",
	)

	for {

		msg, err := c.Reader.FetchMessage(ctx)

		if err != nil {

			log.Println(
				"fetch kafka error:",
				err,
			)

			continue
		}

		var event model.OrderEvent

		err = json.Unmarshal(
			msg.Value,
			&event,
		)

		// ==========================
		// JSON错误
		// ==========================

		if err != nil {

			log.Println(
				"invalid json:",
				err,
			)

			c.sendDLQ(
				ctx,
				msg.Key,
				msg.Value,
				err.Error(),
			)

			if err != nil {

				log.Println(
					"send dlq failed:",
					err,
				)

				// DLQ失败
				// 不commit
				continue
			}

			c.Reader.CommitMessages(
				ctx,
				msg,
			)

			continue

		}

		log.Println(
			"process order:",
			event.EventID,
		)

		// ==========================
		// 业务处理
		// ==========================

		err = c.Svc.ProcessOrder(
			ctx,
			event.EventID,
			event.UserID,
			event.ProductID,
		)

		if err != nil {

			log.Println(
				"process failed:",
				err,
			)

			// MySQL暂时不可用

			if errors.Is(
				err,
				model.ErrDatabaseUnavailable,
			) {
				log.Println(
					"send retry because database unavailable",
				)

				err = SendRetry(
					ctx,
					c.Producer,
					event,
					1,
					err.Error(),
				)

				if err != nil {

					log.Println(
						"send retry failed:",
						err,
					)

					// retry发送失败
					// 不commit
					continue
				}

			} else {

				// 业务错误
				// 进入DLQ

				c.sendDLQ(
					ctx,
					msg.Key,
					msg.Value,
					err.Error(),
				)

				if err != nil {

					log.Println(
						"send dlq failed:",
						err,
					)

					continue
				}

			}

			// 原消息已经转移
			// 可以提交offset

			c.Reader.CommitMessages(
				ctx,
				msg,
			)

			continue

		}

		// ==========================
		// 成功
		// ==========================

		err = c.Reader.CommitMessages(
			ctx,
			msg,
		)

		if err != nil {

			log.Println(
				"commit failed:",
				err,
			)

		} else {

			log.Println(
				"commit success:",
				event.EventID,
			)

		}

	}

}

func (c *Consumer) sendDLQ(
	ctx context.Context,
	key []byte,
	data []byte,
	reason string,
) error {

	msg := map[string]interface{}{

		"key": string(key),

		"message": string(data),

		"reason": reason,

		"time": time.Now(),
	}

	body, err := json.Marshal(msg)

	if err != nil {
		return err
	}

	var event model.OrderEvent
	if err := json.Unmarshal(data, &event); err == nil && c.Redis != nil {
		log.Println("rollback stock for DLQ:", event.ProductID, event.UserID)
		err := c.Redis.IncrStock(ctx, event.ProductID)
		if err != nil {
			log.Println("rollback stock failed:", err)
		}
		err = c.Redis.RemoveBuyLimit(ctx, event.UserID, event.ProductID)
		if err != nil {
			log.Println("remove buy limit failed:", err)
		}
	}

	return c.Producer.Send(
		ctx,
		"order-dlq-topic",
		string(key),
		body,
	)

}
