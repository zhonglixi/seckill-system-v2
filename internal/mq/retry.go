package mq

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"seckill-system/internal/model"
	"seckill-system/internal/service"
)

func SendRetry(
	ctx context.Context,
	producer service.MessageProducer,
	event model.OrderEvent,
	retryCount int,
	reason string,
) error {

	retryMsg := model.RetryMessage{

		Event: event,

		RetryCount: retryCount,

		Reason: reason,

		NextRetryTime: time.Now().
			Add(
				getRetryDelay(retryCount),
			).
			Unix(),
	}

	data, err := json.Marshal(
		retryMsg,
	)

	if err != nil {

		return err

	}

	log.Println(
		"send retry message:",
		string(data),
	)

	err = producer.Send(
		ctx,
		"order-retry-topic",
		event.EventID,
		data,
	)

	if err != nil {

		log.Println(
			"send retry failed:",
			err,
		)

		return err
	}

	log.Println(
		"send retry success:",
		event.EventID,
	)

	return nil
}

func getRetryDelay(
	count int,
) time.Duration {

	switch count {

	case 1:
		return 5 * time.Second

	case 2:
		return 10 * time.Second

	case 3:
		return 20 * time.Second

	default:
		return 30 * time.Second
	}
}
