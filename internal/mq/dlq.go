package mq

import (
	"context"
	"encoding/json"
	"log"
	"seckill-system/internal/service"

	"seckill-system/internal/model"
)

func SendDLQ(
	ctx context.Context,
	producer service.MessageProducer,
	msg model.DLQMessage,
) error {

	data, err := json.Marshal(msg)

	if err != nil {
		return err
	}

	err = producer.Send(
		ctx,
		"order-dlq-topic",
		msg.Event.EventID,
		data,
	)

	if err != nil {

		log.Println(
			"send dlq failed:",
			err,
		)

	}

	return err
}
