package mq

import (
	"context"
	"fmt"

	"github.com/segmentio/kafka-go"
)

type Producer struct {
	writers map[string]*kafka.Writer
}

// 创建 Producer
func NewProducer(addr string) *Producer {

	return &Producer{

		writers: map[string]*kafka.Writer{

			"order-topic": {

				Addr: kafka.TCP(addr),

				Topic: "order-topic",

				Balancer: &kafka.Hash{},
			},

			"order-retry-topic": {

				Addr: kafka.TCP(addr),

				Topic: "order-retry-topic",

				Balancer: &kafka.Hash{},
			},

			"order-dlq-topic": {

				Addr: kafka.TCP(addr),

				Topic: "order-dlq-topic",

				Balancer: &kafka.Hash{},
			},
		},
	}

}

// 发送消息
func (p *Producer) Send(
	ctx context.Context,
	topic string,
	key string,
	value []byte,
) error {

	fmt.Println(
		"kafka send start:",
		topic,
		key,
	)

	writer, ok := p.writers[topic]

	if !ok {

		return fmt.Errorf(
			"unknown kafka topic: %s",
			topic,
		)

	}

	err := writer.WriteMessages(
		ctx,

		kafka.Message{

			Key: []byte(key),

			Value: value,
		},
	)

	if err != nil {

		fmt.Println(
			"kafka send error:",
			err,
		)

		return err
	}

	fmt.Println(
		"kafka send success:",
		topic,
	)

	return nil
}

// 关闭Producer
func (p *Producer) Close() {

	for _, writer := range p.writers {

		writer.Close()

	}

}
