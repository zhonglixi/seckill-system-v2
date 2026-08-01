package service

import "context"

// 消息能力
type MessageProducer interface {
	Send(
		ctx context.Context,
		topic string,
		key string,
		value []byte,
	) error
}

// 订单业务能力
type OrderService interface {
	ProcessOrder(
		ctx context.Context,
		eventID,
		userID,
		productID string,
	) error
}
