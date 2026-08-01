package model

type RetryMessage struct {
	Event OrderEvent `json:"event"`

	RetryCount int `json:"retry_count"`

	NextRetryTime int64 `json:"next_retry_time"`

	Reason string `json:"reason"`
}

type DLQMessage struct {
	Event OrderEvent

	RetryCount int

	Reason string

	FailedAt int64
}
