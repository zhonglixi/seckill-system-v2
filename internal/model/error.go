package model

import "errors"

var (
	ErrDatabaseUnavailable = errors.New(
		"database unavailable",
	)

	ErrInvalidMessage = errors.New(
		"invalid message",
	)
)
