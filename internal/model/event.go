package model

type OrderEvent struct {
	EventID   string `json:"eventID"`
	EventType string `json:"eventType"`
	UserID    string `json:"userID"`
	ProductID string `json:"productID"`
}
