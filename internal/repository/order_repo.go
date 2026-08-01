package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"seckill-system/internal/model"
)

type OrderRepo struct {
	DB *sql.DB
}

func NewOrderRepo(db *sql.DB) *OrderRepo {
	return &OrderRepo{DB: db}
}

func (r *OrderRepo) GetProductStock(productID string) (int, error) {
	var stock int
	err := r.DB.QueryRow("SELECT stock FROM products WHERE id = ?", productID).Scan(&stock)
	if err != nil {
		if err == sql.ErrNoRows {
			return 0, fmt.Errorf("product not found: %s", productID)
		}
		return 0, err
	}
	return stock, nil
}

func (r *OrderRepo) UpdateProductStock(productID string, delta int) error {
	_, err := r.DB.Exec("UPDATE products SET stock = stock + ?, version = version + 1 WHERE id = ?", delta, productID)
	return err
}

func (r *OrderRepo) ListAllProducts() ([]struct {
	ID    string `json:"id"`
	Stock int    `json:"stock"`
}, error) {
	rows, err := r.DB.Query("SELECT id, stock FROM products")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var products []struct {
		ID    string `json:"id"`
		Stock int    `json:"stock"`
	}

	for rows.Next() {
		var p struct {
			ID    string `json:"id"`
			Stock int    `json:"stock"`
		}
		if err := rows.Scan(&p.ID, &p.Stock); err != nil {
			return nil, err
		}
		products = append(products, p)
	}

	return products, nil
}

func (r *OrderRepo) CreateInitOrder(userID, productID string) error {
	_, err := r.DB.Exec(
		"INSERT INTO orders(user_id, product_id, status) VALUES (?, ?, ?)",
		userID, productID, model.OrderInit,
	)
	return err
}

func (r *OrderRepo) CreateOrder(
	eventID,
	userID,
	productID string,
) error {

	_, err := r.DB.Exec(`

	INSERT IGNORE INTO orders(
		event_id,
		user_id,
		product_id,
		status
	)

	VALUES(?,?,?,?)

	`,
		eventID,
		userID,
		productID,
		model.OrderSuccess,
	)

	if err != nil {
		return err
	}

	return nil

}

func (r *OrderRepo) UpdateStatusCAS(eventID string, oldStatus int, newStatus int, oldVersion int) error {

	result, err := r.DB.Exec(
		`
		UPDATE orders
		SET 
		    status=?,
		    version=version+1
		WHERE
		    event_id=?
		AND
		    status=?
		AND
		    version=?
		`,
		newStatus,
		eventID,
		oldStatus,
		oldVersion,
	)

	if err != nil {
		return err
	}

	rows, err := result.RowsAffected()

	if err != nil {
		return err
	}

	if rows == 0 {
		return fmt.Errorf("status changed")
	}

	return nil
}

func (r *OrderRepo) CreateOrderWithOutbox(ctx context.Context, event model.OrderEvent) error {

	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}

	// 1. 写订单
	_, err = tx.Exec(`
	INSERT INTO orders(event_id, user_id, product_id, status)
	VALUES (?, ?, ?, ?)`,
		event.EventID, event.UserID, event.ProductID, model.OrderInit,
	)
	if err != nil {
		tx.Rollback()
		return err
	}
	// 2. 写 outbox
	payload, err := json.Marshal(event)
	if err != nil {
		tx.Rollback()
		return err
	}
	_, err = tx.Exec(`INSERT INTO outbox_event(event_id,event_type,payload,status)
	VALUES (?, ?, ?, 0)`,
		event.EventID,
		event.EventType,
		payload,
	)
	if err != nil {
		tx.Rollback()
		return err
	}

	return tx.Commit()
}
