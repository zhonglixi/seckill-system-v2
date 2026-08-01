package service

import (
	"context"
	"fmt"
	"seckill-system/internal/model"
	"seckill-system/internal/repository"
)

type OrderServiceImpl struct {
	repo *repository.OrderRepo
}

func NewOrderService(repo *repository.OrderRepo) *OrderServiceImpl {
	return &OrderServiceImpl{repo: repo}
}

func (s *OrderServiceImpl) ProcessOrder(
	ctx context.Context,
	eventID string,
	userID string,
	productID string,
) error {

	err := s.repo.CreateOrder(
		eventID,
		userID,
		productID,
	)

	if err != nil {

		return fmt.Errorf(
			"%w: %v",
			model.ErrDatabaseUnavailable,
			err,
		)

	}

	err = s.repo.UpdateProductStock(productID, -1)
	if err != nil {
		return fmt.Errorf("update stock failed: %v", err)
	}

	return nil

}
