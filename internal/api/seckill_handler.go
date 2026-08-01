package api

import (
	"seckill-system/internal/service"

	"github.com/gin-gonic/gin"
)

type SeckillHandler struct {
	Service *service.SeckillService
}

func NewSeckillHandler(s *service.SeckillService) *SeckillHandler {
	return &SeckillHandler{Service: s}
}

type SeckillRequest struct {
	UserID    string `json:"userID"`
	ProductID string `json:"productID"`
}

func (h *SeckillHandler) Seckill(c *gin.Context) {

	var req SeckillRequest

	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(400, gin.H{
			"msg": "invalid request",
			"err": err.Error(),
		})
		return
	}

	err := h.Service.Seckill(
		c.Request.Context(),
		req.UserID,
		req.ProductID,
	)

	if err != nil {
		c.JSON(200, gin.H{
			"msg": "fail",
			"err": err.Error(),
		})
		return
	}

	c.JSON(200, gin.H{
		"msg": "success",
	})
}
