package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

const (
	baseURL     = "http://localhost:8081"
	concurrency = 100
	totalReq    = 10000
)

type result struct {
	success int64
	fail    int64
	stock   int64
	bought  int64
	other   int64
}

func main() {
	var wg sync.WaitGroup
	var res result

	start := time.Now()

	// 先预热库存
	fmt.Println("warming up stock...")
	setStock("product1", 10000)

	sem := make(chan struct{}, concurrency)

	for i := 0; i < totalReq; i++ {
		wg.Add(1)
		sem <- struct{}{}

		go func(idx int) {
			defer wg.Done()
			defer func() { <-sem }()

			userID := fmt.Sprintf("user%d", idx)
			resp := seckill(userID, "product1")

			switch resp {
			case "success":
				atomic.AddInt64(&res.success, 1)
			case "stock empty":
				atomic.AddInt64(&res.stock, 1)
			case "already bought":
				atomic.AddInt64(&res.bought, 1)
			default:
				atomic.AddInt64(&res.other, 1)
			}
		}(i)
	}

	wg.Wait()
	duration := time.Since(start)

	fmt.Println("\n========== Benchmark Result ==========")
	fmt.Printf("Total Requests:    %d\n", totalReq)
	fmt.Printf("Concurrency:       %d\n", concurrency)
	fmt.Printf("Duration:          %v\n", duration)
	fmt.Printf("QPS:               %.2f\n", float64(totalReq)/duration.Seconds())
	fmt.Printf("Success:           %d\n", res.success)
	fmt.Printf("Stock Empty:       %d\n", res.stock)
	fmt.Printf("Already Bought:    %d\n", res.bought)
	fmt.Printf("Other:             %d\n", res.other)
	fmt.Println("=====================================")
}

func seckill(userID, productID string) string {
	body, _ := json.Marshal(map[string]string{
		"userID":    userID,
		"productID": productID,
	})

	resp, err := http.Post(baseURL+"/seckill", "application/json", bytes.NewReader(body))
	if err != nil {
		return "error"
	}
	defer resp.Body.Close()

	var result map[string]interface{}
	json.NewDecoder(resp.Body).Decode(&result)

	if msg, ok := result["msg"].(string); ok {
		if msg == "success" {
			return "success"
		}
		if msg == "fail" {
			if errMsg, ok := result["err"].(string); ok {
				return errMsg
			}
		}
	}
	return "unknown"
}

func setStock(productID string, stock int) {
	// 通过 Redis 直接设置库存
	// 实际使用时可以通过一个初始化接口或直接操作 Redis
}
