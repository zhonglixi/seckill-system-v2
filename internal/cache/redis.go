package cache

import (
	"context"
	"fmt"

	"github.com/go-redis/redis/v8"
)

type RedisClient struct {
	Client *redis.Client
}

func NewRedisClient(addr string) *RedisClient {
	return &RedisClient{
		Client: redis.NewClient(&redis.Options{
			Addr: addr,
		}),
	}
}

func (r *RedisClient) SetStock(ctx context.Context, productID string, stock int) error {
	return r.Client.Set(ctx, "stock:"+productID, stock, 0).Err()
}

func (r *RedisClient) IncrStock(ctx context.Context, productID string) error {
	return r.Client.Incr(ctx, "stock:"+productID).Err()
}

func (r *RedisClient) RemoveBuyLimit(ctx context.Context, userID, productID string) error {
	return r.Client.Del(ctx, "buy:"+userID+":"+productID).Err()
}

var LuaScript = `
local stock = tonumber(redis.call("GET", KEYS[1]) or "0")

if stock <= 0 then
    return -1
end

if redis.call("EXISTS", KEYS[2]) == 1 then
    return -2
end

redis.call("DECR", KEYS[1])
redis.call("SET", KEYS[2], ARGV[1])

return 1
`

//func (r *RedisClient) SecKill(ctx context.Context, keys []string, args ...interface{}) (int64, error) {
//	res, err := r.Client.Eval(ctx, LuaScript, keys, args...).Result()
//	if err != nil {
//		return -99, err
//	}
//	return res.(int64), nil
//}

func (r *RedisClient) SecKill(ctx context.Context, keys []string, args ...interface{}) (int64, error) {

	val, err := r.Client.Get(ctx, keys[0]).Result()

	fmt.Println(
		"redis debug:",
		"key=", keys[0],
		"value=", val,
		"err=", err,
	)

	res, err := r.Client.Eval(
		ctx,
		LuaScript,
		keys,
		args...,
	).Result()

	if err != nil {
		return -99, err
	}

	return res.(int64), nil
}
