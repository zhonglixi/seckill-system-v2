# 高并发秒杀系统 V2

基于 Go 语言开发的高并发秒杀系统，采用 **Redis 预扣库存 + Kafka 异步削峰 + MySQL 持久化** 架构，具备完整的重试机制、死信队列（DLQ）和库存补偿机制。

## 架构图

```
                          ┌─────────────────────────────────────────────────┐
                          │                    Docker Compose                 │
                          │                                                 │
   POST /seckill          │  ┌──────┐    ┌───────┐    ┌───────┐    ┌──────┐ │
  ──────────────────────► │  │ Gin  │───►│ Redis │───►│ Kafka │───►│MySQL │ │
  {userID, productID}     │  │ HTTP │    │ (Lua) │    │       │    │      │ │
                          │  └──────┘    └───────┘    └───┬───┘    └──────┘ │
                          │       SeckillService    order-topic             │
                          │                              │                   │
                          │                    ┌─────────┼─────────┐         │
                          │                    │         │         │         │
                          │               ┌────┴───┐ ┌───┴────┐ ┌──┴─────┐  │
                          │               │Consumer│ │Consumer│ │Consumer│  │
                          │               │   #1   │ │   #2   │ │  #3/#4 │  │
                          │               └────┬───┘ └───┬────┘ └──┬─────┘  │
                          │                    │         │         │        │
                          │              ┌─────┴─────────┴─────────┘        │
                          │              │                                  │
                          │       失败时发重试               业务错误进DLQ  │
                          │              │                        │        │
                          │       ┌──────▼──────┐          ┌──────▼──────┐ │
                          │       │RetryConsumer │          │    DLQ      │ │
                          │       │             │          │             │ │
                          │       │ 5s→10s→20s  │          │ 回滚Redis   │ │
                          │       │ →30s (4次)  │          │ 解除购买限制 │ │
                          │       └──────┬──────┘          └─────────────┘ │
                          │              │                                  │
                          │       重试≥4次进DLQ                              │
                          │                                                 │
                          └─────────────────────────────────────────────────┘
```

## 技术栈

| 组件         | 技术               | 版本    |
| ------------ | ------------------ | ------- |
| 语言         | Go                 | 1.21+   |
| Web 框架     | Gin                | v1.12.0 |
| 缓存         | Redis              | 7.x     |
| 消息队列     | Kafka (KRaft 模式) | 3.7.1   |
| 数据库       | MySQL              | 8.0     |
| Kafka 客户端 | segmentio/kafka-go | v0.4.51 |
| Redis 客户端 | go-redis/v8        | v8.11.5 |
| 容器化       | Docker Compose     | -       |

## 核心特性

### 1. Redis 原子扣库存（Lua 脚本）

使用 Lua 脚本实现「查库存 → 判重 → 扣减」三步原子操作，防止超卖和重复购买：

```lua
local stock = tonumber(redis.call("GET", KEYS[1]) or "0")
if stock <= 0 then return -1 end                    -- 库存不足
if redis.call("EXISTS", KEYS[2]) == 1 then return -2 end  -- 重复购买
redis.call("DECR", KEYS[1])
redis.call("SET", KEYS[2], ARGV[1])
return 1
```

### 2. Kafka 异步削峰

- 秒杀请求先扣 Redis 库存，再通过 Kafka 异步写 MySQL
- 4 个消费者并行消费，避免数据库压力过大
- 使用消费者组（GroupID）实现分区负载均衡

### 3. 指数退避重试机制

消费失败时按指数退避策略重试，缓解瞬时故障：

| 重试次数 | 等待时间 |
| -------- | -------- |
| 第 1 次  | 5s       |
| 第 2 次  | 10s      |
| 第 3 次  | 20s      |
| 第 4 次  | 30s      |

超过 4 次后进入死信队列。

### 4. 死信队列（DLQ）+ 库存补偿

重试耗尽后进入 DLQ，自动执行库存补偿：

- 回滚 Redis 库存（`INCR stock:productID`）
- 解除用户购买限制（`DEL buy:userID:productID`）
- 保证 Redis 与 MySQL 的最终一致性

### 5. 启动库存同步

系统启动时从 MySQL `products` 表同步库存到 Redis，防止缓存与数据库不一致。

## 项目结构

```
seckill-system-v2/
├── cmd/
│   └── main.go                 # 程序入口，组件初始化与启动
├── config/
│   ├── kafka.go                # Kafka 配置（地址、Topic、消费者数量）
│   ├── redis.go                # Redis 配置
│   └── worker.go               # Worker 配置
├── internal/
│   ├── api/
│   │   └── seckill_handler.go  # HTTP Handler，处理 /seckill 请求
│   ├── cache/
│   │   └── redis.go            # Redis 客户端，Lua 脚本扣库存
│   ├── middleware/
│   │   └── ratelimit.go        # 令牌桶限流中间件
│   ├── model/
│   │   ├── event.go            # 订单事件模型
│   │   ├── retry.go            # 重试消息模型
│   │   ├── order_status.go     # 订单状态枚举
│   │   └── error.go            # 错误定义
│   ├── mq/
│   │   ├── producer.go         # Kafka 生产者
│   │   ├── consumer.go         # Kafka 消费者（消费 order-topic）
│   │   ├── retry.go            # 重试消息发送 + 退避策略
│   │   ├── retry_consumer.go   # 重试消费者（消费 order-retry-topic）
│   │   └── dlq.go              # 死信队列发送
│   ├── repository/
│   │   └── order_repo.go       # 数据库操作（订单 CRUD、库存更新）
│   └── service/
│       ├── interface.go        # 服务接口定义
│       ├── seckill_service.go  # 秒杀业务逻辑（Redis 扣库存 → Kafka）
│       └── order_service.go    # 订单处理逻辑（创建订单 → 扣 MySQL 库存）
├── benchmark/
│   └── main.go                 # 压测脚本
├── kafka-init/
│   └── init-topic.sh           # Kafka Topic 初始化脚本
├── sql/
│   └── init.sql                # 数据库初始化脚本
├── docker-compose.yml          # Docker Compose 编排
├── go.mod
└── go.sum
```

## Kafka Topic 设计

| Topic               | 分区数 | 用途                       |
| ------------------- | ------ | -------------------------- |
| `order-topic`       | 4      | 主业务消息，秒杀成功后写入 |
| `order-retry-topic` | 4      | 重试消息，消费失败时写入   |
| `order-dlq-topic`   | 1      | 死信队列，重试耗尽后写入   |

## 快速开始

### 环境要求

- Docker & Docker Compose

### 1. 启动服务

```bash
docker-compose up -d
```

这将启动以下容器：

- MySQL 8.0（端口 3307）
- Redis 7（端口 6380）
- Kafka 3.7.1 KRaft 模式（端口 9093）
- Kafka Topic 初始化容器
- 应用服务（端口 8081）

### 2. 验证服务状态

```bash
docker-compose ps
```

确保所有容器状态为 `Running`。

### 3. 发起秒杀请求

```bash
curl -X POST http://localhost:8081/seckill \
  -H "Content-Type: application/json" \
  -d '{"userID":"user1","productID":"product1"}'
```

成功响应：

```json
{"msg":"success"}
```

失败响应（库存不足）：

```json
{"msg":"fail","err":"stock empty"}
```

失败响应（重复购买）：

```json
{"msg":"fail","err":"already bought"}
```

### 4. 运行压测

```bash
go run benchmark/main.go
```

压测结果示例：

```
========== Benchmark Result ==========
Total Requests:    10000
Concurrency:       100
Duration:          11.18s
QPS:               894.32
Success:           10000
Stock Empty:       0
Already Bought:    0
Other:             0
=====================================
```

## API 接口

### POST /seckill

秒杀接口，先扣 Redis 库存，再异步发送 Kafka 消息创建订单。

**请求参数：**

```json
{
  "userID": "user1",
  "productID": "product1"
}
```

**响应：**

```json
{"msg": "success"}
```

## 数据库设计

### products 表

| 字段       | 类型         | 说明            |
| ---------- | ------------ | --------------- |
| id         | VARCHAR(64)  | 商品 ID（主键） |
| name       | VARCHAR(255) | 商品名称        |
| stock      | INT          | 库存数量        |
| version    | INT          | 乐观锁版本号    |
| created_at | TIMESTAMP    | 创建时间        |
| updated_at | TIMESTAMP    | 更新时间        |

### orders 表

| 字段       | 类型        | 说明                |
| ---------- | ----------- | ------------------- |
| id         | BIGINT      | 自增主键            |
| event_id   | VARCHAR(64) | 事件 ID（唯一索引） |
| user_id    | VARCHAR(64) | 用户 ID             |
| product_id | VARCHAR(64) | 商品 ID             |
| status     | INT         | 订单状态            |
| version    | INT         | 乐观锁版本号        |

## 消息流转

```
秒杀请求
  │
  ▼
Redis Lua 脚本（查库存 → 判重 → 扣减）
  │
  ├─ 库存不足 (-1) ──► 返回 "stock empty"
  ├─ 重复购买 (-2) ──► 返回 "already bought"
  └─ 扣减成功 (1)
        │
        ▼
  发送 Kafka 消息到 order-topic
        │
        ▼
  Consumer 消费
        │
        ├─ 成功 ──► 创建订单 + 扣 MySQL 库存
        │
        └─ 失败
              │
              ├─ MySQL 不可用 ──► 发送重试消息到 order-retry-topic
              │                       │
              │                       ▼
              │                 RetryConsumer 消费
              │                       │
              │                   ├─ 成功 ──► 创建订单
              │                   └─ 失败
              │                         ├─ 重试 < 4 次 ──► 继续重试
              │                         └─ 重试 ≥ 4 次 ──► 进入 DLQ
              │
              └─ 业务错误 ──► 进入 DLQ
                                  │
                                  ▼
                            回滚 Redis 库存
                            解除购买限制
```

## 踩坑记录

### Kafka 消费者组分区分配为 0

**问题**：使用 `segmentio/kafka-go` 时，消费者组的 `FetchMessage` 阻塞，通过 `kafka-consumer-groups.sh` 查看发现分区分配为 0。

**原因**：在 `kafka.ReaderConfig` 中使用了 `Topic` 参数而非 `GroupTopics`，导致消费者组无法正确订阅 topic。

**解决**：

```go
// 错误写法：Topic + GroupID 会导致分区分配为 0
kafka.NewReader(kafka.ReaderConfig{
    Topic:   "order-topic",
    GroupID: "order-group",
})

// 正确写法：使用 GroupTopics
kafka.NewReader(kafka.ReaderConfig{
    GroupTopics: []string{"order-topic"},
    GroupID:     "order-group",
    StartOffset: kafka.FirstOffset,
    MaxWait:     5 * time.Second,
})
```

## License

MIT
