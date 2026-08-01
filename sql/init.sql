CREATE DATABASE IF NOT EXISTS seckill;

USE seckill;

CREATE TABLE IF NOT EXISTS products (
    id VARCHAR(64) PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    stock INT NOT NULL DEFAULT 0,
    version INT NOT NULL DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

INSERT IGNORE INTO products(id, name, stock) VALUES ('product1', 'iPhone 15', 10);
INSERT IGNORE INTO products(id, name, stock) VALUES ('1001', '小米手机', 10);

CREATE TABLE IF NOT EXISTS orders (
                        id BIGINT AUTO_INCREMENT PRIMARY KEY,
                        event_id VARCHAR(64) NOT NULL,
                        user_id VARCHAR(64) NOT NULL,
                        product_id VARCHAR(64) NOT NULL,
                        status INT NOT NULL DEFAULT 0,
                        version INT NOT NULL DEFAULT 0,
                        UNIQUE KEY uk_event_id(event_id)
);

