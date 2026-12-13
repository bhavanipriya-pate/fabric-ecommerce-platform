-- Source system (OLTP) for the Fabric e-commerce platform
-- Run CREATE SCHEMA alone first, then the tables.

CREATE SCHEMA shop;

CREATE TABLE shop.customers (
    customer_id  INT IDENTITY(1,1) PRIMARY KEY,
    first_name   NVARCHAR(50)  NOT NULL,
    last_name    NVARCHAR(50)  NOT NULL,
    email        NVARCHAR(100) NOT NULL UNIQUE,
    city         NVARCHAR(50)  NULL,
    country      NVARCHAR(50)  NOT NULL DEFAULT 'Netherlands',
    created_at   DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    updated_at   DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

CREATE TABLE shop.products (
    product_id   INT IDENTITY(1,1) PRIMARY KEY,
    product_name NVARCHAR(100) NOT NULL,
    category     NVARCHAR(50)  NOT NULL,
    unit_price   DECIMAL(10,2) NOT NULL,
    is_active    BIT NOT NULL DEFAULT 1,
    created_at   DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    updated_at   DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

CREATE TABLE shop.orders (
    order_id       INT IDENTITY(1,1) PRIMARY KEY,
    customer_id    INT NOT NULL REFERENCES shop.customers(customer_id),
    order_date     DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    status         NVARCHAR(20) NOT NULL DEFAULT 'placed',
    payment_method NVARCHAR(20) NULL,
    updated_at     DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

CREATE TABLE shop.order_items (
    order_item_id INT IDENTITY(1,1) PRIMARY KEY,
    order_id      INT NOT NULL REFERENCES shop.orders(order_id),
    product_id    INT NOT NULL REFERENCES shop.products(product_id),
    quantity      INT NOT NULL,
    unit_price    DECIMAL(10,2) NOT NULL
);


