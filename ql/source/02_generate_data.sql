-- Synthetic data generator for the source system (OLTP)
-- Run after 01_create_tables.sql. Creates 50 products, 200 customers,
-- 2000 orders and about 4000 order items, plus deliberate bad rows.

-- 1. Products: 50 rows, 10 per category
INSERT INTO shop.products (product_name, category, unit_price, created_at, updated_at)
SELECT CONCAT(c.category, ' product ', RIGHT(CONCAT('0', n.n), 2)),
       c.category,
       CAST(5 + ABS(CHECKSUM(NEWID())) % 300 + 0.99 AS DECIMAL(10,2)),
       DATEADD(DAY, -800, SYSUTCDATETIME()),
       DATEADD(DAY, -800, SYSUTCDATETIME())
FROM (VALUES ('Electronics'),('Home'),('Fashion'),('Sports'),('Books')) AS c(category)
CROSS JOIN (SELECT TOP 10 ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n FROM sys.all_objects) AS n;

-- 2. Customers: 200 rows, created 1-2 years ago
WITH n AS (SELECT TOP 200 ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n FROM sys.all_objects)
INSERT INTO shop.customers (first_name, last_name, email, city, created_at, updated_at)
SELECT CHOOSE(1 + n % 10, 'Emma','Daan','Sophie','Lucas','Julia','Sem','Tess','Finn','Anna','Noah'),
       CHOOSE(1 + (n / 10) % 10, 'de Jong','Jansen','de Vries','van den Berg','Bakker','Visser','Smit','Meijer','Mulder','Bos'),
       CONCAT('customer', n, '@example.com'),
       CHOOSE(1 + (n * 7) % 10, 'Amsterdam','Rotterdam','Utrecht','Den Haag','Eindhoven','Groningen','Tilburg','Almere','Breda','Nijmegen'),
       DATEADD(DAY, -(365 + n), SYSUTCDATETIME()),
       DATEADD(DAY, -(365 + n), SYSUTCDATETIME())
FROM n;

-- 3. Orders: 2000 rows over the last 12 months (random values fixed in a temp table first)
SELECT TOP 2000
       1 + ABS(CHECKSUM(NEWID())) % 200 AS customer_id,
       ABS(CHECKSUM(NEWID())) % 365     AS days_ago,
       ABS(CHECKSUM(NEWID())) % 100     AS roll
INTO #o
FROM sys.all_objects a CROSS JOIN sys.all_objects b;

INSERT INTO shop.orders (customer_id, order_date, status, payment_method, updated_at)
SELECT customer_id,
       DATEADD(MINUTE, -(days_ago * 1440 + roll * 7), SYSUTCDATETIME()),
       CASE WHEN roll < 5 THEN 'cancelled'
            WHEN days_ago > 10 THEN 'delivered'
            WHEN days_ago > 3 THEN 'shipped'
            ELSE 'placed' END,
       CHOOSE(1 + roll % 4, 'iDEAL','credit_card','paypal','klarna'),
       DATEADD(MINUTE, -(days_ago * 1440 + roll * 7) + CASE WHEN days_ago > 3 THEN 2 * 1440 ELSE 0 END, SYSUTCDATETIME())
FROM #o;

-- 4. Order items: 1-3 per order; orders older than 180 days were 10% cheaper
SELECT o.order_id,
       1 + ABS(CHECKSUM(NEWID())) % 50 AS product_id,
       1 + ABS(CHECKSUM(NEWID())) % 3  AS quantity
INTO #i
FROM shop.orders o
CROSS JOIN (VALUES (1),(2),(3)) AS k(k)
WHERE k.k <= 1 + o.order_id % 3;

INSERT INTO shop.order_items (order_id, product_id, quantity, unit_price)
SELECT i.order_id, i.product_id, i.quantity,
       CASE WHEN o.order_date < DATEADD(DAY, -180, SYSUTCDATETIME())
            THEN CAST(p.unit_price * 0.9 AS DECIMAL(10,2))
            ELSE p.unit_price END
FROM #i i
JOIN shop.orders   o ON o.order_id   = i.order_id
JOIN shop.products p ON p.product_id = i.product_id;

-- 5. Deliberate bad data for the silver layer to catch
UPDATE shop.order_items SET quantity = -1 WHERE order_item_id IN (100, 900, 1700);
UPDATE shop.customers   SET city = NULL   WHERE customer_id IN (17, 133);

DROP TABLE #o;
DROP TABLE #i;

-- 6. Check the row counts
SELECT 'customers' AS table_name, COUNT(*) AS row_count FROM shop.customers
UNION ALL SELECT 'products',    COUNT(*) FROM shop.products
UNION ALL SELECT 'orders',      COUNT(*) FROM shop.orders
UNION ALL SELECT 'order_items', COUNT(*) FROM shop.order_items;
