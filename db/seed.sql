-- 1,000 customers: 70% retail, 20% premium, 10% business.
INSERT INTO shop.customers (full_name, email, segment, country)
SELECT 'Customer ' || n,
       'customer' || n || '@example.com',
       CASE WHEN n % 10 < 7 THEN 'RETAIL' WHEN n % 10 < 9 THEN 'PREMIUM' ELSE 'BUSINESS' END,
       (ARRAY ['IN', 'SG', 'GB', 'US'])[1 + n % 4]
FROM generate_series(1, 1000) AS n;
