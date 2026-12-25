-- One order's life for pgbench: exactly three committed changes per script run.
-- :backdate shifts payment times into the past by 10 to that many minutes, so that they fall into
-- windows that are already over. Pass -D backdate=0 for realistic times.
\set customer random(1, 1000)
\set amount random(100, 500000)
\set minutes_ago random(least(10, :backdate), :backdate)
\set dice random(1, 100)

INSERT INTO shop.orders (customer_id, amount) VALUES (:customer, :amount / 100.0) RETURNING id AS order_id \gset

UPDATE shop.orders SET status = 'PAID', paid_at = now() - :minutes_ago * interval '1 minute' WHERE id = :order_id;

\if :dice <= 5
DELETE FROM shop.orders WHERE id = :order_id;
\elif :dice <= 10
UPDATE shop.orders SET status = 'CANCELLED' WHERE id = :order_id;
\elif :dice <= 12
UPDATE shop.customers SET email = 'changed' || :order_id || '@example.com' WHERE id = :customer;
\else
UPDATE shop.orders SET status = 'SHIPPED' WHERE id = :order_id;
\endif
