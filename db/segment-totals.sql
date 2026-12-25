-- The totals as the source sees them. The published totals must equal this result.
SELECT c.segment,
       date_bin('5 minutes', o.paid_at, 'epoch') AS window_start,
       count(*)                                  AS order_count,
       sum(o.amount)                             AS total_amount
FROM shop.orders o
JOIN shop.customers c ON c.id = o.customer_id
WHERE o.status IN ('PAID', 'SHIPPED', 'DELIVERED')
GROUP BY c.segment, window_start
ORDER BY window_start, c.segment;
