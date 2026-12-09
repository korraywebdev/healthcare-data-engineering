SELECT
    order_status,
    COUNT(*) AS total_orders
FROM `gcp-project-2-511512.silver.medication_orders`
GROUP BY order_status
ORDER BY total_orders DESC;