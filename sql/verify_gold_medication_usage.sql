SELECT
    COUNT(*) AS total_groups,

    SUM(total_orders) AS total_medication_orders,

    SUM(active_orders) AS active_orders,

    SUM(completed_orders) AS completed_orders,

    SUM(discontinued_orders) AS discontinued_orders,

    SUM(
        active_orders
        + completed_orders
        + discontinued_orders
    ) AS status_reconciliation

FROM
    `gcp-project-2-511512.gold.medication_usage_summary`;
