SELECT
    pipeline_name,
    COUNT(*) AS total_events,

    COUNTIF(processing_status = 'SUCCESS') AS successful_events,

    COUNTIF(processing_status = 'REJECTED') AS rejected_events,

    COUNTIF(processing_status = 'FAILED') AS failed_events,

    ROUND(AVG(processing_latency_ms), 2) AS avg_latency_ms,

    MAX(processing_latency_ms) AS max_latency_ms,

    COUNTIF(
        processing_status = 'REJECTED'
        AND error_message IS NOT NULL
        AND error_message != ''
    ) AS rejected_with_error_message,

    MAX(processing_timestamp) AS last_processed_timestamp,

    TIMESTAMP_DIFF(
        CURRENT_TIMESTAMP(),
        MAX(processing_timestamp),
        MINUTE
    ) AS minutes_since_last_processing

FROM
    `gcp-project-2-511512.healthcare_audit.nrt_event_audit`

GROUP BY
    pipeline_name

ORDER BY
    pipeline_name;
