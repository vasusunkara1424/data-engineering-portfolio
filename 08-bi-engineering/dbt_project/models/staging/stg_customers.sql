-- Staging: customers
-- Light cleaning only — no business logic here
{{ config(materialized='view') }}

SELECT
    customer_id::VARCHAR                AS customer_id,
    TRIM(LOWER(email))                  AS email,
    INITCAP(TRIM(first_name))           AS first_name,
    INITCAP(TRIM(last_name))            AS last_name,
    INITCAP(TRIM(first_name)) || ' ' ||
    INITCAP(TRIM(last_name))            AS full_name,
    NULLIF(TRIM(phone), '')             AS phone,
    created_at::TIMESTAMP               AS created_at,
    updated_at::TIMESTAMP               AS updated_at,
    CURRENT_TIMESTAMP                   AS _dbt_loaded_at
FROM {{ source('oltp', 'customers') }}
WHERE customer_id IS NOT NULL
  AND email IS NOT NULL
