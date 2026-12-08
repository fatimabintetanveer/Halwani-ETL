{{ config(store_failures=true) }}
WITH eligible_silver AS (
    SELECT
        s.Retailer,
        s.Month,
        UPPER(TRIM(s."Key")) AS join_key,
        TRY_CAST(s."Sales Amount" AS DOUBLE) AS sales_amount,
        TRY_CAST(s."Sales Quantity" AS DOUBLE) AS sales_quantity
    FROM {{ source('silver', 'silver_unified') }} AS s
    LEFT JOIN (
        SELECT
            UPPER(TRIM("Key")) AS join_key,
            TRY_CAST(NULLIF(TRIM("Active/Inactive"), '') AS INTEGER) AS active_inactive
        FROM {{ ref('master_sku_mapping') }}
    ) AS sku
        ON UPPER(TRIM(s."Key")) = sku.join_key
    WHERE (
        sku.active_inactive != 1
        OR sku.active_inactive IS NULL
    )
    {% if period_label %}
      AND s.Month = '{{ period_label }}'
    {% endif %}
    {% if retailer %}
      AND s.Retailer = '{{ retailer }}'
    {% endif %}
),
source_totals AS (
    SELECT
        Retailer,
        Month,
        join_key,
        SUM(sales_amount) AS source_amount,
        SUM(sales_quantity) AS source_quantity
    FROM eligible_silver
    GROUP BY Retailer, Month, join_key
),
mdm_totals AS (
    SELECT
        Retailer,
        Month,
        UPPER(TRIM("Key")) AS join_key,
        SUM(TRY_CAST("Sales Amount" AS DOUBLE)) AS mdm_amount,
        SUM(TRY_CAST("Sales Quantity" AS DOUBLE)) AS mdm_quantity
    FROM {{ ref('mdm_all') }}
    WHERE TRUE
    {% if period_label %}
      AND Month = '{{ period_label }}'
    {% endif %}
    {% if retailer %}
      AND Retailer = '{{ retailer }}'
    {% endif %}
    GROUP BY Retailer, Month, UPPER(TRIM("Key"))
)
SELECT
    COALESCE(s.Retailer, m.Retailer) AS Retailer,
    COALESCE(s.Month, m.Month) AS Month,
    COALESCE(s.join_key, m.join_key) AS join_key,
    s.source_amount,
    m.mdm_amount,
    s.source_quantity,
    m.mdm_quantity
FROM source_totals AS s
INNER JOIN mdm_totals AS m
    ON s.Retailer IS NOT DISTINCT FROM m.Retailer
    AND s.Month IS NOT DISTINCT FROM m.Month
    AND s.join_key IS NOT DISTINCT FROM m.join_key
WHERE ABS(COALESCE(s.source_amount, 0) - COALESCE(m.mdm_amount, 0)) > 0.01
   OR ABS(COALESCE(s.source_quantity, 0) - COALESCE(m.mdm_quantity, 0)) > 0.000001
