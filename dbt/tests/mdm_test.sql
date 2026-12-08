{{ config(store_failures=true) }}

{% set month = var('month', none) %}
{% set year = var('year', none) %}
{% set retailer = var('retailer', none) %}
{% set period_label = month ~ '-' ~ (year | string)[-2:] if month and year else none %}

WITH silver_base AS (
    SELECT
        s.Retailer,
        s.Month,
        UPPER(TRIM(s."Key")) AS join_key,
        TRY_CAST(s."Sales Amount" AS DOUBLE) AS sales_amount,
        TRY_CAST(s."Sales Quantity" AS DOUBLE) AS sales_quantity,
        TRY_CAST(s."Store Num" AS INTEGER) AS store_num,
        s."Store Name" AS source_store_name,
        REGEXP_REPLACE(
            UPPER(TRIM(s."Store Name")), '[^A-Z0-9]', '', 'g'
        ) AS normalized_store_name
    FROM {{ source('silver', 'silver_unified') }} AS s
    WHERE s."Key" IS NOT NULL
    {% if period_label %}
      AND s.Month = '{{ period_label }}'
    {% endif %}
    {% if retailer %}
      AND s.Retailer = '{{ retailer }}'
    {% endif %}
),

sku_mapping_counts AS (
    SELECT
        UPPER(TRIM("Key")) AS join_key,
        COUNT(*) AS mapping_rows
    FROM {{ ref('master_sku_mapping') }}
    WHERE "Key" IS NOT NULL
    GROUP BY UPPER(TRIM("Key"))
),

-- Filter inactive SKUs without joining mapping rows into the Silver totals.
eligible_silver AS (
    SELECT s.*
    FROM silver_base AS s
    WHERE NOT EXISTS (
        SELECT 1
        FROM {{ ref('master_sku_mapping') }} AS sku
        WHERE UPPER(TRIM(sku."Key")) = s.join_key
          AND TRY_CAST(
                NULLIF(TRIM(sku."Active/Inactive"), '') AS INTEGER
              ) = 1
    )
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
),

source_store_totals AS (
    SELECT
        Retailer,
        Month,
        store_num,
        SUM(sales_amount) AS source_amount,
        SUM(sales_quantity) AS source_quantity
    FROM eligible_silver
    WHERE Retailer = 'Panda'
      AND store_num IS NOT NULL
    GROUP BY Retailer, Month, store_num
),

mdm_store_totals AS (
    SELECT
        Retailer,
        Month,
        TRY_CAST("Store Num" AS INTEGER) AS store_num,
        SUM(TRY_CAST("Sales Amount" AS DOUBLE)) AS mdm_amount,
        SUM(TRY_CAST("Sales Quantity" AS DOUBLE)) AS mdm_quantity
    FROM {{ ref('mdm_all') }}
    WHERE Retailer = 'Panda'
    {% if period_label %}
      AND Month = '{{ period_label }}'
    {% endif %}
    {% if retailer %}
      AND Retailer = '{{ retailer }}'
    {% endif %}
    GROUP BY Retailer, Month, TRY_CAST("Store Num" AS INTEGER)
),

store_mapping_counts AS (
    SELECT
        TRY_CAST("Src_Store Num" AS INTEGER) AS store_num,
        REGEXP_REPLACE(
            UPPER(TRIM("Src_Store Name")), '[^A-Z0-9]', '', 'g'
        ) AS normalized_store_name,
        COUNT(*) AS mapping_rows
    FROM {{ ref('master_store_mapping') }}
    WHERE "Src_Store Num" IS NOT NULL
      AND "Src_Store Name" IS NOT NULL
    GROUP BY
        TRY_CAST("Src_Store Num" AS INTEGER),
        REGEXP_REPLACE(
            UPPER(TRIM("Src_Store Name")), '[^A-Z0-9]', '', 'g'
        )
),

eligible_panda_store_pairs AS (
    SELECT
        Retailer,
        Month,
        store_num,
        source_store_name,
        normalized_store_name
    FROM eligible_silver
    WHERE Retailer = 'Panda'
      AND store_num IS NOT NULL
      AND normalized_store_name <> ''
    GROUP BY
        Retailer,
        Month,
        store_num,
        source_store_name,
        normalized_store_name
),

reconciliation_issues AS (
    SELECT
        CASE
            WHEN s.Retailer IS NULL THEN 'KEY_ONLY_IN_MDM'
            WHEN m.Retailer IS NULL THEN 'KEY_ONLY_IN_SILVER'
            ELSE 'SALES_RECONCILIATION_MISMATCH'
        END AS issue_type,
        COALESCE(s.Retailer, m.Retailer) AS Retailer,
        COALESCE(s.Month, m.Month) AS Month,
        COALESCE(s.join_key, m.join_key) AS join_key,
        NULL::INTEGER AS store_num,
        NULL::VARCHAR AS source_store_name,
        COALESCE(mc.mapping_rows, 0) AS matching_mapping_rows,
        COALESCE(s.source_amount, 0) AS source_amount,
        COALESCE(m.mdm_amount, 0) AS mdm_amount,
        COALESCE(m.mdm_amount, 0) - COALESCE(s.source_amount, 0) AS amount_delta,
        COALESCE(s.source_quantity, 0) AS source_quantity,
        COALESCE(m.mdm_quantity, 0) AS mdm_quantity,
        COALESCE(m.mdm_quantity, 0) - COALESCE(s.source_quantity, 0) AS quantity_delta
    FROM source_totals AS s
    FULL OUTER JOIN mdm_totals AS m
        ON s.Retailer IS NOT DISTINCT FROM m.Retailer
       AND s.Month IS NOT DISTINCT FROM m.Month
       AND s.join_key IS NOT DISTINCT FROM m.join_key
    LEFT JOIN sku_mapping_counts AS mc
        ON mc.join_key = COALESCE(s.join_key, m.join_key)
    WHERE s.Retailer IS NULL
       OR m.Retailer IS NULL
       OR ABS(COALESCE(m.mdm_amount, 0) - COALESCE(s.source_amount, 0)) > 0.01
       OR ABS(COALESCE(m.mdm_quantity, 0) - COALESCE(s.source_quantity, 0)) > 0.000001
),

sku_duplicate_issues AS (
    SELECT DISTINCT
        'SKU_MAPPING_DUPLICATE' AS issue_type,
        s.Retailer,
        s.Month,
        s.join_key,
        NULL::INTEGER AS store_num,
        NULL::VARCHAR AS source_store_name,
        mc.mapping_rows AS matching_mapping_rows,
        COALESCE(st.source_amount, 0) AS source_amount,
        COALESCE(mt.mdm_amount, 0) AS mdm_amount,
        COALESCE(mt.mdm_amount, 0) - COALESCE(st.source_amount, 0) AS amount_delta,
        COALESCE(st.source_quantity, 0) AS source_quantity,
        COALESCE(mt.mdm_quantity, 0) AS mdm_quantity,
        COALESCE(mt.mdm_quantity, 0) - COALESCE(st.source_quantity, 0) AS quantity_delta
    FROM silver_base AS s
    JOIN sku_mapping_counts AS mc
        ON mc.join_key = s.join_key
    LEFT JOIN source_totals AS st
        ON st.Retailer = s.Retailer
       AND st.Month = s.Month
       AND st.join_key = s.join_key
    LEFT JOIN mdm_totals AS mt
        ON mt.Retailer = s.Retailer
       AND mt.Month = s.Month
       AND mt.join_key = s.join_key
    WHERE mc.mapping_rows > 1
),

store_duplicate_issues AS (
    SELECT
        'STORE_MAPPING_DUPLICATE' AS issue_type,
        p.Retailer,
        p.Month,
        NULL::VARCHAR AS join_key,
        p.store_num,
        p.source_store_name,
        mc.mapping_rows AS matching_mapping_rows,
        COALESCE(st.source_amount, 0) AS source_amount,
        COALESCE(mt.mdm_amount, 0) AS mdm_amount,
        COALESCE(mt.mdm_amount, 0) - COALESCE(st.source_amount, 0) AS amount_delta,
        COALESCE(st.source_quantity, 0) AS source_quantity,
        COALESCE(mt.mdm_quantity, 0) AS mdm_quantity,
        COALESCE(mt.mdm_quantity, 0) - COALESCE(st.source_quantity, 0) AS quantity_delta
    FROM eligible_panda_store_pairs AS p
    JOIN store_mapping_counts AS mc
        ON mc.store_num = p.store_num
       AND mc.normalized_store_name = p.normalized_store_name
    LEFT JOIN source_store_totals AS st
        ON st.Retailer = p.Retailer
       AND st.Month = p.Month
       AND st.store_num = p.store_num
    LEFT JOIN mdm_store_totals AS mt
        ON mt.Retailer = p.Retailer
       AND mt.Month = p.Month
       AND mt.store_num = p.store_num
    WHERE mc.mapping_rows > 1
)

SELECT * FROM reconciliation_issues
UNION ALL
SELECT * FROM sku_duplicate_issues
UNION ALL
SELECT * FROM store_duplicate_issues
ORDER BY issue_type, Retailer, Month, join_key, store_num