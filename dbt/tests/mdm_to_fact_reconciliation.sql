{{ config(store_failures=true) }}

{% set month = var('month', none) %}
{% set year = var('year', none) %}
{% set period_label = month ~ '-' ~ (year | string)[-2:] if month and year else none %}

WITH mdm_totals AS (
    SELECT
        Month,
        SUM(TRY_CAST("Sales Amount" AS DOUBLE)) AS mdm_sales_amount,
        SUM(TRY_CAST("Sales Quantity" AS DOUBLE)) AS mdm_sales_quantity
    FROM {{ ref('mdm_all') }}
    WHERE TRUE
    {% if period_label %}
      AND Month = '{{ period_label }}'
    {% endif %}
    GROUP BY Month
),
fact_totals AS (
    SELECT
        Month,
        SUM(TRY_CAST("Sales Amount" AS DOUBLE)) AS fact_sales_amount,
        SUM(TRY_CAST("Sales Quantity" AS DOUBLE)) AS fact_sales_quantity
    FROM {{ ref('fct_sales') }}
    WHERE TRUE
    {% if period_label %}
      AND Month = '{{ period_label }}'
    {% endif %}
    GROUP BY Month
)
SELECT
    COALESCE(m.Month, f.Month) AS Month,
    m.mdm_sales_amount,
    f.fact_sales_amount,
    COALESCE(f.fact_sales_amount, 0) - COALESCE(m.mdm_sales_amount, 0)
        AS sales_amount_difference,
    m.mdm_sales_quantity,
    f.fact_sales_quantity,
    COALESCE(f.fact_sales_quantity, 0) - COALESCE(m.mdm_sales_quantity, 0)
        AS sales_quantity_difference
FROM mdm_totals AS m
FULL OUTER JOIN fact_totals AS f
    ON m.Month IS NOT DISTINCT FROM f.Month
WHERE ABS(COALESCE(m.mdm_sales_amount, 0) - COALESCE(f.fact_sales_amount, 0)) > 0.01
   OR ABS(COALESCE(m.mdm_sales_quantity, 0) - COALESCE(f.fact_sales_quantity, 0)) > 0.000001
