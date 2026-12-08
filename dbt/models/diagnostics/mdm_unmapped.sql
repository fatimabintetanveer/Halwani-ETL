{{ config(materialized='table') }}

{% set month = var('month', none) %}
{% set year = var('year', none) %}
{% set retailer = var('retailer', none) %}
{% set period_label = month ~ '-' ~ (year | string)[-2:] if month and year else none %}

{% if (month and not year) or (year and not month) %}
    {{ exceptions.raise_compiler_error(
        "Pass both 'month' and 'year' to scope the unmapped SKU report, or omit both for all months."
    ) }}
{% endif %}

SELECT
    s.Key,
    s.SKU,
    s.Retailer,
    s.Month,
    COUNT(*) AS row_count,
    SUM(TRY_CAST(s."Sales Amount" AS DOUBLE)) AS unmapped_sales
FROM {{ source('silver', 'silver_unified') }} s
ANTI JOIN {{ ref('master_sku_mapping') }} m
    ON UPPER(TRIM(s.Key)) = UPPER(TRIM(m.Key))
WHERE TRUE
{% if retailer %}
    AND s.Retailer = '{{ retailer }}'
{% endif %}
{% if period_label %}
    AND s.Month = '{{ period_label }}'
{% endif %}
GROUP BY s.Key, s.SKU, s.Retailer, s.Month
ORDER BY s.Retailer, s.Month, unmapped_sales DESC
