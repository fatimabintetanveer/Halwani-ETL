{{ config(materialized='table') }}

{% set month = var('month', none) %}
{% set year = var('year', none) %}
{% set retailer = var('retailer', none) %}
{% set period_label = month ~ '-' ~ (year | string)[-2:] if month and year else none %}

{% if (month and not year) or (year and not month) %}
    {{ exceptions.raise_compiler_error(
        "Pass both 'month' and 'year' to scope the unmapped store report, or omit both for all months."
    ) }}
{% endif %}

SELECT DISTINCT
    s."Store Num" AS store_num,
    s."Store Name" AS store_name,
    s.Month,
    s.StoreType AS store_type,
    s.City AS city,
    s.Region AS region,
    COUNT(*) AS row_count
FROM {{ source('silver', 'silver_unified') }} s
ANTI JOIN {{ ref('master_store_mapping') }} sm
    ON sm."Src_Store Num" = TRY_CAST(s."Store Num" AS INTEGER)
    AND REGEXP_REPLACE(UPPER(sm."Src_Store Name"), '[^A-Z0-9]', '', 'g') = REGEXP_REPLACE(UPPER(s."Store Name"), '[^A-Z0-9]', '', 'g')
WHERE s.Retailer = 'Panda'
{% if retailer %}
    AND s.Retailer = '{{ retailer }}'
{% endif %}
{% if period_label %}
    AND s.Month = '{{ period_label }}'
{% endif %}
GROUP BY s."Store Num", s."Store Name", s.Month, s.StoreType, s.City, s.Region
ORDER BY s.Month, row_count DESC
