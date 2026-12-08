{{ config(store_failures=true) }}

SELECT
    "Src_Store Num",
    "Src_Store Name",
    COUNT(*) AS mapping_rows
FROM {{ ref('master_store_mapping') }}
GROUP BY "Src_Store Num", "Src_Store Name"
HAVING COUNT(*) > 1
