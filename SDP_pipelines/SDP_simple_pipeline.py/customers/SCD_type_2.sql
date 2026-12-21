CREATE OR REFRESH STREAMING TABLE sdp_pipelines._silver.customers_silver_scd_2;

CREATE FLOW scd_type_2_customers
AS 
AUTO CDC INTO sdp_pipelines._silver.customers_silver_scd_2
FROM STREAM sdp_pipelines._silver.customers_silver
KEYS (customer_id)
APPLY AS DELETE WHEN operation = 'DELETE'
SEQUENCE BY updated_at
COLUMNS * EXCEPT (_rescued_data,operation)
STORED AS SCD TYPE 2