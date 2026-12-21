CREATE OR REFRESH STREAMING TABLE sdp_pipelines.`_bronze`.orders_bronze 
AS SELECT
    *,
    _metadata.file_name as source_file,
    current_timestamp() as ingestion_time
FROM STREAM READ_FILES(
    "/Volumes/sdp_pipelines/_bronze/data_source/orders/",
    format => "csv",
    header => true
);

CREATE OR REFRESH STREAMING TABLE sdp_pipelines.`_silver`.orders_silver
(
    CONSTRAINT valid_order EXPECT (order_id IS NOT NULL) ON VIOLATION FAIL UPDATE,
    CONSTRAINT valid_customer EXPECT (customer_id IS NOT NULL) ON VIOLATION FAIL UPDATE,
    CONSTRAINT positive_quantity EXPECT (quantity > 0) ON VIOLATION DROP ROW,
    CONSTRAINT order_from_dec_5 EXPECT (date(order_date)>= '2026-12-05') -- WARN (default)
)
AS SELECT
    order_id,
    customer_id,
    quantity,
    unit_price,
    order_ts as order_date,
    quantity * unit_price as total_amount
FROM STREAM sdp_pipelines.`_bronze`.orders_bronze;


CREATE OR REFRESH MATERIALIZED VIEW sdp_pipelines.`_gold`.orders_aggregated_by_date
AS SELECT
    date(order_date) as order_date,
    sum(total_amount) as total_order_amount
FROM sdp_pipelines.`_silver`.orders_silver
GROUP BY 1


