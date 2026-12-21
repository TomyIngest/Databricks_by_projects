from pyspark import pipelines as sdp
from pyspark.sql import functions as sf

# Create streaming table for SCD type 1 
sdp.create_streaming_table("sdp_pipelines._silver.customers_silver_SCD_1")

# Create AUTO CDC Flow into SCD type 1 table
sdp.create_auto_cdc_flow(
    target="sdp_pipelines._silver.customers_silver_SCD_1",
    source="sdp_pipelines._silver.customers_silver",       # číta sa ako stream
    keys=["customer_id"],
    sequence_by=sf.col("updated_at"),
    apply_as_deletes=sf.col("operation")=="DELETE",
    except_column_list=["operation", "_rescued_data"],     # tieto stĺpce sa do silver nedostanú
    stored_as_scd_type=1,
)
