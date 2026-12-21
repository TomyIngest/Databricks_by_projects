from pyspark import pipelines as dp
from pyspark.sql import functions as sf

@dp.table(
    name="cdf_example.`01_bronze`.cdf_customers_read",
    table_properties={"pipelines.reset.allowed": "false"}
    )
def reading_cdf():
    return (spark.readStream.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", 0)
        .table("cdf_example.`01_bronze`.cdf_customers")
            )

@dp.temporary_view(name="CDC_customers")
def reading_cdf_into_cdc():
    return (spark.readStream
                 .table("cdf_example.`01_bronze`.cdf_customers_read")
                 .where(sf.col('_change_type') != 'update_preimage')
    )

dp.create_streaming_table(name="cdf_example.`01_bronze`.SCD2_customers")

dp.create_auto_cdc_flow(
    target="cdf_example.`01_bronze`.SCD2_customers",
    source="CDC_customers",
    keys=["customer_id"],
    sequence_by=sf.col("_commit_timestamp"),
    apply_as_deletes=sf.col("_change_type") == 'delete',
    except_column_list=["_commit_version", "_commit_timestamp","_change_type"],
    stored_as_scd_type=2,
)