from pyspark import pipelines as sdp
from pyspark.sql import functions as sf

# Bronze
@sdp.table(name='sdp_pipelines._bronze.customers_bronze')
def customers_bronze():
    return (spark.readStream
                .format("cloudFiles")
                .option("cloudFiles.format","csv")
                .option("cloudFiles.inferColumnTypes", "true")
                .option("header", "true")
                .load('/Volumes/sdp_pipelines/_bronze/data_source/customers/')
                .select(
                    "*",
                    sf.col("_metadata.file_name").alias("source_file"),
                    sf.current_timestamp().alias("ingestion_time")
                        )
            )
    
# Silver
@sdp.table(name='sdp_pipelines._silver.customers_silver')
@sdp.expect_all_or_fail({"valid_id":"customer_id IS NOT NULL", "valid_name":"first_name IS NOT NULL","valid_surname":"last_name IS NOT NULL"})
@sdp.expect_or_drop("valid_email", "email LIKE '%@%' ")
@sdp.expect("valid_country", "country IS NOT NULL" )
def customers_silver():
    return (spark.readStream.table('sdp_pipelines._bronze.customers_bronze'))


# gold
@sdp.materialized_view(name='sdp_pipelines._gold.exclusive_customers_gold')
def exclusive_customers():
    df_orders = (spark.read.table('sdp_pipelines._silver.orders_silver')
                   .select('customer_id','total_amount')
                   .groupBy('customer_id')
                   .agg(sf.sum('total_amount').alias('lifetime_value'))
                   .where(sf.col('lifetime_value')>900)
            )
    df_customers = (spark.read.table('sdp_pipelines._silver.customers_silver_SCD_1'))

    return (df_customers.join(df_orders, on="customer_id", how="inner")
                        .select('customer_id',
                                'first_name',
                                'last_name',
                                'email',
                                'lifetime_value'
                                )
            )


    