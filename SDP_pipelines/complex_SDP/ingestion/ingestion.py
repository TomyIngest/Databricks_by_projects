from pyspark import pipelines as dp
import pyspark.sql.functions as sf


@dp.table(name= 'sdp_pipelines._bronze.customers_complex_bronze')
def customers_ingestion():
    return (spark.readStream
                .format("cloudFiles")
                .option("cloudFiles.format","csv")
                # Explicit Schema will turn off schema Evolution, that is why I use schemahints
                .option("cloudFiles.schemaHints", "number_of_kids INT, updated_at TIMESTAMP")
                .load("/Volumes/sdp_pipelines/_bronze/data_source/customers_complex/")
                # Addition of metadata_columns
                .withColumn("ingested_at", sf.current_timestamp())
                .withColumn("source_file", sf.col("_metadata.file_name"))
            )
    
warn_rules = {
    "valid_city":  "city IS NOT NULL",
    "valid_state": "state IS NOT NULL",
    }

drop_rules = {
    "valid_id":      "customer_id IS NOT NULL",
    "valid_name":    "name IS NOT NULL",
    "valid_surname": "surname IS NOT NULL",
    "valid_email":   "email IS NOT NULL",
    }   
    
@dp.table(name= 'sdp_pipelines._silver.customers_complex_silver_clean')
@dp.expect_all(warn_rules)
@dp.expect_all_or_drop(drop_rules)
def customers_silver():
    return (spark.readStream
                 .table("sdp_pipelines._bronze.customers_complex_bronze")
                 .where("_rescued_data IS NULL")
                 .selectExpr("* EXCEPT (_rescued_data)")
            )

                
                 

@dp.table(name= 'sdp_pipelines._silver.customers_complex_silver_quarantine')
def customers_silver_quarantine():
    return (spark.readStream
                .table("sdp_pipelines._bronze.customers_complex_bronze")
                .withColumn(
                    "failed_rules", 
                    sf.array_compact(
                        sf.array(
                            *[sf.when(~sf.expr(rule), sf.lit(condition_name)) 
                             for condition_name,rule in drop_rules.items()],
                            sf.when(~sf.col("_rescued_data").isNull(), sf.lit('rescued_not_empty'))
                                )
                                    )
                            )
                .where(sf.size("failed_rules")>0)
                #  .where(f"NOT({' AND '.join(['_rescued_data IS NULL',*drop_rules.values()])})")
            )




















