from pyspark import pipelines as sdp
import pyspark.sql.functions as sf

# connection to Kafka clsuter
api_key    = dbutils.secrets.get("confluent", "api_key")
api_secret = dbutils.secrets.get("confluent", "api_secret")
jaas = (f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
        f'username="{api_key}" password="{api_secret}";')

# table Creation
@sdp.table(name="sdp_pipelines._bronze.kafka_multiplex_bronze", comment="Raw Kafka messages from orders & user topics")
# ingestion
def kafka_multiplex_ingest():
     return (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "pkc-xmzwx.europe-central2.gcp.confluent.cloud:9092")
        .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "PLAIN")
        .option("kafka.sasl.jaas.config", jaas)
        .option("subscribe", "orders,users")
        .option("startingOffsets", "earliest")
        .load()
        
        .select(
            sf.parse_json(sf.col("value").cast("string")).alias("message_variant"),
            sf.col("topic"),
            "timestamp"
            ))