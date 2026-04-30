from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, from_unixtime
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType

#  AWS S3 Config 
S3_BUCKET = "s3a://kafka-crypto-stream/crypto-prices/"
AWS_ACCESS_KEY = "your-key"
AWS_SECRET_KEY = "your-key"

#  Spark Session 
spark = SparkSession.builder \
    .appName("KafkaCryptoStream") \
    .master("spark://spark-master:7077") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
            "org.apache.hadoop:hadoop-aws:3.3.4,"
            "com.amazonaws:aws-java-sdk-bundle:1.12.262") \
    .config("spark.hadoop.fs.s3a.access.key", AWS_ACCESS_KEY) \
    .config("spark.hadoop.fs.s3a.secret.key", AWS_SECRET_KEY) \
    .config("spark.hadoop.fs.s3a.endpoint", "s3.us-east-2.amazonaws.com") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

#  Schema (matches producer.py message) 
schema = StructType([
    StructField("timestamp", LongType()),
    StructField("prices", StructType([
        StructField("bitcoin", StructType([
            StructField("usd", DoubleType())
        ])),
        StructField("ethereum", StructType([
            StructField("usd", DoubleType())
        ]))
    ]))
])

#  Read from Kafka 
df_raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "api-stock") \
    .option("startingOffsets", "latest") \
    .load()

#  Parse JSON messages 
df_parsed = df_raw.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select(
    from_unixtime(col("data.timestamp")).alias("event_time"),
    col("data.prices.bitcoin.usd").alias("bitcoin_usd"),
    col("data.prices.ethereum.usd").alias("ethereum_usd")
)

#  Write to AWS S3 as Parquet 
query = df_parsed.writeStream \
    .format("parquet") \
    .option("path", S3_BUCKET) \
    .option("checkpointLocation", "/tmp/checkpoint/crypto") \
    .outputMode("append") \
    .trigger(processingTime="30 seconds") \
    .start()

print("Spark consumer started. Reading from Kafka → Writing to S3...")
query.awaitTermination()