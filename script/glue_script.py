import sys
from pyspark.context import SparkContext
from pyspark.sql.functions import col, to_date, current_timestamp
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions

# --------------------------------------
# Initialize Glue Context
# --------------------------------------

args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)

job.init(args['JOB_NAME'], args)

# --------------------------------------
# Input & Output Paths
# --------------------------------------

INPUT_PATH = "s3://raw-glue-23/incoming/sales.csv"
OUTPUT_PATH = "s3://curated-glue-23/sales_clean/"

# --------------------------------------
# Read CSV File
# --------------------------------------

df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(INPUT_PATH)

# --------------------------------------
# Transformations
# --------------------------------------

df_transformed = (
    df
    # Rename columns
    .withColumnRenamed("order_id", "orderId")
    .withColumnRenamed("customer_id", "customerId")
    .withColumnRenamed("product_id", "productId")
    
    # Convert date format (dd-MM-yyyy)
    .withColumn("orderDate", to_date(col("order_date"), "dd-MM-yyyy"))
    
    # Cast numeric columns
    .withColumn("quantity", col("quantity").cast("int"))
    .withColumn("price", col("price").cast("double"))
    
    # Add calculated column
    .withColumn("total_amount", col("quantity") * col("price"))
    
    # Add ingestion timestamp
    .withColumn("ingestion_time", current_timestamp())
    
    # Drop old date column
    .drop("order_date")
    
    # Remove null orders
    .filter(col("orderId").isNotNull())
)

# --------------------------------------
# Write Output as Partitioned Parquet
# --------------------------------------

df_transformed.write \
    .mode("overwrite") \
    .partitionBy("region") \
    .parquet(OUTPUT_PATH)

job.commit()
