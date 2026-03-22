# import required functions
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType,TimestampType,BooleanType,FloatType,DoubleType
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, DateType

# store required catalog name

catalog_name = 'brazilian_ecommerce'

# store required catalog schema

order_items_schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("order_item_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("seller_id", StringType(), True),
    StructField("shipping_limit_date", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("freight_value", DoubleType(), True)
])

# copy the order_items.csv path from source table and store data in the dataframe

path = "/Volumes/brazilian_ecommerce/source_data/raw_data/order_items.csv"

df = spark.read.option("header",True).schema(order_items_schema).option("delimiter",",").csv(path)

df = df.withColumn("source_file",F.col("_metadata.file_path")).withColumn("ingested_at",F.current_timestamp())

# Data Cleaning and Write DataFrame to Delta bronze.order_items
df.withColumn("shipping_limit_date", F.col("shipping_limit_date").cast("string")) \
  .withColumn("price", F.col("price").cast("string")) \
  .withColumn("freight_value", F.col("freight_value").cast("string")) \
  .write.format("delta").mode("overwrite").option("mergeSchema",True).saveAsTable(f"{catalog_name}.bronze.order_items")

# select brazilian_ecommerce.bronze.order_items
%sql
select * from brazilian_ecommerce.bronze.order_items
