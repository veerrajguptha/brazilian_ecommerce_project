# import required functions
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType, TimestampType, FloatType, DoubleType
import pyspark.sql.functions as F

# store required catalog name

catalog_name = 'brazilian_ecommerce'

# store required catalog schema

category_schema = StructType([
    StructField("product_category_name",StringType(),True),
    StructField("product_category_name_english",StringType(),True)

                        ])

# copy the category.csv path from source table and store data in the dataframe

path="/Volumes/brazilian_ecommerce/source_data/raw_data/category.csv"
df=spark.read.option("header",True).option("delimiter",",").schema(category_schema).csv(path)

df=df.withColumn("_source_file",F.col("_metadata.file_path")).withColumn("ingested_at",F.current_timestamp())

display(df.limit(5))

# write and save the table into delta format into brazilian_ecommerce.bronze.category

df.write.format("delta").mode("overwrite").option("mergeSchema","true").saveAsTable(f"{catalog_name}.bronze.category")


# store required catalog schema

customers_schema = StructType([
    StructField("customer_id",StringType(),True),
    StructField("customer_unique_id",StringType(),True),
    StructField("customer_zip_code_prefix",StringType(),True),
    StructField("customer_city",StringType(),True),
    StructField("customer_state",StringType(),True)
])

# copy the customers.csv path from source table and store the data in dataframe

path = "/Volumes/brazilian_ecommerce/source_data/raw_data/customers.csv"

df = spark.read.option("header",True).option("delimiter",",").schema(customers_schema).csv(path)

df = df.withColumn("source_file",F.col("_metadata.file_path")).withColumn("ingested_at",F.current_timestamp())
display(df.limit(5))


# save the table into delta format into brazilian_ecommerce.bronze.customers

df.write.format("delta").mode("overwrite").option("mergeSchema",True).saveAsTable(f"{catalog_name}.bronze.customers")


# store required catalog schema

geolocation_schema = StructType([

    StructField("geolocation_zip_code_prefix",StringType(),True),
    StructField("geolocation_lat",StringType(),True),
    StructField("geolocation_lng",StringType(),True),
    StructField("geolocation_city",StringType(),True),
    StructField("geolocation_state",StringType(),True)
])

# copy the geolocation.csv path from source table and store data in the dataframe

path = "/Volumes/brazilian_ecommerce/source_data/raw_data/geolocation.csv"

df = spark.read.option("header",True).option("delimiter",",").schema(geolocation_schema).csv(path)

# write table into delta format of brazilian_ecommerce.bronze.customers

df.write.format("delta").mode("overwrite").option("mergeSchema",True).saveAsTable(f"{catalog_name}.bronze.geolocation")


# store required products schema

products_schema = StructType([
    StructField("product_id",StringType(),True),
    StructField("product_category_name",StringType(),True),
    StructField("product_name_lenght",StringType(),True),
    StructField("product_description_lenght",StringType(),True),
    StructField("product_photos_qty",StringType(),True,),
    StructField("product_length_cm",StringType(),True,),
    StructField("product_height_cm",StringType(),True,),
    StructField("product_width_cm",StringType(),True,)

])

# copy the products.csv path from source table and store data in the dataframe

path = "/Volumes/brazilian_ecommerce/source_data/raw_data/products.csv"

df = spark.read.option("header",True).option("delimiter",",").schema(products_schema).csv(path)

df = df.withColumn("source_file",F.col("_metadata.file_path")).withColumn("ingested_at",F.current_timestamp())

# save the table into delta format into brazilian_ecommerce.bronze.products

df.write.format("delta").mode("overwrite").option("mergeSchema",True).saveAsTable(f"{catalog_name}.bronze.products")


# store required reviews schema

reviews_schema = StructType([
    StructField("review_id",StringType(),True),
    StructField("order_id",StringType(),True),
    StructField("review_score",StringType(),True),
    StructField("review_comment_title",StringType(),True),
    StructField("review_comment_message",StringType(),True),
    StructField("review_creation_date",StringType(), True),
    StructField("review_answer_timestamp",StringType(), True)
])

# copy the reviews.csv path from source table and store data in the dataframe

path = "/Volumes/brazilian_ecommerce/source_data/raw_data/reviews.csv"

df = spark.read.option("header",True).option("delimiter",",").schema(reviews_schema).csv(path)

df = df.withColumn("source_file",F.col("_metadata.file_path")).withColumn("ingested_at",F.current_timestamp())

# write and savesave the table into delta format of brazilian_ecommerce.bronze.products

df.write.format("delta").mode("overwrite").option("mergeSchema",True).saveAsTable(f"{catalog_name}.bronze.reviews")


# store required sellers schema

sellers_schema = StructType([
    StructField("seller_id",StringType(),True),
    StructField("seller_zip_code_prefix",StringType(),True),
    StructField("seller_city",StringType(),True),
    StructField("seller_state",StringType(),True)
])

# copy the reviews.csv path from source table and store data in the dataframe

path = "/Volumes/brazilian_ecommerce/source_data/raw_data/sellers.csv"

df = spark.read.option("header",True).option("delimiter",",").schema(sellers_schema).csv(path)

df = df.withColumn("source_file",F.col("_metadata.file_path")).withColumn("ingested_at",F.current_timestamp())

# write and save the table into delta format into brazilian_ecommerce.bronze.products

df.write.format("delta").mode("overwrite").option("mergeSchema",True).saveAsTable(f"{catalog_name}.bronze.sellers")