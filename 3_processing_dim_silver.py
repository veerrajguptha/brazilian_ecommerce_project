# import required functions
from pyspark.sql.types import StringType,DateType,IntegerType,TimestampType,FloatType
import pyspark.sql.functions as F
from pyspark.sql.functions import to_timestamp
import unicodedata

# store required catalog name

catalog_name = 'brazilian_ecommerce'

# store data from brazilian_ecommerce.bronze.category
df_bronze = spark.table(f"{catalog_name}.bronze.category")

display(df_bronze.limit(5))

# store required catalog schema

df_silver = df_bronze.withColumn("product_category_name_english",F.trim(F.col("product_category_name_english")))

display(df_silver.limit(5))

# save the table into delta format into brazilian_ecommerce.silver.category

df_silver.write.format("delta").mode("overwrite").option("mergeSchema",True).saveAsTable(f"{catalog_name}.silver.category")


# store data from brazilian_ecommerce.bronze.customers
df_bronze = spark.table(f"{catalog_name}.bronze.customers")
display(df_bronze.limit(5))

# Data Cleaning
df_silver = df_bronze.dropDuplicates(["customer_id"])

df_silver = df_silver.withColumn("customer_city",F.trim(F.upper(F.col("customer_city"))))\
                      .withColumn("customer_zip_code_prefix", F.lpad(F.col("customer_zip_code_prefix"),5,"0"))

display(df_silver.limit(5))

# save the table into delta format into brazilian_ecommerce.silver.customers

df_silver.write.format("delta").mode("overwrite").option("mergeSchema",True).saveAsTable(f"{catalog_name}.silver.customers")


# store data from brazilian_ecommerce.bronze.geolocation

df_bronze = spark.table(f"{catalog_name}.bronze.geolocation")
display(df_bronze.limit(5))

# Data Cleaning

df_silver = df_bronze.withColumn("geolocation_city",F.trim(F.upper(F.col("geolocation_city"))))

df_silver = df_silver.withColumn(
    "geolocation_city",
    F.translate(
        F.col("geolocation_city"),
        "áàãâäéèêëíìîïóòõôöúùûüçÁÀÃÂÄÉÈÊËÍÌÎÏÓÒÕÔÖÚÙÛÜÇ",
        "aaaaaeeeeiiiiooooouuuucAAAAAEEEEIIIIOOOOOUUUUC"
    )
)

display(df_silver.limit(5))

# save the table into delta format into brazilian_ecommerce.silver.geolocation

df_silver.write.format("delta").mode("overwrite").option("mergeSchema",True).saveAsTable(f"{catalog_name}.silver.geolocation")



# store data from brazilian_ecommerce.bronze.products

df_bronze = spark.table(f"{catalog_name}.bronze.products")
display(df_bronze.limit(5))

# Data Cleaning

df_silver = df_bronze.withColumnRenamed("product_description_lenght","product_description_length")

df_silver = df_silver.withColumnRenamed("product_name_lenght","product_name_length")

display(df_silver.limit(5))

# save the table into delta format into brazilian_ecommerce.silver.products

df_silver.write.format("delta").mode("overwrite").option("mergeSchema",True).saveAsTable(f"{catalog_name}.silver.products")


# store data from brazilian_ecommerce.bronze.reviews

df_bronze = spark.table(f"{catalog_name}.bronze.reviews")
display(df_bronze.limit(5))

# Data Cleaning

df_silver = df_bronze.dropDuplicates(["review_id"])\
              .fillna({"review_comment_title":"No Title",
                              "review_comment_message":"No Comments"
                              })

display(df_silver)


# save the table into delta format into brazilian_ecommerce.silver.reviews

df_silver.write.format("delta").mode("overwrite").option("mergeSchema",True).saveAsTable(f"{catalog_name}.silver.reviews")


# store data from brazilian_ecommerce.bronze.sellers

df_bronze = spark.table(f"{catalog_name}.bronze.sellers")
display(df_bronze.limit(5))


# Data Cleaning

df_silver = df_bronze.dropDuplicates(["seller_id"])\
                     .withColumn("seller_city",F.lower(F.trim(F.col("seller_city")))
)
display(df_silver)

# write the table into delta format of brazilian_ecommerce.silver.sellers

df_silver.write.format("delta").mode("overwrite").option("mergeSchema",True).saveAsTable(f"{catalog_name}.silver.sellers")