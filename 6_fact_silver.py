# import required functions
from pyspark.sql.types import StringType,DateType,IntegerType,TimestampType,FloatType
import pyspark.sql.functions as F
from pyspark.sql.functions import to_timestamp

# store required catalog name
catalog_name = 'brazilian_ecommerce'


# store data from brazilian_ecommerce.bronze.category
df_bronze = spark.table(f"{catalog_name}.bronze.order_items")

# store required catalog schema

df_silver = df_bronze \
            .dropDuplicates(["order_id", "order_item_id"]) \
            .filter(F.col("order_id").isNotNull()) \
            .fillna({"order_status": "unknown"})

df_silver = df_silver.withColumn(
    "payment_sequential",
    F.col("payment_sequential").cast("int")
)

df_silver = df_silver.withColumn(
    "payment_installments",
    F.col("payment_installments").cast("int")
)

df_silver = df_silver.withColumn(
    "payment_value",
    F.col("payment_value").cast("double")
)

df_silver = df_silver.withColumn(
    "payment_sequential",
    F.when(
        F.col("order_id") == "00010242fe8c5a6d1ba2dd792cb16214",
        1
    ).otherwise(F.col("payment_sequential"))
)

# write and save the table into delta format into brazilian_ecommerce.silver.category

df_silver.write.format("delta").mode("overwrite").option("mergeSchema",True).saveAsTable(f"{catalog_name}.silver.order_items")


# read brazilian_ecommerce.silver.order_items
%sql
select * from brazilian_ecommerce.silver.order_items