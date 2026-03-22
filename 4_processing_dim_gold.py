# import required functions
from pyspark.sql.types import StringType,DateType,IntegerType,TimestampType,FloatType
import pyspark.sql.functions as F
from pyspark.sql.functions import to_timestamp


# store required catalog name
catalog_name = 'brazilian_ecommerce'

#Check current schema
current_schema();

#check count of products
%sql
select count(*) from brazilian_ecommerce.silver.products;


#best_selling_category
%sql
create or replace table brazilian_ecommerce.gold.best_selling_category as
SELECT p.product_category_name,
       SUM(oi.price) AS revenue,
       COUNT(oi.order_id) AS total_orders
FROM brazilian_ecommerce.silver.products p
JOIN brazilian_ecommerce.silver.order_items oi
ON p.product_id = oi.product_id
GROUP BY p.product_category_name;
select * from brazilian_ecommerce.silver.order_items
limit 10;


# products_with_highest_reviews
%sql
create or replace table brazilian_ecommerce.gold.products_with_highest_reviews as
SELECT *
FROM (
SELECT
    product_category_name,
    order_item_id,
    seller_id,
    AVG(r.review_score) AS avg_review
FROM brazilian_ecommerce.silver.products p
JOIN brazilian_ecommerce.silver.order_items oi
    ON p.product_id = oi.product_id
LEFT JOIN brazilian_ecommerce.silver.reviews r
    ON oi.order_id = r.order_id
GROUP BY
    p.product_category_name,
    oi.order_item_id,
    oi.seller_id
) t
ORDER BY avg_review DESC;
select * from brazilian_ecommerce.gold.products_with_highest_reviews
LIMIT 10;

#customer_geographic_distribution
%sql
CREATE OR REPLACE TABLE brazilian_ecommerce.gold.customer_geographic_distribution AS
WITH geo_dedup AS (
    SELECT 
        geolocation_zip_code_prefix,
        FIRST(geolocation_state) AS geolocation_state
    FROM brazilian_ecommerce.gold.geolocation
    GROUP BY geolocation_zip_code_prefix
)
SELECT
    c.customer_city,
    g.geolocation_state,
    COUNT(DISTINCT c.customer_id) AS total_customers
FROM brazilian_ecommerce.silver.customers c
JOIN geo_dedup g
ON c.customer_zip_code_prefix = g.geolocation_zip_code_prefix
GROUP BY
    c.customer_city,
    g.geolocation_state;
select * from brazilian_ecommerce.gold.customer_geographic_distribution;