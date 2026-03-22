# import required functions
from pyspark.sql.types import StringType,DateType,IntegerType,TimestampType,FloatType
import pyspark.sql.functions as F
from pyspark.sql.functions import to_timestamp

from pyspark.sql import functions as F
import unicodedata

# Late Delivery percentage
%sql
SELECT 
    COUNT(*) AS total_orders,

    COALESCE(SUM(
        CASE 
            WHEN order_delivered_customer_date > order_estimated_delivery_date 
            THEN 1 ELSE 0 
        END
    ), 0) AS late_orders,

    ROUND(
        COALESCE(SUM(
            CASE 
                WHEN order_delivered_customer_date > order_estimated_delivery_date 
                THEN 1 ELSE 0 
            END
        ), 0) * 100.0 / NULLIF(COUNT(*), 0),
    2) AS late_delivery_percentage
FROM brazilian_ecommerce.silver.order_items
WHERE order_status = 'delivered';

select * from brazilian_ecommerce.silver.order_items


#Average Delivery Time
%sql
CREATE OR REPLACE TABLE brazilian_ecommerce.gold.avg_delivery_time AS
WITH cleaned AS (
    SELECT
        order_id,
        TRY_TO_TIMESTAMP(order_delivered_customer_date, 'yy-MM-dd HH:mm') AS customer_ts,
        TRY_TO_TIMESTAMP(order_delivered_carrier_date, 'yy-MM-dd HH:mm') AS carrier_ts
    FROM brazilian_ecommerce.silver.order_items
)
SELECT 
    order_id,
    AVG(DATEDIFF(TO_DATE(customer_ts), TO_DATE(carrier_ts))) AS avg_delivery_time
FROM cleaned
WHERE customer_ts IS NOT NULL
  AND carrier_ts IS NOT NULL
GROUP BY order_id
ORDER BY avg_delivery_time DESC;
select * from brazilian_ecommerce.silver.order_items
limit 10;


# most valuable customers
%sql
%sql
CREATE OR REPLACE TABLE brazilian_ecommerce.gold.most_valuable_customers AS
SELECT
    customer_id,
    COUNT(DISTINCT order_id) AS total_orders,
    SUM(price) AS total_spent
FROM brazilian_ecommerce.silver.order_items
WHERE order_status = 'delivered'
GROUP BY customer_id,order_id;
select * from brazilian_ecommerce.gold.most_valuable_customers
ORDER BY total_spent DESC
LIMIT 10;


#customer purchase frequency
%sql
create or replace table brazilian_ecommerce.gold.Customer_purchase_frequency
select c.customer_id,
       c.customer_city,
       oi.order_status,
       count(distinct oi.order_id) as purchase_frequency 
from  brazilian_ecommerce.silver.customers c join brazilian_ecommerce.silver.order_items oi on c.customer_id = oi.customer_id
group by c.customer_id, c.customer_city, oi.order_status;
select * from brazilian_ecommerce.gold.Customer_purchase_frequency
LIMIT 10;

# top selling products
%sql
create or replace table brazilian_ecommerce.gold.top_selling_products as
select p.product_id,
       c.product_category_name_english,
       sum(oi.price) As total_sales
from brazilian_ecommerce.silver.products p
join brazilian_ecommerce.silver.order_items oi
on p.product_id = oi.product_id
left join brazilian_ecommerce.silver.category c 
on p.product_category_name = c.product_category_name
group by p.product_id,c.product_category_name_english
order by total_sales desc;
select * from brazilian_ecommerce.gold.Top_selling_products
limit 10;

# top performing sellers
%sql
create or replace table top_performing_sellers as
select s.seller_id,
       s.seller_city,
       COUNT(DISTINCT oi.order_id) AS total_orders,
       sum(oi.price) as total_sales
from brazilian_ecommerce.silver.sellers s
join brazilian_ecommerce.silver.order_items oi
on s.seller_id = oi.seller_id
group by s.seller_id,s.seller_city,oi.order_id
order by total_sales desc;
select * from top_performing_sellers

#top revenue per month
%sql
create or replace table top_revenue_per_month as
select date_format(to_date(shipping_limit_date,'dd-MM-yy H:mm'),"MM-yyyy")as year_month,
       sum(price) as total_sales
from brazilian_ecommerce.silver.order_items
group by year_month
order by total_sales desc;
select * from top_revenue_per_month
limit 10;