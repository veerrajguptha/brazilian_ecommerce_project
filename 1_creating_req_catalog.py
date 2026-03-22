#create a catalog of brazilian_ecommerce in Databricks
%sql
create catalog if not exists brazilian_ecommerce;

# Create schemas in brazilian_ecommerce 
%sql
create schema if not exists brazilian_ecommerce.bronze;
create schema if not exists brazilian_ecommerce.silver;
create schema if not exists brazilian_ecommerce.gold;
create schema if not exists brazilian_ecommerce.source_data;

# To Show Databases
%sql
SHOW DATABASES from brazilian_ecommerce;