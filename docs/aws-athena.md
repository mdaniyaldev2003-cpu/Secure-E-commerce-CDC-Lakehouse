# AWS S3, Glue Data Catalog and Athena

This is an optional cloud phase. It requires a private S3 bucket, an AWS profile with permission to list/write the bucket, and Athena/Glue permissions. No access keys are stored in this repository.

## 1. Publish completed baseline Delta tables

Run local Spark first so that `storage/bronze/mysql_snapshot/` and `storage/gold/` contain completed Delta tables. Install the optional AWS SDK dependency in the local Python venv:

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements-aws.txt
```

Set `S3_BUCKET_NAME`, `AWS_REGION`, and `AWS_PROFILE` in your private `.env`, then publish only the baseline Bronze snapshot and Gold outputs:

```powershell
.\.venv\Scripts\python.exe .\src\cloud\publish_delta_to_s3.py
```

The script uploads Delta data files and `_delta_log` files. It deliberately does not upload raw CDC Bronze payloads, Silver events, or streaming checkpoints. Keep the S3 bucket private.

## 2. Register the Delta snapshot tables in Athena / Glue

Open Athena using the Engine 3 workgroup and run the following statements after replacing `YOUR_BUCKET` and `secure-ecommerce-lakehouse` with the values you use in `.env`.

```sql
CREATE DATABASE IF NOT EXISTS secure_ecommerce_raw;
CREATE DATABASE IF NOT EXISTS secure_ecommerce_analytics;

CREATE EXTERNAL TABLE IF NOT EXISTS secure_ecommerce_raw.orders
LOCATION 's3://YOUR_BUCKET/secure-ecommerce-lakehouse/bronze/mysql_snapshot/orders/'
TBLPROPERTIES ('table_type'='DELTA');

CREATE EXTERNAL TABLE IF NOT EXISTS secure_ecommerce_raw.order_items
LOCATION 's3://YOUR_BUCKET/secure-ecommerce-lakehouse/bronze/mysql_snapshot/order_items/'
TBLPROPERTIES ('table_type'='DELTA');

CREATE EXTERNAL TABLE IF NOT EXISTS secure_ecommerce_raw.payments
LOCATION 's3://YOUR_BUCKET/secure-ecommerce-lakehouse/bronze/mysql_snapshot/payments/'
TBLPROPERTIES ('table_type'='DELTA');

CREATE EXTERNAL TABLE IF NOT EXISTS secure_ecommerce_raw.products
LOCATION 's3://YOUR_BUCKET/secure-ecommerce-lakehouse/bronze/mysql_snapshot/products/'
TBLPROPERTIES ('table_type'='DELTA');

CREATE EXTERNAL TABLE IF NOT EXISTS secure_ecommerce_raw.customers
LOCATION 's3://YOUR_BUCKET/secure-ecommerce-lakehouse/bronze/mysql_snapshot/customers/'
TBLPROPERTIES ('table_type'='DELTA');

CREATE EXTERNAL TABLE IF NOT EXISTS secure_ecommerce_raw.product_category_translation
LOCATION 's3://YOUR_BUCKET/secure-ecommerce-lakehouse/bronze/mysql_snapshot/product_category_translation/'
TBLPROPERTIES ('table_type'='DELTA');
```

Athena Engine 3 can read Delta Lake tables, but Athena does not support all Delta write/maintenance operations. This project uses Spark for Delta writes and Athena for SQL querying. Confirm AWS Glue permissions and Athena engine version before running queries.

## 3. Configure dbt-athena

Create a separate dbt venv and install the adapter from `requirements-dbt.txt`. Copy `dbt/profiles.yml.example` to `~/.dbt/profiles.yml`; set the Athena S3 staging directory and AWS profile. Then run from the `dbt` folder:

```powershell
dbt debug
dbt build
```

The AWS S3 upload, Glue registration, Athena queries and dbt build are not part of the verified local milestone; mark them complete only after they run successfully in your AWS account.
