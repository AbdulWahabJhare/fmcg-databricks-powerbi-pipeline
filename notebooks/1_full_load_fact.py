# Databricks notebook source
 from pyspark.sql import functions as F
 from delta.tables import DeltaTable

# COMMAND ----------

# MAGIC %run /Users/jhareabdul@gmail.com/consolidated_pipeline/1_setup/utilities

# COMMAND ----------

print(bronze_schema, silver_schema, gold_schema)

# COMMAND ----------

dbutils.widgets.text("catalog", "fmcg", "Catalog")
dbutils.widgets.text("data_source", "orders", "Data Source")

catalog = dbutils.widgets.get("catalog")
data_source = dbutils.widgets.get("data_source")

base_path = f"s3://sportschid/{data_source}"
landing_path = f"{base_path}/landing/"
processed_path = f"{base_path}/processed/"
print("Base Path: ", base_path)
print("Landing Path: ", landing_path)
print("Processed Path: ", processed_path)

# define the tables
bronze_table = f"{catalog}.{bronze_schema}.{data_source}"
silver_table = f"{catalog}.{silver_schema}.{data_source}"
gold_table = f"{catalog}.{gold_schema}.sb_fact_{data_source}"

# COMMAND ----------

df = spark.read.options(header=True, inferSchema=True).csv(landing_path) \
    .withColumn("load_date", F.current_timestamp()) \
    .select("*", "_metadata.file_name", "_metadata.file_size")

print("Total Rows: ", df.count())
df.show(5)

# COMMAND ----------

display(df.limit(20))

# COMMAND ----------

#we are writing this data to bronze table using append method
df.write\
    .format("delta")\
    .option("enableChangeDataFeed", "true")\
    .mode("append")\
    .saveAsTable(bronze_table)



# COMMAND ----------

#now we are gonna move this data to processed path as it is a standerd practive accross the industry
files = dbutils.fs.ls(landing_path)
for file_info in files:
    dbutils.fs.mv(
        file_info.path,
        f"{processed_path}/{file_info.name}",
        True
    )

# COMMAND ----------

#moving ahead for silver layer of madallian archatechture for this we are going to read the data from bronze table and write it to silver table
df_orders = spark.sql(f"select * from {bronze_table}")
df_orders.show(5)

# COMMAND ----------

# MAGIC %md 
# MAGIC ### Data Cleaning for Fact table i.e. Orders table
# MAGIC
# MAGIC

# COMMAND ----------

# 1. Filter out null quantities
df_orders = df_orders.filter(F.col("order_qty").isNotNull())

# 2. Cast customer_id to string first, then sanitize non-numeric values
df_orders = df_orders.withColumn("customer_id", F.col("customer_id").cast("string"))
df_orders = df_orders.withColumn(
    "customer_id",
    F.when(F.col("customer_id").rlike("^[0-9]+$"), F.col("customer_id"))
     .otherwise(F.lit("999999"))
)

# 3. Clean and parse date
df_orders = df_orders.withColumn(
    "order_placement_date",
    F.regexp_replace(F.col("order_placement_date"), r"^[A-Za-z]+,\s*", "")
)

df_orders = df_orders.withColumn(
    "order_placement_date",
    F.coalesce(
        F.try_to_date("order_placement_date", "yyyy/MM/dd"),
        F.try_to_date("order_placement_date", "dd-MM-yyyy"),
        F.try_to_date("order_placement_date", "dd/MM/yyyy"),
        F.try_to_date("order_placement_date", "MMMM dd, yyyy"),
        F.try_to_date("order_placement_date", "MMMM d, yyyy")
    )
)

# 4. Deduplicate
df_orders = df_orders.dropDuplicates([
    "order_id", "product_id", "order_placement_date", "customer_id", "order_qty"
])

# 5. Ensure product_id is string
df_orders = df_orders.withColumn("product_id", F.col("product_id").cast("string"))

# COMMAND ----------

#checking what is the minimum and maximum date
df_orders.agg(
    F.min("order_placement_date").alias("min_date"),
    F.max("order_placement_date").alias("max_date")
).show()


# COMMAND ----------

#we are looking at cleaned data

display(df_orders.limit(20))


# COMMAND ----------

df_products = spark.table("fmcg.silver.products")
df_products.show(5)

# COMMAND ----------

df_joined = df_orders.join(df_products, on="product_id", how="inner").select(
    df_orders["*"], df_products["product_code"]
)

display(df_joined.limit(5))

# COMMAND ----------

#write it to silver table using method that if table does not exist create tabel if it exist upsert it
if not (spark.catalog.tableExists(silver_table)):
    df_joined.write.format("delta").option(
        "delta.enableChangeDataFeed", "true"
    ).option("mergeSchema", "true").mode("overwrite").saveAsTable(silver_table)
else:
    silver_delta = DeltaTable.forName(spark, silver_table)
    silver_delta.alias("silver").merge(
        df_joined.alias("bronze"),
        "silver.order_placement_date = bronze.order_placement_date AND silver.order_id = bronze.order_id AND silver.product_code = bronze.product_code AND silver.customer_id = bronze.customer_id"
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold Layer Processing

# COMMAND ----------

df_gold = spark.sql(f"""
    SELECT 
        order_id, 
        order_placement_date AS date, 
        customer_id AS customer_code, 
        product_code, 
        order_qty AS sold_quantity 
    FROM {silver_table}
""")
df_gold.show(2)

# COMMAND ----------

# Drop the old table with mismatched column names
spark.sql(f"DROP TABLE IF EXISTS {gold_table}")

# Recreate the gold table with the new schema from df_gold
df_gold.write.format("delta") \
    .option("delta.enableChangeDataFeed", "true") \
    .mode("overwrite") \
    .saveAsTable(gold_table)

print(f"Recreated {gold_table} successfully with new schema.")

# COMMAND ----------

if not (spark.catalog.tableExists(gold_table)):
    print("Creating New Table")
    df_gold.write.format("delta").option(
        "delta.enableChangeDataFeed", "true"
    ).option("mergeSchema", "true").mode("overwrite").saveAsTable(gold_table)
else:
    gold_delta = DeltaTable.forName(spark, gold_table)
    gold_delta.alias("source").merge(
        df_gold.alias("gold"),
        "source.date = gold.date AND source.order_id = gold.order_id AND source.product_code = gold.product_code AND source.customer_code = gold.customer_code"
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Merge with Parent company

# COMMAND ----------

df_child = spark.sql(f"""
    SELECT 
        date, 
        product_code, 
        customer_code, 
        sold_quantity 
    FROM {gold_table}
""")

df_child.show(10)

# COMMAND ----------

# 1. Change the date to the first day of the month (e.g., 2025-07-12 -> 2025-07-01)
# 2. Group at monthly grain by month_start + product_code + customer_code

df_monthly = (
    df_child
    .withColumn("month_start", F.trunc("date", "MM"))  # or F.date_trunc("month", "date")
    .groupBy("month_start", "product_code", "customer_code")
    .agg(
        F.sum("sold_quantity").alias("sold_quantity")
    )

# 3. Rename month_start back to 'date' to match your target schema
    .withColumnRenamed("month_start", "date")
)

display(df_monthly.limit(10))

# COMMAND ----------

df_monthly.count()

# COMMAND ----------

gold_parent_delta = DeltaTable.forName(spark, f"{catalog}.{gold_schema}.fact_orders")

gold_parent_delta.alias("parent_gold").merge(
    df_monthly.alias("child_gold"),
    """
    parent_gold.date = child_gold.date AND 
    parent_gold.product_code = child_gold.product_code AND 
    parent_gold.customer_code = child_gold.customer_code
    """
).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()