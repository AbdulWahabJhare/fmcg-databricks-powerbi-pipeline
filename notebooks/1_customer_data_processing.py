# Databricks notebook source
from pyspark.sql import functions as f
from delta.tables import DeltaTable

# COMMAND ----------

# MAGIC %run /Workspace/Users/jhareabdul@gmail.com/consolidated_pipeline/1_setup/utilities

# COMMAND ----------

print(bronze_schema,silver_schema,gold_schema)

# COMMAND ----------

# MAGIC %md
# MAGIC ###Bronze Layer Processing

# COMMAND ----------

dbutils.widgets.text("catalog", "fmcg", "Catalog")
dbutils.widgets.text("data_source", "customers", "Data source")

# COMMAND ----------

catalog = dbutils.widgets.get("catalog")
data_source = dbutils.widgets.get("data_source")

base_path = f"s3://sportschid/{data_source}/*.csv"
print(base_path)


# COMMAND ----------

from pyspark.sql import functions as F

df = (
    spark.read.format("csv")
    .option("header", "True")
    .option("inferSchema", "True")
    .load(base_path)
    .withColumn("read_timestamp", F.current_timestamp())
    .select("*", "_metadata.file_name", "_metadata.file_size")
)
display(df.limit(10))

# COMMAND ----------

df.write\
    .format("delta")\
    .option("delta.enableChangeDataFeed", "true")\
    .mode("overwrite")\
    .saveAsTable(f"{catalog}.{bronze_schema}.{data_source}")

# COMMAND ----------

# MAGIC %md
# MAGIC ###Silver Layer processing
# MAGIC
# MAGIC

# COMMAND ----------

df_bronze= spark.sql(f"SELECT * FROM {catalog}.{bronze_schema}.{data_source}")
df_bronze.show(10)

# COMMAND ----------

df_bronze.printSchema()

# COMMAND ----------

df_duplicates= df_bronze.groupby("customer_id").count().where("count > 1")
display(df_duplicates)

# COMMAND ----------

df_silver = df_bronze.drop_duplicates(["customer_id"])

# COMMAND ----------

df_dipli= df_silver.groupby("customer_id").count()
display(df_dipli)

# COMMAND ----------

#display customer name with white spaces
display( 
        df_silver.filter(f.col("customer_name") != f.trim(f.col("customer_name")))
)

# COMMAND ----------

df_silver= df_silver.withColumn("customer_name", f.trim(f.col("customer_name")))


# COMMAND ----------

#display customer name with white spaces
display( 
        df_silver.filter(f.col("customer_name") != f.trim(f.col("customer_name")))
)

# COMMAND ----------

# typos : correct names
city_mapping = {
    'Bengaluruu': 'Bengaluru',
    'Bangalore': 'Bengaluru',
    
    'Hyderabadd': 'Hyderabad',
    'Hyderbad': 'Hyderabad',
    
    'NewDelhi': 'New Delhi',
    'NewDheli': 'New Delhi',
    'NewDelhee': 'New Delhi'
}
allowed = ["Bengaluru", "Hyderabad", "New Delhi"]

df_silver = (
    df_silver
    .replace(city_mapping, subset=["city"])
    .withColumn(
        "city",
        f.when(f.col("city").isNull(), None)
        .when(f.col("city").isin(allowed), f.col("city"))
        .otherwise(None)
    )
)

# COMMAND ----------

df_silver.select('city').distinct().show()

# COMMAND ----------

df_silver.select("customer_name").distinct().show()

# COMMAND ----------

#Title case fix for customer name
df_silver = df_silver.withColumn("customer_name", f.initcap(f.col("customer_name")))
df_silver.select("customer_name").distinct().show()
#

# COMMAND ----------

#show null in city column
df_silver.filter(f.col("city").isNull()).show()


# COMMAND ----------

customer_city_fix = {
    # Endurance Foods
    789101: "Bengaluru",
    
    # SprintX Nutrition
    789403: "New Delhi",
    
    # Zenathlete Foods
    789420: "Bengaluru",
    
    # Primefuel Nutrition
    789521: "Hyderabad",
    
    # Recovery Lane
    789603: "Hyderabad",
}

df_fix = spark.createDataFrame(
    [(k, v) for k, v in customer_city_fix.items()], 
    ["customer_id", "fixed_city"]
)

# COMMAND ----------



# COMMAND ----------

df_silver = (
    df_silver
    .join(df_fix, "customer_id", "left")
    .withColumn(
        "city",
        f.coalesce("city", "fixed_city")  # Replace null with fixed city
    )
    .drop("fixed_city")
)
display(df_silver)

# COMMAND ----------

#convert customer_id to string because gold layer of parent company has it in string
df_silver = df_silver.withColumn("customer_id", f.col("customer_id").cast("string"))
print(df_silver.printSchema())

# COMMAND ----------

df_silver = (
    df_silver

# Build final customer column: "CustomerName-City" or "CustomerName-Unknown"
.withColumn(
    "customer",
    f.concat_ws("-", "customer_name", f.coalesce(f.col("city"), f.lit("Unknown")))
)

# Static attributes aligned with parent data model
.withColumn("market", f.lit("India"))
.withColumn("platform", f.lit("Sports Bar"))
.withColumn("channel", f.lit("Acquisition"))
)

# COMMAND ----------

df_silver.show()

# COMMAND ----------

#write it to silver tabel
df_silver.write\
.format("delta")\
.option("delta.enableChangeDataFeed", "true")\
.option("overwriteSchema", "true")\
.mode("overwrite")\
.saveAsTable(f"{catalog}.{silver_schema}.{data_source}")

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ###Gold Layer Processing
# MAGIC

# COMMAND ----------

df_silver = spark.sql(f"SELECT * FROM {catalog}.{silver_schema}.{data_source};")

# take required cols only
# "customer_id", "customer_name", "city", "read_timestamp", "file_name", "file_size", "customer", "market", "platform", "channel"
df_gold = df_silver.select("customer_id", "customer_name", "city", "customer", "market", "platform", "channel")

# COMMAND ----------

df_gold.write \
    .format("delta") \
    .option("delta.enableChangeDataFeed", "true") \
    .mode("overwrite") \
    .saveAsTable(f"{catalog}.{gold_schema}.sb_dim_{data_source}")

# COMMAND ----------

delta_table = DeltaTable.forName(spark, "fmcg.gold.dim_customers")
df_child_customers = spark.table("fmcg.gold.sb_dim_customers").select(
    f.col("customer_id").alias("customer_code"),
    "customer",
    "market",
    "platform",
    "channel"
)

# COMMAND ----------

delta_table.alias("target").merge(
    source=df_child_customers.alias("source"),
    condition="target.customer_code = source.customer_code"
).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()