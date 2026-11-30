# from pyspark import pipelines as dp
from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="transport_v2.silver.city",
    comment="Cleaned and standardized products dimension with business transformations",
    table_properties={
        "quality": "silver",
        "layer": "silver",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
def city_silver():
    df_bronze = spark.read.table("transport_v2.bronze.city")
    df_silver = df_bronze.select(
        F.upper(F.trim(F.col("city_id"))).alias("city_id"),
        F.initcap(F.trim(F.col("city_name"))).alias("city_name"),
        F.col("ingest_datetime").alias("bronze_ingest_timestamp")
    ).filter(
        F.col("city_id").isNotNull() &
        F.col("city_name").isNotNull()
    ).filter(
        F.col("city_id").rlike("^[A-Z]{2}[0-9]{2}$")
    ).dropDuplicates(["city_id"])

    df_silver = df_silver.withColumn(
        "silver_processed_timestamp", F.current_timestamp()
    ).withColumn(
        "state_code",
        F.substring(F.col("city_id"), 1, 2)
    )

    return df_silver