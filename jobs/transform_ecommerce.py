"""PySpark transformation job for the e-commerce batch pipeline."""
from __future__ import annotations
import argparse
from pathlib import Path
from pyspark.sql import SparkSession, functions as F, types as T

REQUIRED_COLUMNS = {
    "user_id", "product_id", "category", "subcategory", "brand", "price",
    "discount", "final_price", "seller_id", "seller_rating", "purchase_date",
    "shipping_time_days", "location", "is_returned", "delivery_status",
}

def transform(input_path: str, output_dir: str) -> None:
    spark = (SparkSession.builder.appName("ecommerce-batch-etl")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    raw = spark.read.option("header", True).option("inferSchema", True).csv(input_path)
    missing = sorted(REQUIRED_COLUMNS.difference(raw.columns))
    if missing:
        raise ValueError(f"Missing required columns: {missing}")
    clean = (raw
        .withColumn("purchase_date", F.to_date("purchase_date"))
        .withColumn("price", F.col("price").cast(T.DecimalType(14, 2)))
        .withColumn("discount", F.col("discount").cast(T.DecimalType(8, 2)))
        .withColumn("final_price", F.col("final_price").cast(T.DecimalType(14, 2)))
        .withColumn("seller_rating", F.col("seller_rating").cast(T.DecimalType(4, 2)))
        .withColumn("shipping_time_days", F.col("shipping_time_days").cast("int"))
        .withColumn("is_returned", F.lower(F.col("is_returned").cast("string")) == F.lit("true"))
        .filter(F.col("purchase_date").isNotNull())
        .filter(F.col("final_price") >= 0)
        .filter(F.col("shipping_time_days").between(0, 60))
        .dropDuplicates(["user_id", "product_id", "seller_id", "purchase_date"])
        .withColumn("order_natural_key", F.sha2(F.concat_ws("|", "user_id", "product_id", "seller_id", F.col("purchase_date").cast("string")), 256)))
    output = Path(output_dir)
    clean.select("order_natural_key", "user_id", "product_id", "seller_id", "location", "purchase_date", "price", "discount", "final_price", "shipping_time_days", "is_returned", "delivery_status").write.mode("overwrite").parquet(str(output / "fact_order"))
    clean.select("product_id", "category", "subcategory", "brand").dropDuplicates(["product_id"]).write.mode("overwrite").parquet(str(output / "dim_product"))
    clean.select("seller_id", "seller_rating").dropDuplicates(["seller_id"]).write.mode("overwrite").parquet(str(output / "dim_seller"))
    clean.select("location").dropDuplicates(["location"]).write.mode("overwrite").parquet(str(output / "dim_location"))
    daily = (clean.groupBy("purchase_date").agg(
        F.count("*").alias("total_orders"),
        F.sum(F.when(F.col("delivery_status") == "Delivered", 1).otherwise(0)).alias("delivered_orders"),
        F.sum(F.when(F.col("delivery_status") == "Delayed", 1).otherwise(0)).alias("delayed_orders"),
        F.sum(F.when(F.col("is_returned"), 1).otherwise(0)).alias("returned_orders"),
        F.round(F.avg("shipping_time_days"), 2).alias("avg_shipping_days"),
        F.round(F.sum("final_price"), 2).alias("gross_revenue"),
    ).withColumnRenamed("purchase_date", "metric_date").orderBy("metric_date"))
    daily.coalesce(1).write.mode("overwrite").option("header", True).csv(str(output / "daily_metrics"))
    spark.stop()

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    transform(args.input, args.output)
