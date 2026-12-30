"""Load Spark-curated outputs into PostgreSQL using idempotent upserts."""
from __future__ import annotations
import glob, os
from pathlib import Path
import pandas as pd
from decimal import Decimal
from sqlalchemy import create_engine, text

def database_url() -> str:
    return f"postgresql+psycopg2://{os.getenv('POSTGRES_USER','de_user')}:{os.getenv('POSTGRES_PASSWORD','de_password')}@{os.getenv('POSTGRES_HOST','postgres')}:{os.getenv('POSTGRES_PORT','5432')}/{os.getenv('POSTGRES_DB','ecommerce_dw')}"

def read_parquet_folder(path: Path) -> pd.DataFrame:
    files = sorted(path.glob("*.parquet"))
    if not files:
        raise FileNotFoundError(f"No parquet files found in {path}")
    frame = pd.concat([pd.read_parquet(file) for file in files], ignore_index=True)
    # Spark DecimalType arrives as Python Decimal objects, which pandas would stage as TEXT.
    for column in frame.columns:
        first = frame[column].first_valid_index()
        if first is not None and isinstance(frame[column][first], Decimal):
            frame[column] = frame[column].astype("float64")
    return frame

def load(curated_dir: str = "/opt/airflow/data/curated") -> None:
    curated = Path(curated_dir)
    engine = create_engine(database_url(), future=True)
    table_map = {"dim_product":"dim_product", "dim_seller":"dim_seller", "dim_location":"dim_location", "fact_order":"fact_order"}
    with engine.begin() as connection:
        for folder, table in table_map.items():
            frame = read_parquet_folder(curated / folder)
            stage = f"{table}_stage"
            frame.to_sql(stage, connection, schema="analytics", if_exists="replace", index=False)
            if table == "fact_order":
                connection.execute(text("""
                    INSERT INTO analytics.fact_order (order_natural_key,user_id,product_id,seller_id,location,purchase_date,price,discount,final_price,shipping_time_days,is_returned,delivery_status)
                    SELECT order_natural_key,user_id,product_id,seller_id,location,purchase_date,price,discount,final_price,shipping_time_days,is_returned,delivery_status FROM analytics.fact_order_stage
                    ON CONFLICT (order_natural_key) DO UPDATE SET final_price=EXCLUDED.final_price, shipping_time_days=EXCLUDED.shipping_time_days, is_returned=EXCLUDED.is_returned, delivery_status=EXCLUDED.delivery_status;
                    DROP TABLE analytics.fact_order_stage;
                """))
            else:
                key = {"dim_product":"product_id", "dim_seller":"seller_id", "dim_location":"location"}[table]
                cols = list(frame.columns)
                updates = ", ".join(f"{c}=EXCLUDED.{c}" for c in cols if c != key)
                action = f"DO UPDATE SET {updates}" if updates else "DO NOTHING"
                connection.execute(text(f"INSERT INTO analytics.{table} ({', '.join(cols)}) SELECT {', '.join(cols)} FROM analytics.{stage} ON CONFLICT ({key}) {action}; DROP TABLE analytics.{stage};"))
        metric_files = glob.glob(str(curated / "daily_metrics" / "*.csv"))
        if not metric_files:
            raise FileNotFoundError("No daily metrics CSV generated")
        metrics = pd.read_csv(metric_files[0])
        metrics.to_sql("daily_metrics_stage", connection, schema="analytics", if_exists="replace", index=False)
        connection.execute(text("""
            INSERT INTO analytics.daily_delivery_metrics (metric_date,total_orders,delivered_orders,delayed_orders,returned_orders,avg_shipping_days,gross_revenue)
            SELECT metric_date::date,total_orders,delivered_orders,delayed_orders,returned_orders,avg_shipping_days,gross_revenue FROM analytics.daily_metrics_stage
            ON CONFLICT (metric_date) DO UPDATE SET total_orders=EXCLUDED.total_orders, delivered_orders=EXCLUDED.delivered_orders, delayed_orders=EXCLUDED.delayed_orders, returned_orders=EXCLUDED.returned_orders, avg_shipping_days=EXCLUDED.avg_shipping_days, gross_revenue=EXCLUDED.gross_revenue, updated_at=NOW();
            DROP TABLE analytics.daily_metrics_stage;
        """))

if __name__ == "__main__": load()
