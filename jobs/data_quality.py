"""Warehouse data-quality checks executed by Airflow."""
from __future__ import annotations
import os
from sqlalchemy import create_engine, text

def database_url() -> str:
    return f"postgresql+psycopg2://{os.getenv('POSTGRES_USER','de_user')}:{os.getenv('POSTGRES_PASSWORD','de_password')}@{os.getenv('POSTGRES_HOST','postgres')}:{os.getenv('POSTGRES_PORT','5432')}/{os.getenv('POSTGRES_DB','ecommerce_dw')}"

def run_checks() -> None:
    checks = {
        "fact_order_not_empty":"SELECT COUNT(*) > 0 FROM analytics.fact_order",
        "no_null_order_key":"SELECT COUNT(*) = 0 FROM analytics.fact_order WHERE order_natural_key IS NULL",
        "no_duplicate_order_key":"SELECT COUNT(*) = COUNT(DISTINCT order_natural_key) FROM analytics.fact_order",
        "valid_shipping_days":"SELECT COUNT(*) = 0 FROM analytics.fact_order WHERE shipping_time_days < 0 OR shipping_time_days > 60",
        "metrics_not_empty":"SELECT COUNT(*) > 0 FROM analytics.daily_delivery_metrics",
    }
    failures=[]
    with create_engine(database_url(), future=True).connect() as connection:
        for name, query in checks.items():
            if not bool(connection.execute(text(query)).scalar()): failures.append(name)
    if failures: raise ValueError(f"Data-quality checks failed: {', '.join(failures)}")
