from decimal import Decimal
import sys
from pathlib import Path
import pandas as pd

sys.path.append(str(Path(__file__).parents[1] / "jobs"))
from load_postgres import read_parquet_folder


def test_spark_decimals_are_loaded_as_numbers(tmp_path):
    pd.DataFrame({"seller_id": ["S1"], "seller_rating": [Decimal("4.50")]}).to_parquet(tmp_path / "part.parquet")
    assert read_parquet_folder(tmp_path)["seller_rating"].dtype == "float64"
