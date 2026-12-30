from pathlib import Path
import pandas as pd
DATA=Path(__file__).parents[1]/"data"/"raw"/"amazon_ecommerce_sample.csv"
def test_sample_has_required_columns():
    frame=pd.read_csv(DATA,nrows=20)
    required={"user_id","product_id","seller_id","purchase_date","final_price","shipping_time_days","location","delivery_status","is_returned"}
    assert required.issubset(frame.columns)
def test_sample_business_rules():
    frame=pd.read_csv(DATA)
    assert len(frame)==5000
    assert frame["purchase_date"].notna().all()
    assert (frame["final_price"]>=0).all()
    assert frame["shipping_time_days"].between(0,60).all()
