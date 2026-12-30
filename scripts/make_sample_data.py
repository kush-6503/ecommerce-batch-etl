"""Write a synthetic orders file with the same columns the pipeline expects."""
import csv, random
from datetime import date, timedelta
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "data" / "raw" / "amazon_ecommerce_sample.csv"
COLUMNS = ["user_id", "product_id", "category", "subcategory", "brand", "price", "discount",
           "final_price", "seller_id", "seller_rating", "purchase_date", "shipping_time_days",
           "location", "is_returned", "delivery_status"]


def main(rows: int = 5000, seed: int = 42) -> None:
    rng = random.Random(seed)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    with OUT.open("w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(COLUMNS)
        for i in range(rows):
            product, seller = rng.randrange(900), rng.randrange(90)
            price, discount = round(rng.uniform(5, 500), 2), rng.choice([0, 5, 10, 20])
            writer.writerow([f"U{i:06}", f"P{product:05}", "Home", "Kitchen", f"Brand{product % 20}",
                             price, discount, round(price * (1 - discount / 100), 2), f"S{seller:04}",
                             3 + seller % 3 * 0.5, date(2025, 1, 1) + timedelta(rng.randrange(365)),
                             rng.randint(1, 10), rng.choice(["New York", "Chicago", "Austin"]),
                             rng.random() < 0.1, rng.choice(["Delivered", "Delayed", "In Transit"])])
    (OUT.parents[1] / "curated").mkdir(exist_ok=True)


if __name__ == "__main__":
    main()
