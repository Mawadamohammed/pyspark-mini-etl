"""Creates small FAKE input files in data/raw/. All values are invented.

Run once: python generate_data.py
Fixed random seed, so everyone gets the same files.
"""
import csv
import random
from datetime import date, timedelta
from pathlib import Path

random.seed(42)
raw = Path("data/raw")
raw.mkdir(parents=True, exist_ok=True)

cities = ["Cairo", "Giza", "Alexandria", "Mansoura"]
products = {"Mouse": 120, "Keyboard": 480, "Monitor": 2950, "Laptop Bag": 350, "Headset": 650}

# customers.csv: 20 customers
with open(raw / "customers.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["customer_id", "name", "city"])
    for i in range(1, 21):
        w.writerow([i, f"Customer {i}", random.choice(cities)])

# orders.csv: 200 clean-looking rows, then mistakes added on purpose
rows = []
start = date(2026, 1, 1)
for order_id in range(1, 201):
    product = random.choice(list(products))
    rows.append([
        order_id,
        random.randint(1, 20),
        product,
        random.randint(1, 5),
        products[product],
        (start + timedelta(days=random.randint(0, 89))).isoformat(),
    ])

rows.append(rows[10][:])                       # 1 duplicate order
rows.append([201, 3, "Mouse", -2, 120, "2026-02-01"])        # negative quantity
rows.append([202, 5, "Keyboard", 1, "", "2026-02-03"])       # missing price
rows.append([203, 99, "Monitor", 1, 2950, "2026-02-04"])     # customer 99 does not exist
rows.append([204, 7, "Headset", 2, 650, "not a date"])       # invalid date

with open(raw / "orders.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["order_id", "customer_id", "product", "quantity", "unit_price", "order_date"])
    w.writerows(rows)

print("Created data/raw/customers.csv (20 rows) and data/raw/orders.csv (205 rows)")
