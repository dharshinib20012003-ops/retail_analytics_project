"""
STEP 1 - SIMULATES: Retail stores -> POS systems -> raw files landing in S3
In production this file doesn't exist - real POS terminals write these rows.
Here we generate a realistic 100K-row dataset, INCLUDING ~1% bad records
(nulls, negative quantities, bad prices, duplicates) because that's what
real retail extracts actually look like, and the validation/cleaning steps
later in the pipeline need something real to catch.
"""
import pandas as pd
import numpy as np
import random
from pathlib import Path
from faker import Faker

# project root = parent of this file's "src" folder, so this works no matter
# where you clone/unzip the project
PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = PROJECT_ROOT / "data" / "raw"
RAW_DIR.mkdir(parents=True, exist_ok=True)

fake = Faker("en_IN")
random.seed(42)
np.random.seed(42)

N_ORDERS = 100_000
CITIES = ["Chennai", "Mumbai", "Delhi", "Bangalore", "Hyderabad"]
CATEGORIES = {
    "Electronics": ["Laptop", "Smartphone", "Headphones", "Smartwatch", "Tablet"],
    "Apparel": ["T-Shirt", "Jeans", "Jacket", "Sneakers", "Cap"],
    "Home": ["Mixer", "Cookware Set", "Bedsheet", "Lamp", "Curtain"],
    "Grocery": ["Rice 5kg", "Cooking Oil 1L", "Atta 10kg", "Sugar 1kg", "Tea 250g"],
    "Beauty": ["Face Wash", "Shampoo", "Perfume", "Lipstick", "Sunscreen"],
}
# price ranges per category (INR) - Electronics priced much higher on purpose
PRICE_RANGE = {
    "Electronics": (8000, 95000),
    "Apparel": (399, 3499),
    "Home": (499, 6999),
    "Grocery": (49, 899),
    "Beauty": (149, 2499),
}

# ---- Dimension tables ----
n_customers = 8000
customers = pd.DataFrame({
    "customer_id": range(1, n_customers + 1),
    "customer_name": [fake.name() for _ in range(n_customers)],
    "city": np.random.choice(CITIES, n_customers),
    "signup_date": [fake.date_between(start_date="-3y", end_date="-30d") for _ in range(n_customers)],
})

n_stores = 50
stores = pd.DataFrame({
    "store_id": range(1, n_stores + 1),
    "store_name": [f"Store_{i:03d}" for i in range(1, n_stores + 1)],
    "city": np.random.choice(CITIES, n_stores),
})

products = []
pid = 101
for cat, items in CATEGORIES.items():
    for item in items:
        lo, hi = PRICE_RANGE[cat]
        products.append({
            "product_id": pid,
            "product_name": item,
            "category": cat,
            "unit_price": round(np.random.uniform(lo, hi), 2),
        })
        pid += 1
products = pd.DataFrame(products)

# ---- Fact table: orders (with intentional ~1% dirty rows) ----
rows = []
for i in range(1, N_ORDERS + 1):
    cust = np.random.randint(1, n_customers + 1)
    store = np.random.randint(1, n_stores + 1)
    prod = products.sample(1).iloc[0]
    qty = np.random.randint(1, 6)
    price = prod["unit_price"]
    date = fake.date_between(start_date="-180d", end_date="today")

    rows.append({
        "order_id": i,
        "customer_id": cust,
        "product_id": int(prod["product_id"]),
        "quantity": qty,
        "price": price,
        "store_id": store,
        "order_date": date,
    })

orders = pd.DataFrame(rows)

# --- inject ~1% data quality anomalies, mirroring real POS export issues ---
n_dirty = int(N_ORDERS * 0.01)
dirty_idx = np.random.choice(orders.index, n_dirty, replace=False)
chunks = np.array_split(dirty_idx, 5)

orders.loc[chunks[0], "quantity"] = -1            # negative quantity (return glitch / scanner error)
orders.loc[chunks[1], "price"] = np.nan            # missing price (POS sync failure)
orders.loc[chunks[2], "product_id"] = -1           # bad/unmapped product id
orders.loc[chunks[3], "customer_id"] = np.nan      # walk-in / guest checkout not captured
dup_rows = orders.loc[chunks[4]]
orders = pd.concat([orders, dup_rows], ignore_index=True)  # duplicate transactions (double POS submit)

orders = orders.sample(frac=1, random_state=1).reset_index(drop=True)  # shuffle like a real daily file

# inconsistent city casing in customers, like multi-store data entry would produce
messy_city_idx = np.random.choice(customers.index, 200, replace=False)
customers.loc[messy_city_idx, "city"] = customers.loc[messy_city_idx, "city"].str.upper()

orders.to_csv(RAW_DIR / "orders.csv", index=False)
customers.to_csv(RAW_DIR / "customers.csv", index=False)
products.to_csv(RAW_DIR / "products.csv", index=False)
stores.to_csv(RAW_DIR / "stores.csv", index=False)

print(f"orders.csv      : {len(orders):,} rows (incl. {n_dirty} dirty + {len(dup_rows)} duplicates)")
print(f"customers.csv   : {len(customers):,} rows")
print(f"products.csv    : {len(products):,} rows")
print(f"stores.csv      : {len(stores):,} rows")
