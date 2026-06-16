from faker import Faker
import pandas as pd
import random

fake = Faker()

products = [
    ("Laptop", 55000),
    ("Mouse", 800),
    ("Keyboard", 1500),
    ("Monitor", 12000),
    ("Headphones", 2500)
]

cities = [
    "Chennai",
    "Bangalore",
    "Hyderabad",
    "Mumbai",
    "Delhi"
]

data = []

for i in range(100000):

    product, price = random.choice(products)
    quantity = random.randint(1, 5)

    # Inject bad data
    if i % 100 == 0:
        quantity = -1  
    data.append({
        "order_id": i + 1,
        "customer_id": random.randint(1000, 9999),
        "product": product,
        "city": random.choice(cities),
        "quantity": quantity,
        "price": price,
        "order_date": fake.date_between(
            start_date="-365d",
            end_date="today"
        )
    })

df = pd.DataFrame(data)

df.to_csv("data/orders.csv", index=False)
print("Dataset Created Successfully")     
