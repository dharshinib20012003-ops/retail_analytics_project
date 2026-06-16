import pandas as pd

df = pd.read_csv("data/orders.csv")

print(df.head(20))
print("\nTotal Rows:", len(df))