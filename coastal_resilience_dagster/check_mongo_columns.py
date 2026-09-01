from pymongo import MongoClient
import pandas as pd

# connect to MongoDB
client = MongoClient("mongodb://localhost:27017/")
db = client["lab_db"]
collection = db["raw_sales"]

data = list(collection.find())
df = pd.DataFrame(data)

print("\n Your MongoDB columns are:\n")
print(df.columns.tolist())

print("\n Sample data:\n")
print(df.head())
