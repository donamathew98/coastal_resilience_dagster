from pymongo import MongoClient

# Connect to MongoDB
client = MongoClient("mongodb://localhost:27017/")
db = client["lab_db"]
collection = db["raw_sales"]

# Delete old data
collection.delete_many({})

# Insert new records
sample_data = [
    {"Product": "Laptop", "Sales": 1500, "Quantity": 2},
    {"Product": "Phone", "Sales": 800, "Quantity": 3},
    {"Product": "Tablet", "Sales": 1200, "Quantity": 1},
    {"Product": "Monitor", "Sales": 400, "Quantity": 4}
]

collection.insert_many(sample_data)
print(" Sample data inserted into MongoDB!")
