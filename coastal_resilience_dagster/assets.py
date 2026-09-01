from dagster import asset
import pandas as pd
from pymongo import MongoClient
import psycopg2

# 1. Extract data from MongoDB
@asset
def extract_mongo_data():
    client = MongoClient("mongodb://localhost:27017/")
    db = client["lab_db"]
    collection = db["raw_sales"]
    data = list(collection.find())

    if not data:
        raise ValueError(" No data found in MongoDB collection 'raw_sales'")

    df = pd.DataFrame(data)
    print(f" Extracted {len(df)} records from MongoDB")
    return df


#  2. Clean and transform the data
@asset
def clean_transform_data(extract_mongo_data):
    df = extract_mongo_data.dropna(subset=["Product", "Sales"])
    df["Sales"] = df["Sales"].astype(float)

    summary = (
        df.groupby("Product", as_index=False)["Sales"].sum()
        .rename(columns={"Sales": "Total_Sales"})
    )

    print(f" Cleaned and summarized {len(summary)} unique products")
    return summary


#  3. Load processed data into PostgreSQL
@asset
def load_to_postgres(clean_transform_data):
    try:
        conn = psycopg2.connect(
            host="localhost",
            dbname="dagster_db",  # use your dedicated Dagster DB
            user="postgres",
            password="admin123",
            port="5432"
        )
        cur = conn.cursor()

        # Create or reset the table
        cur.execute("DROP TABLE IF EXISTS sales_summary;")
        cur.execute("""
            CREATE TABLE sales_summary (
                Product TEXT,
                Total_Sales FLOAT
            );
        """)

        for _, row in clean_transform_data.iterrows():
            cur.execute(
                "INSERT INTO sales_summary (Product, Total_Sales) VALUES (%s, %s);",
                (row["Product"], row["Total_Sales"])
            )

        conn.commit()
        cur.close()
        conn.close()
        print(" Data successfully loaded into PostgreSQL!")

    except Exception as e:
        print(" Error loading data to PostgreSQL:", e)
        raise


#  4. Test asset
@asset
def hello_asset():
    return "Hello "
