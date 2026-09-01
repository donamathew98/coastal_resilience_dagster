import pandas as pd

df = pd.read_csv("http://cli.fusio.net/cli/climate_data/webdata/hly532.csv", skiprows=23)
df["date"] = pd.to_datetime(df["date"], errors="coerce")
print(df.head())
