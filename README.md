Coastal Resilience Analytics – Multi-Source Environmental ETL & Dashboard
An Integrated Irish Coastal System Analysis using Tidal, Wave, and Weather Data (2022–2025)
📌 Project Overview

This project develops a complete end-to-end data engineering and analytics workflow that integrates three major environmental datasets relevant to Ireland’s coastal system:

Irish National Tide Gauge Network — tidal water levels (Dublin Port)

IWaveB Wave Energy Buoy Network — offshore spectral wave measurements

Met Éireann Dublin Airport Hourly Climate Dataset (hly532) — long-term atmospheric observations

Using Dagster, MongoDB, PostgreSQL, and Streamlit, the project performs:

✔ Automated data ingestion from live external endpoints
✔ Programmatic cleaning, transformation, and time standardisation
✔ Database storage in MongoDB (raw) and PostgreSQL (clean)
✔ Construction of an hourly-aligned coastal_integrated analytics table
✔ Deployment of an interactive Streamlit dashboard for visual exploration

The system enables analysis of patterns, seasonal cycles, correlation across domains, rolling trends, and multi-axis comparisons between tides, waves, and weather over January 2022 – December 2025.

🏗 Project Structure
coastal_resilience_dagster/
│
├── coastal_resilience_dagster/
│   ├── ops/
│   │   ├── fetch_raw_ops.py
│   │   ├── clean_ops.py
│   │   ├── store_processed_ops.py
│   ├── jobs/
│   │   ├── coastal_pipeline.py
│   ├── resources/
│   │   ├── mongo_resource.py
│   │   ├── postgres_resource.py
│   ├── definitions.py
│
├── app.py                 # Streamlit dashboard
├── .env                   # DB URIs + API URLs
├── requirements.txt
└── README.md

⚙️ 1. Setup Instructions
Prerequisites

Ensure the following are installed:

Python 3.10+

MongoDB (local or remote Atlas cluster)

PostgreSQL (local installation or cloud-hosted)

pip / virtualenv

Git

2. Create Virtual Environment
cd coastal_resilience_dagster
python -m venv venv
source venv/bin/activate        # Mac/Linux
venv\Scripts\activate           # Windows

3. Install Dependencies
pip install -r requirements.txt

🔐 4. Environment Variables

Create a .env file in project root:

MONGO_URI=mongodb://localhost:27017
POSTGRES_URI=postgresql://username:password@localhost:5432/coastal_db

# ERDDAP + Met Éireann raw endpoints
TIDAL_URL=https://erddap.marine.ie/erddap/tabledap/IrishNationalTideGaugeNetwork.json
WAVE_URL=https://erddap.marine.ie/erddap/tabledap/IWaveBNetwork_spectral.csv
WEATHER_URL=http://cli.fusio.net/cli/climate_data/webdata/hly532.csv

🚀 5. Running the Dagster ETL Pipeline
Start Dagster UI
dagster dev


Your browser will open at:

http://localhost:3000

Run Pipeline

In Dagster UI → Jobs → coastal_resilience_pipeline → Launch Run

This performs:

Fetch + store raw data (MongoDB)

Clean + transform (pandas)

Write clean tables (PostgreSQL)

Build coastal_integrated table (hourly-aligned)

📊 6. Running the Streamlit Dashboard

After pipeline execution completes:

streamlit run app.py


Dashboard features:

Tidal Analysis

Wave Analysis

Weather (Rainfall, Temperature, Visibility)

Integrated Insights:

Seasonal Decomposition

Multi-Axis Environmental Comparison

Rolling Averages (7-day)

Correlation Heatmap

Tidal vs Wave Height Scatter

🗄 7. Databases
MongoDB – Raw Data Layer

tidal_raw

wave_raw

weather_raw

Used as an immutable staging layer.

PostgreSQL – Clean & Analytical Tables

tidal_clean

wave_clean

weather_clean

coastal_integrated (final merged hourly table)

🧪 8. Troubleshooting
Common Issues
Issue	Cause	Fix
weather_clean has no 'time' column	Weather cleaning not renaming date → time	Re-run pipeline after cleaning fix
Streamlit error: missing column	Wrong integration timestamp	Refresh coastal_integrated table
Mixed dtype warnings	Met Éireann CSV contains irregular fields	Cleaning ops use errors="coerce"
📚 9. Dependencies

Key libraries:

Dagster – orchestration

MongoDB / pymongo – raw storage

PostgreSQL / SQLAlchemy – clean analytical storage

pandas / numpy – cleaning + transformation

Plotly / Streamlit – visualisation

python-dotenv – environment handling

All dependencies are included in requirements.txt.

🎯 10. Project Scope
✔ Completed

Multi-dataset ETL pipeline (tide, wave, weather)

Automated cleaning + timestamp standardisation

Time-aligned integrated dataset

Interactive dashboard with correlation + rolling trends

Fully reproducible job-ops architecture

✖ Not Included (but possible future extensions)

Flood-risk modelling

Storm-event classification

Machine learning forecasting

Asset-based Dagster pipeline with sensors/schedules