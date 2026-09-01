import os
import numpy as np
import pandas as pd
import streamlit as st
import plotly.express as px
import plotly.graph_objects as go
import statsmodels.api as sm
from plotly.subplots import make_subplots
from sqlalchemy import create_engine
from dotenv import load_dotenv
from statsmodels.tsa.seasonal import seasonal_decompose

load_dotenv()
engine = create_engine(os.getenv("POSTGRES_URI"))

# ======================================================================================
# DATA LOADING FUNCTIONS
# ======================================================================================
@st.cache_data
def load_tidal():
    df = pd.read_sql("SELECT * FROM tidal_clean", engine)
    df["time"] = pd.to_datetime(df["time"], utc=True).dt.tz_convert(None)

    numeric_cols = ["latitude", "longitude", "Water_Level_LAT"]
    for col in numeric_cols:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    return df


@st.cache_data
def load_wave():
    df = pd.read_sql("SELECT * FROM wave_clean", engine)
    df["time"] = pd.to_datetime(df["time"], utc=True).dt.tz_convert(None)

    num_cols = df.columns.drop(["time", "station_id"], errors="ignore")
    for col in num_cols:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    return df


@st.cache_data
def load_weather():
    df = pd.read_sql("SELECT * FROM weather_clean", engine)
    df["date"] = pd.to_datetime(df["date"], utc=True).dt.tz_convert(None)

    numeric_cols = df.columns.drop(["date"], errors="ignore")
    for col in numeric_cols:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    return df


# ======================================================================================
# PAGE 1 — HOME
# ======================================================================================
def page_home():
    st.title("🌊 Coastal Resilience Analytics Dashboard")
    st.markdown("""
        This dashboard presents **tidal**, **wave**, and **weather** insights for Irish coastal resilience.

        **Pipeline Architecture**
        - Raw ingestion → **MongoDB**
        - Cleaning + Transformation → **PostgreSQL**
        - Visualization → **Streamlit**

        Navigate using the sidebar to explore individual datasets and integrated insights.
    """)


# ======================================================================================
# PAGE 2 — TIDAL ANALYSIS
# ======================================================================================
def page_tidal():
    st.title("🌊 Tidal Analysis (ERDDAP Water Level Data)")
    df = load_tidal()

    # --- Date Range Filter ---
    min_date = df["time"].min().to_pydatetime()
    max_date = df["time"].max().to_pydatetime()

    selected_range = st.slider(
        "Select Date Range",
        min_value=min_date,
        max_value=max_date,
        value=(min_date, max_date)
    )

    mask = (df["time"] >= selected_range[0]) & (df["time"] <= selected_range[1])
    df = df[mask]

    st.subheader("📈 Water Level Over Time (with optional smoothing)")
    smooth = st.checkbox("Apply 7-day Rolling Average")
    show_trend = st.checkbox("Add Trendline")

    plot_df = df.copy()
    if smooth:
        plot_df["smoothed"] = plot_df["Water_Level_LAT"].rolling(288).mean()  # 5-min interval → 288 values/day

    fig = px.line(
        plot_df,
        x="time",
        y="Water_Level_LAT",
        title="Tidal Levels Over Time"
    )

    if smooth:
        fig.add_scatter(
            x=plot_df["time"],
            y=plot_df["smoothed"],
            mode="lines",
            name="7-Day Rolling Mean"
        )

    if show_trend:
        fig2 = px.scatter(plot_df, x="time", y="Water_Level_LAT", trendline="ols")
        fig.add_trace(fig2.data[1])

    st.plotly_chart(fig, use_container_width=True)

    st.markdown("""
    **Interpretation:**  
    - Rolling averages help identify underlying long-term trends.  
    - Trendline reveals long-term rise/fall patterns.  
    """)

    # --- Distribution ---
    st.subheader("📊 Distribution of Water Levels")
    fig = px.histogram(df, x="Water_Level_LAT", nbins=50)
    st.plotly_chart(fig, use_container_width=True)

    st.subheader("📘 Summary Statistics")
    st.write(df.describe())


# ======================================================================================
# PAGE 3 — WAVE ANALYSIS
# ======================================================================================
def page_wave():
    st.title("🌊 Wave Analysis (ERDDAP Spectral Data)")
    df = load_wave()

    min_date = df["time"].min().to_pydatetime()
    max_date = df["time"].max().to_pydatetime()

    selected_range = st.slider(
        "Select Date Range",
        min_value=min_date,
        max_value=max_date,
        value=(min_date, max_date)
    )

    df = df[(df["time"] >= selected_range[0]) & (df["time"] <= selected_range[1])]

    numeric_cols = df.select_dtypes(include=[np.number]).columns
    height_col = None
    for col in numeric_cols:
        if "height" in col.lower() or "hs" in col.lower():
            height_col = col
            break

    if not height_col:
        st.error("No wave height column found.")
        return

    st.subheader(f"📈 Time Series — {height_col}")

    smooth = st.checkbox("Apply Rolling Average (Wave)")
    show_trend = st.checkbox("Add Trendline (Wave)")

    plot_df = df.copy()
    if smooth:
        plot_df["smooth"] = plot_df[height_col].rolling(144).mean()  # approx 12 hours

    fig = px.line(plot_df, x="time", y=height_col)

    if smooth:
        fig.add_scatter(
            x=plot_df["time"], y=plot_df["smooth"],
            mode="lines", name="Rolling Mean"
        )

    if show_trend:
        fig2 = px.scatter(plot_df, x="time", y=height_col, trendline="ols")
        fig.add_trace(fig2.data[1])

    st.plotly_chart(fig, use_container_width=True)

    st.subheader("📊 Wave Height Distribution")
    fig = px.histogram(df, x=height_col, nbins=50)
    st.plotly_chart(fig, use_container_width=True)

    st.subheader("📘 Summary Statistics")
    st.write(df[[height_col]].describe())


# ======================================================================================
# PAGE 4 — WEATHER ANALYSIS
# ======================================================================================
def page_weather():
    st.title("🌦 Weather Analysis (Met Éireann)")
    df = load_weather()

    min_date = df["date"].min().to_pydatetime()
    max_date = df["date"].max().to_pydatetime()

    selected_range = st.slider(
        "Select Date Range",
        min_value=min_date,
        max_value=max_date,
        value=(min_date, max_date)
    )

    df = df[(df["date"] >= selected_range[0]) & (df["date"] <= selected_range[1])]

    metric = st.selectbox("Select weather metric", df.select_dtypes(include=[np.number]).columns)

    st.subheader(f"📈 Time Series — {metric}")

    smooth = st.checkbox("Apply 30-day Rolling Average")
    plot_df = df.copy()

    if smooth:
        plot_df["smooth"] = plot_df[metric].rolling(30).mean()

    fig = px.line(plot_df, x="date", y=metric)

    if smooth:
        fig.add_scatter(x=plot_df["date"], y=plot_df["smooth"], mode="lines", name="30-Day Mean")

    st.plotly_chart(fig, use_container_width=True)

    st.subheader("📘 Summary Statistics")
    st.write(df[[metric]].describe())


# ======================================================================================
# PAGE 5 — INTEGRATED INSIGHTS
# ======================================================================================

def page_insights():
    st.title("📊 Integrated Coastal System Insights Dashboard")
    st.write("Explore synchronized relationships between **tidal levels**, **wave energy**, and **weather conditions** using data processed in our ETL pipeline.")

    # -------------------------------
    # Load Integrated Dataset
    # -------------------------------
    engine = create_engine(os.getenv("POSTGRES_URI"))
    df = pd.read_sql("SELECT * FROM coastal_integrated", engine)
    df["time"] = pd.to_datetime(df["time"])

    # -------------------------------
    # Date Filter
    # -------------------------------
    min_date = df["time"].min()
    max_date = df["time"].max()

    st.subheader("📅 Select Date Range")
    selected_range = st.slider(
        "Choose period",
        min_value=min_date.to_pydatetime(),
        max_value=max_date.to_pydatetime(),
        value=(min_date.to_pydatetime(), max_date.to_pydatetime()),
        format="YYYY-MM-DD"
    )

    df_filtered = df[(df["time"] >= selected_range[0]) & (df["time"] <= selected_range[1])]

    # -------------------------------
    # 1. Correlation Heatmap
    # -------------------------------
    st.subheader("📌 Correlation Heatmap — Tides, Waves & Weather")

    num_cols = df_filtered.select_dtypes(include=[np.number])

    fig_corr = px.imshow(
        num_cols.corr(),
        color_continuous_scale="RdBu_r",
        text_auto=True,
        aspect="auto",
        title="Correlation Matrix Across Environmental Variables"
    )
    st.plotly_chart(fig_corr, use_container_width=True)

    st.markdown("""
    **Interpretation:**  
    - Strong positive correlations may indicate linked physical processes.  
    - Negative correlations may point to damping or counteracting effects.  
    """)

    # -------------------------------
    # 2. Scatter + Trendline  
    # -------------------------------
    st.subheader("🌊📈 Tidal Level vs Wave Height (With Trendline)")

    fig_scatter = px.scatter(
        df_filtered,
        x="Water_Level_LAT",
        y="SignificantWaveHeight",
        trendline="ols",
        opacity=0.6,
        labels={
            "Water_Level_LAT": "Tidal Level (LAT)",
            "SignificantWaveHeight": "Wave Height (m)"
        }
    )
    st.plotly_chart(fig_scatter, use_container_width=True)

    st.markdown("""
    **Why this matters:**  
    This visualization shows whether **higher tides correspond to higher wave heights**, which can
    indicate increased coastal flooding risk.
    """)

    # -------------------------------
    # 3. Rolling Mean Time-Series
    # -------------------------------
    st.subheader("📉 Rolling Average Trends (7-day Smooth)")

    df_filtered["tide_roll"] = df_filtered["Water_Level_LAT"].rolling(window=24*7).mean()
    df_filtered["wave_roll"] = df_filtered["SignificantWaveHeight"].rolling(window=24*7).mean()

    fig_roll = px.line(df_filtered, x="time", y=["tide_roll", "wave_roll"],
                       labels={"value":"Smoothed Level", "variable":"Metric"})
    st.plotly_chart(fig_roll, use_container_width=True)

    st.markdown("""
    Rolling averages help reveal **long-term environmental behaviour**, reducing noise from hourly fluctuations.
    """)

    # -------------------------------
    # 4. Seasonal Decomposition (Tidal)
    # -------------------------------
    st.subheader("🌀 Seasonal Decomposition — Tidal Levels")

    try:
        ts = df_filtered.set_index("time")["Water_Level_LAT"].asfreq("H")
        ts = ts.interpolate()

        decomposition = sm.tsa.seasonal_decompose(ts, model="additive", period=24*30)

        fig_dec = make_subplots(rows=4, cols=1, shared_xaxes=True,
                                subplot_titles=("Observed", "Trend", "Seasonal", "Residual"))

        fig_dec.add_scatter(x=ts.index, y=decomposition.observed, row=1, col=1)
        fig_dec.add_scatter(x=ts.index, y=decomposition.trend, row=2, col=1)
        fig_dec.add_scatter(x=ts.index, y=decomposition.seasonal, row=3, col=1)
        fig_dec.add_scatter(x=ts.index, y=decomposition.resid, row=4, col=1)

        fig_dec.update_layout(height=900)
        st.plotly_chart(fig_dec, use_container_width=True)

    except Exception as e:
        st.info("")

    # -------------------------------
    # 5. Multi-Axis Weather → Tidal → Wave
    # -------------------------------
    st.subheader("🌦🌊 Multi-Axis Weather Impact on Ocean Dynamics")

    fig_multi = make_subplots(specs=[[{"secondary_y": True}]])

    fig_multi.add_scatter(
        x=df_filtered["time"], y=df_filtered["Water_Level_LAT"],
        name="Tidal Level", line=dict(color="blue"), secondary_y=False
    )

    fig_multi.add_scatter(
        x=df_filtered["time"], y=df_filtered["SignificantWaveHeight"],
        name="Wave Height", line=dict(color="orange"), secondary_y=True
    )

    # Use correct weather column name
    if "wdsp" in df_filtered.columns:
        fig_multi.add_scatter(
            x=df_filtered["time"], y=df_filtered["wdsp"],
            name="Wind Speed (knots)", line=dict(color="green"), secondary_y=True
        )
    else:
        st.warning("Wind speed column 'wdsp' not found in integrated dataset.")


    fig_multi.update_layout(height=500, showlegend=True)
    st.plotly_chart(fig_multi, use_container_width=True)

    st.markdown("""
    **Interpretation:**  
    This multi-axis chart demonstrates how **wind conditions intensify wave energy** while tides rise and fall  
    — a key factor in coastal flooding and erosion.
    """)


# ======================================================================================
# MAIN NAVIGATION
# ======================================================================================
PAGES = {
    "Home": page_home,
    "Tidal Analysis": page_tidal,
    "Wave Analysis": page_wave,
    "Weather Analysis": page_weather,
    "Integrated Insights": page_insights,
}

def main():
    st.sidebar.title("Navigation")
    choice = st.sidebar.radio("Go to", list(PAGES.keys()))
    PAGES[choice]()


if __name__ == "__main__":
    main()
