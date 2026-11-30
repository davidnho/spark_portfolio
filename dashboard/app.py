import os
import pandas as pd
import streamlit as st
import plotly.express as px

st.set_page_config(page_title="Global Earthquake Analytics",page_icon="🌍",layout="wide")
st.title("🌍 Global Earthquake Analytics")
st.caption("PySpark portfolio demo | Source: USGS Earthquake Catalog")
folder="data/gold"
def load(name):
    p=os.path.join(folder,name)
    return pd.read_csv(p) if os.path.exists(p) else pd.DataFrame()
monthly=load("monthly_summary.csv")
mags=load("magnitude_summary.csv")
depths=load("depth_summary.csv")
events=load("top_earthquakes.csv")
if events.empty:
    st.info("Gold outputs not found. Run: python src/pipeline.py --start-date 2025-01-01 --end-date 2025-12-31")
    st.stop()
events["magnitude"]=pd.to_numeric(events["magnitude"],errors="coerce")
events["depth_km"]=pd.to_numeric(events["depth_km"],errors="coerce")
minimum=st.sidebar.slider("Minimum magnitude",0.0,9.0,0.0,0.1)
filtered=events[events.magnitude>=minimum]
a,b,c=st.columns(3)
a.metric("Events in strongest-event extract",len(filtered))
b.metric("Largest magnitude shown",f"{filtered.magnitude.max():.1f}" if len(filtered) else "—")
c.metric("Average depth (km)",f"{filtered.depth_km.mean():.1f}" if len(filtered) else "—")
left,right=st.columns(2)
with left:
    st.subheader("Monthly activity")
    if not monthly.empty: st.plotly_chart(px.line(monthly,x="event_month",y="earthquake_count",markers=True),use_container_width=True)
with right:
    st.subheader("Magnitude bands")
    if not mags.empty: st.plotly_chart(px.bar(mags,x="magnitude_band",y="earthquake_count"),use_container_width=True)
st.subheader("Geographic distribution — strongest 100 events")
if len(filtered):
    st.plotly_chart(px.scatter_geo(filtered,lat="latitude",lon="longitude",color="magnitude",
        size="magnitude",hover_name="place",hover_data=["depth_km"],projection="natural earth"),use_container_width=True)
st.subheader("Event records")
st.dataframe(filtered,use_container_width=True,hide_index=True)
st.caption("This dashboard is an analytical demonstration, not an earthquake prediction or warning system.")
