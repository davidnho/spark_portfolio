# Global Earthquake Analytics | Apache Spark

An end-to-end PySpark portfolio project using the public USGS earthquake catalog.

## Explore and run
- **Kaggle:** [Create a Kaggle Notebook](https://www.kaggle.com/code), import `notebooks/Global_Earthquake_Analytics.ipynb`, enable Internet in Notebook Settings, then Run All.
- **Google Colab:** [Open this notebook in Colab](https://colab.research.google.com/github/davidnho/spark_portfolio/blob/master/notebooks/Global_Earthquake_Analytics.ipynb).
- **Dashboard:** Run the pipeline, then launch the Streamlit app (instructions below).

## Architecture
1. **Bronze:** Raw USGS event records.
2. **Silver:** Deduplicated records, normalized timestamps, magnitude/depth bands, coordinate and required-field validation.
3. **Gold:** Monthly, magnitude-band and depth-band aggregates, plus a strongest-events extract.

## Run locally
Python 3.10+ recommended.

```bash
pip install -r requirements.txt
python src/pipeline.py --start-date 2025-01-01 --end-date 2025-12-31
streamlit run dashboard/app.py
```

Outputs are written to `data/bronze`, `data/silver` and `data/gold`.

## Data
USGS FDSN Event Web Service: https://earthquake.usgs.gov/fdsnws/event/1/  
Catalog: https://earthquake.usgs.gov/earthquakes/search/

No API key is required for basic catalog queries. The demo query is bounded to 20,000 events. Follow USGS service guidance and avoid excessive requests.

## Portfolio challenge
Change the date range or minimum magnitude and compare event counts, monthly patterns and depth distributions. Explain how the results change.

## Limitations
Earthquake catalog entries may be revised. Magnitude types are not perfectly interchangeable. This is an analytics demonstration, not an earthquake prediction or warning system.
