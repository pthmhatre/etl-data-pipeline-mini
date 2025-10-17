
import json
from pathlib import Path
import pandas as pd

PROCESSED_DIR = Path('/opt/airflow/dags') / 'data' / 'processed'

def transform_to_kpis(raw_file: str) -> str:
    """Read raw JSON list of objects, compute basic KPIs, and save CSV."""
    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)

    with open(raw_file) as f:
        raw = json.load(f)

    df = pd.DataFrame(raw)
    # Generic KPIs for demo
    kpis = {
        'record_count': len(df),
    }
    # If JSONPlaceholder todos shape, compute completion rate
    if {'completed'}.issubset(df.columns):
        kpis['completed_count'] = int(df['completed'].sum())
        kpis['completion_rate'] = float(df['completed'].mean())

    kpi_df = pd.DataFrame([kpis])
    out_csv = PROCESSED_DIR / 'daily_kpis.csv'
    kpi_df.to_csv(out_csv, index=False)
    return str(out_csv)
