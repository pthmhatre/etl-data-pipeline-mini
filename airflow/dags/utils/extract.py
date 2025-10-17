
import os
import json
import requests
from datetime import datetime
from pathlib import Path

RAW_DIR = Path('/opt/airflow/dags') / 'data' / 'raw'

def fetch_api_data(execution_date: str) -> str:
    """Fetch JSON from API_URL and persist to a timestamped file.
    Returns the saved filepath string.
    Falls back to mock file if request fails.
    """
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    api_url = os.getenv('API_URL', '').strip()
    ts = datetime.fromisoformat(execution_date).strftime('%Y%m%d')
    outpath = RAW_DIR / f'api_response_{ts}.json'

    try:
        if not api_url:
            raise ValueError("API_URL not set")
        resp = requests.get(api_url, timeout=10)
        resp.raise_for_status()
        data = resp.json()
    except Exception as e:
        # Fallback to bundled mock file
        mock_path = Path('/opt/airflow/dags/data/raw/mock_api.json')
        with mock_path.open() as f:
            data = json.load(f)

    with outpath.open('w') as f:
        json.dump(data, f)
    return str(outpath)
