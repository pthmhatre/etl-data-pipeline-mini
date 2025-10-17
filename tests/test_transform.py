
import json
from airflow.dags.utils.transform import transform_to_kpis

def test_transform_basic(tmp_path, monkeypatch):
    # Prepare mock raw file
    raw = [
        {"id": 1, "completed": True},
        {"id": 2, "completed": False},
        {"id": 3, "completed": True},
    ]
    p = tmp_path / "raw.json"
    p.write_text(json.dumps(raw))

    out_csv = transform_to_kpis(str(p))
    assert out_csv.endswith('daily_kpis.csv')
