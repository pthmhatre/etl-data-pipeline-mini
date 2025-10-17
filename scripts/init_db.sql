
-- Creates analytics table if not exists (Airflow DAG also ensures it)
CREATE TABLE IF NOT EXISTS daily_kpis (
  record_count INTEGER,
  completed_count INTEGER,
  completion_rate DOUBLE PRECISION
);
