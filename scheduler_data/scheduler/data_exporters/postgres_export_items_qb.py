import os
import json
import psycopg2
from mage_ai.data_preparation.shared.secrets import get_secret_value
from psycopg2.extras import execute_values, Json
from pandas import DataFrame

if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter

REQUIRED_COLUMNS = {
    'id','payload','ingested_at_utc','extract_window_start_utc',
    'extract_window_end_utc','page_number','page_size','request_payload'
}

def _pg_creds():
    return {
        'host': get_secret_value('POSTGRES_HOST'),
        'port': get_secret_value('POSTGRES_PORT'),
        'dbname': get_secret_value('POSTGRES_DB'),
        'user': get_secret_value('POSTGRES_USER'),
        'password': get_secret_value('POSTGRES_PASSWORD'),
    }

@data_exporter
def export_data_to_postgres(df: DataFrame, **kwargs) -> None:
    if df is None or df.empty:
        print("DF items vacío; nada que exportar.")
        return

    missing = REQUIRED_COLUMNS - set(df.columns)
    if missing:
        raise ValueError(f"Faltan columnas requeridas: {missing}")

    creds = _pg_creds()
    schema = 'raw_data'
    table = 'qb_items'
    full_table = f'{schema}.{table}'

    create_sql = f"""
    CREATE SCHEMA IF NOT EXISTS {schema};
    CREATE TABLE IF NOT EXISTS {full_table} (
        id TEXT PRIMARY KEY,
        payload JSONB NOT NULL,
        ingested_at_utc TIMESTAMPTZ NOT NULL,
        extract_window_start_utc TIMESTAMPTZ NOT NULL,
        extract_window_end_utc TIMESTAMPTZ NOT NULL,
        page_number INT NOT NULL,
        page_size INT NOT NULL,
        request_payload TEXT NOT NULL
    );
    """

    upsert_sql = f"""
    INSERT INTO {full_table} (
        id, payload, ingested_at_utc,
        extract_window_start_utc, extract_window_end_utc,
        page_number, page_size, request_payload
    ) VALUES %s
    ON CONFLICT (id) DO UPDATE SET
        payload = EXCLUDED.payload,
        ingested_at_utc = EXCLUDED.ingested_at_utc,
        extract_window_start_utc = EXCLUDED.extract_window_start_utc,
        extract_window_end_utc = EXCLUDED.extract_window_end_utc,
        page_number = EXCLUDED.page_number,
        page_size = EXCLUDED.page_size,
        request_payload = EXCLUDED.request_payload;
    """

    print("[DEBUG] Primeras IDs items:", df['id'].head().tolist())

    records = []
    for _, r in df.iterrows():
        payload_obj = json.loads(r['payload']) if isinstance(r['payload'], str) else r['payload']
        records.append((
            r['id'],
            Json(payload_obj),
            r['ingested_at_utc'],
            r['extract_window_start_utc'],
            r['extract_window_end_utc'],
            int(r['page_number']),
            int(r['page_size']),
            r['request_payload'],
        ))

    conn = psycopg2.connect(**creds)
    try:
        with conn.cursor() as cur:
            cur.execute(create_sql)
            execute_values(cur, upsert_sql, records, page_size=1000)
        conn.commit()
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {full_table};")
            total = cur.fetchone()[0]
        print(f"Upsert items OK: {len(records)} procesadas. Total tabla: {total}")
    except Exception as e:
        conn.rollback()
        print("Error upsert items:", e)
        raise
    finally:
        conn.close()