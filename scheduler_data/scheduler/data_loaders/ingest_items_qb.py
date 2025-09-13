import requests
import pandas as pd
import time
import json
from datetime import datetime, timezone
from mage_ai.data_preparation.shared.secrets import get_secret_value

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test


def _fetch_qb_items(realm_id, access_token, base_url, minor_version, page_size=100):
    headers = {
        'Authorization': f'Bearer {access_token}',
        'Accept': 'application/json',
        'Content-Type': 'application/text'
    }
    url = f"{base_url.rstrip('/')}/v3/company/{realm_id}/query"

    extraction_start = datetime.utcnow().replace(tzinfo=timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    rows = []
    start_position = 1
    page_number = 1
    max_retries = 5

    while True:
        query = f"SELECT * FROM Item STARTPOSITION {start_position} MAXRESULTS {page_size}"
        retry_delay = 1
        items = []

        for attempt in range(max_retries):
            try:
                print(f"[QB Items] Page {page_number} StartPos {start_position}")
                resp = requests.post(
                    f"{url}?minorversion={minor_version}",
                    headers=headers,
                    data=query,
                    timeout=60
                )
                resp.raise_for_status()
                data = resp.json()
                items = data.get('QueryResponse', {}).get('Item', [])
                break
            except requests.exceptions.RequestException as e:
                print(f"Error API (intento {attempt+1}/{max_retries}): {e}")
                if attempt < max_retries - 1:
                    time.sleep(retry_delay)
                    retry_delay *= 2
                else:
                    print("Máximo de reintentos alcanzado para esta página.")

        extraction_end = datetime.utcnow().replace(tzinfo=timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')

        if items:
            for it in items:
                iid = it.get('Id')
                if not iid:
                    continue
                rows.append({
                    'id': iid,
                    'payload': json.dumps(it),
                    'extract_window_start_utc': extraction_start,
                    'extract_window_end_utc': extraction_end,
                    'page_number': page_number,
                    'page_size': page_size,
                    'request_payload': query,
                })

        if not items or len(items) < page_size:
            break

        start_position += page_size
        page_number += 1

    # Ingest timestamp único
    run_ingested = datetime.utcnow().replace(tzinfo=timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    for r in rows:
        r['ingested_at_utc'] = run_ingested

    return rows


@data_loader
def load_data(qb_tokens, *args, **kwargs):
    access_token = qb_tokens['access_token']
    realm_id = get_secret_value('qb_realm_id')
    minor_version = 75
    base_url = 'https://sandbox-quickbooks.api.intuit.com'

    raw_rows = _fetch_qb_items(
        realm_id=realm_id,
        access_token=access_token,
        base_url=base_url,
        minor_version=minor_version,
        page_size=100,
    )

    if not raw_rows:
        print("No se obtuvieron items.")
        return pd.DataFrame()

    df = pd.DataFrame(raw_rows)
    print(f"Total items: {len(df)}")
    return df


@test
def test_output(output, *args) -> None:
    assert output is not None, 'The output is undefined'