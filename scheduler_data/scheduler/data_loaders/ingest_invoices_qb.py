import requests
import pandas as pd
import time
import json
from datetime import datetime, timedelta, timezone
from mage_ai.data_preparation.shared.secrets import get_secret_value

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test



def _fetch_qb_data(realm_id, access_token, base_url, minor_version,
                   start_date: str, end_date: str, chunk_days: int = 1):
    headers = {
        'Authorization': f'Bearer {access_token}',
        'Accept': 'application/json',
        'Content-Type': 'application/text'
    }
    url = f"{base_url.rstrip('/')}/v3/company/{realm_id}/query"

    rows = []
    start_dt = datetime.fromisoformat(start_date)
    end_dt = datetime.fromisoformat(end_date)
    current_start = start_dt
    page_size = 100

    while current_start < end_dt:
        current_end = min(current_start + timedelta(days=chunk_days), end_dt)
        window_start_str = current_start.replace(tzinfo=timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
        window_end_str = current_end.replace(tzinfo=timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')

        start_position = 1
        page_number = 1

        while True:
            query = (
                f"SELECT * FROM Invoice "
                f"WHERE TxnDate >= '{window_start_str}' AND TxnDate < '{window_end_str}' "
                f"STARTPOSITION {start_position} MAXRESULTS {page_size}"
            )

            max_retries = 5
            retry_delay = 1
            invoices = []

            for attempt in range(max_retries):
                try:
                    print(f"[QB] URL: {url} | Page: {page_number} | StartPos: {start_position}")
                    response = requests.post(
                        f"{url}?minorversion={minor_version}",
                        headers=headers,
                        data=query,
                        timeout=60
                    )
                    response.raise_for_status()
                    data = response.json()
                    invoices = data.get('QueryResponse', {}).get('Invoice', [])
                    break
                except requests.exceptions.RequestException as e:
                    print(f"Error API (intento {attempt+1}/{max_retries}): {e}")
                    if attempt < max_retries - 1:
                        time.sleep(retry_delay)
                        retry_delay *= 2
                    else:
                        print("Máximo de reintentos alcanzado; se continúa con siguiente tramo.")

            if invoices:
                for inv in invoices:
                    inv_id = inv.get('Id')
                    rows.append({
                        'id': inv_id,
                        'payload': json.dumps(inv), 
                        'extract_window_start_utc': window_start_str,
                        'extract_window_end_utc': window_end_str,
                        'page_number': page_number,
                        'page_size': page_size,
                        'request_payload': query
                    })

            # Paginación QuickBooks: si devuelve menos que page_size ya no hay más
            if not invoices or len(invoices) < page_size:
                break

            start_position += page_size
            page_number += 1

        current_start = current_end

    return rows



@data_loader
def load_data(qb_tokens,*args, **kwargs):
    """
    Template code for loading data from any source.

    Returns:
        Anything (e.g. data frame, dictionary, array, int, str, etc.)
    """
    access_token = qb_tokens["access_token"]
    

    realm_id = get_secret_value('qb_realm_id')
    minor_version = 75
    base_url = 'https://sandbox-quickbooks.api.intuit.com'

    fecha_inicio = kwargs['fecha_inicio']
    fecha_fin = kwargs['fecha_fin']
    chunk_days = 180

    if not fecha_inicio or not fecha_fin:
        fecha_inicio = '2023-09-11'
        fecha_fin = '2025-09-11'

    # Normalizamos a formato ISO para fromisoformat
    if len(fecha_inicio) == 10:
        fecha_inicio = fecha_inicio + "T00:00:00"
    if len(fecha_fin) == 10:
        fecha_fin = fecha_fin + "T00:00:00"

    invoices = _fetch_qb_data(
        realm_id=realm_id,
        access_token=access_token,
        base_url=base_url,
        minor_version=minor_version,
        start_date=fecha_inicio,
        end_date=fecha_fin,
        chunk_days=chunk_days,
    )

    df = pd.DataFrame(invoices)
    # Timestamp de ingestión (una sola marca por corrida)
    ingested_at = datetime.utcnow().replace(tzinfo=timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    df['ingested_at_utc'] = ingested_at

    print(f"Total facturas: {len(df)}")
    return df


@test
def test_output(output, *args) -> None:
    """
    Template code for testing the output of the block.
    """
    assert output is not None, 'The output is undefined'
