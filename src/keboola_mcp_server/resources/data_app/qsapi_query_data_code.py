# ### INJECTED_CODE ####
# ### QUERY DATA FUNCTION ####
import os
import re
import time

import httpx
import pandas as pd

_RESULTS_PAGE_SIZE = 500

# The Query Service renders BigQuery TIMESTAMP values through Go's default formatting, e.g.
# "2024-01-02 03:04:05 +0000 UTC", which pd.to_datetime cannot parse (NaT with errors='coerce',
# an error without). Rewrite it to ISO 8601 so the usual pd.to_datetime conversions work.
_GO_TIMESTAMP_RE = re.compile(
    r'^(\d{4}-\d{2}-\d{2}) (\d{2}:\d{2}:\d{2})(?:\.(\d+))? ([+-])(\d{2})(\d{2}) [A-Za-z][A-Za-z0-9_/]*$'
)


# BigQuery DATETIME values arrive as civil.DateTime.String(), e.g. "2024-01-02T03:04:05" for whole
# seconds and "2024-01-02T03:04:05.123456789" otherwise (nine fraction digits). The same mixed-shape
# problem as with TIMESTAMP applies, so these are padded to a fixed fraction width too.
_GO_DATETIME_RE = re.compile(r'^(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2}:\d{2})(?:\.(\d+))?$')

# Go trims trailing zeros, so one column can mix "03:04:05", "03:04:05.5" and "03:04:05.123456", and
# pd.to_datetime infers the format from the first value, turning differently shaped ones into NaT.
# Fixing every fraction at six digits makes the width uniform and keeps the value parseable by
# datetime.strptime('%f'), which accepts at most six; sub-microsecond digits are dropped.
_FRACTION_DIGITS = 6


def _normalize_timestamp_value(value):
    if isinstance(value, str):
        match = _GO_TIMESTAMP_RE.match(value)
        if match:
            date, time_part, fraction, sign, hours, minutes = match.groups()
            fraction = (fraction or '').ljust(_FRACTION_DIGITS, '0')[:_FRACTION_DIGITS]
            return f'{date}T{time_part}.{fraction}{sign}{hours}:{minutes}'
    return value


def _normalize_datetime_value(value):
    if isinstance(value, str):
        match = _GO_DATETIME_RE.match(value)
        if match:
            date, time_part, fraction = match.groups()
            fraction = (fraction or '').ljust(_FRACTION_DIGITS, '0')[:_FRACTION_DIGITS]
            return f'{date}T{time_part}.{fraction}'
    return value


# Keyed by the column type the Query Service reports. BigQuery reports exactly TIMESTAMP and DATETIME;
# Snowflake reports TIMESTAMP_NTZ/LTZ/TZ, which are left alone. Text columns are never rewritten, even
# when their values look like timestamps.
_COLUMN_NORMALIZERS = {
    'TIMESTAMP': _normalize_timestamp_value,
    'DATETIME': _normalize_datetime_value,
}


def query_data(query: str) -> pd.DataFrame:
    branch_id = os.environ.get('BRANCH_ID')
    workspace_id = os.environ.get('WORKSPACE_ID')
    token = os.environ.get('KBC_TOKEN')
    kbc_url = os.environ.get('KBC_URL')

    if not branch_id or not workspace_id or not token or not kbc_url:
        raise RuntimeError('Missing required environment variables: BRANCH_ID, WORKSPACE_ID, KBC_TOKEN, KBC_URL.')

    query_service_url = kbc_url.replace('connection.', 'query.', 1).rstrip('/') + '/api/v1'

    # Support both bearer tokens and storage tokens
    if token.startswith('Bearer '):
        headers = {
            'Authorization': token,
            'Accept': 'application/json',
        }
    else:
        headers = {
            'X-StorageAPI-Token': token,
            'Accept': 'application/json',
        }

    timeout = httpx.Timeout(connect=10.0, read=60.0, write=10.0, pool=None)
    limits = httpx.Limits(max_keepalive_connections=5, max_connections=10)
    with httpx.Client(timeout=timeout, limits=limits) as client:
        response = client.post(
            f'{query_service_url}/branches/{branch_id}/workspaces/{workspace_id}/queries',
            json={'statements': [query]},
            headers=headers,
        )
        response.raise_for_status()
        submission = response.json()
        job_id = submission.get('queryJobId')
        if not job_id:
            raise RuntimeError('Query Service did not return a job identifier.')

        start_ts = time.monotonic()
        while True:
            status_response = client.get(
                f'{query_service_url}/queries/{job_id}',
                headers=headers,
            )
            status_response.raise_for_status()
            job_info = status_response.json()
            status = job_info.get('status')
            if status in {'completed', 'failed', 'canceled'}:
                break
            if time.monotonic() - start_ts > 300:  # 5 minutes
                raise TimeoutError(f'Timed out waiting for query "{job_id}" to finish.')
            time.sleep(1)

        statements = job_info.get('statements') or []
        if not statements:
            raise RuntimeError('Query Service returned no statements for the executed query.')
        statement_id = statements[0]['id']

        columns: list[str] = []
        column_types: list[str] = []
        all_rows: list[list[str]] = []
        offset = 0
        total_rows = None

        while True:
            results_response = client.get(
                f'{query_service_url}/queries/{job_id}/{statement_id}/results',
                headers=headers,
                params={'offset': offset, 'pageSize': _RESULTS_PAGE_SIZE},
            )
            results_response.raise_for_status()
            results = results_response.json()

            if results.get('status') != 'completed':
                raise ValueError(f'Error when executing query "{query}": {results.get("message")}.')

            if not columns:
                columns = [col['name'] for col in results.get('columns', [])]
                column_types = [str(col.get('type') or '').upper() for col in results.get('columns', [])]
                total_rows = results.get('numberOfRows')

            page_rows = results.get('data', [])
            if not page_rows:
                break

            all_rows.extend(page_rows)
            offset += len(page_rows)

            if total_rows is not None:
                if offset >= total_rows:
                    break
            elif len(page_rows) < _RESULTS_PAGE_SIZE:
                break

        normalizers = [_COLUMN_NORMALIZERS.get(column_type) for column_type in column_types]
        data_rows = [
            {
                name: normalizer(value) if normalizer else value
                for name, normalizer, value in zip(columns, normalizers, row)
            }
            for row in all_rows
        ]
        return pd.DataFrame(data_rows)


# ### END_OF_INJECTED_CODE ####
