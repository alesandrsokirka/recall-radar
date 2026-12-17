"""Download NHTSA flat files and land them, untyped, in the raw layer.

Design rules:
* Idempotent: a file is downloaded again only when NHTSA's Last-Modified changes.
* Schema drift stops the load: every line must have exactly the documented number of fields.
* Reconciled: rows landed must equal lines in the file, or the load fails.
* Raw stays raw: every column is text; typing and cleaning happen in dbt.
"""
import email.utils
import json
import logging
import os
import time
import zipfile
from pathlib import Path

import duckdb
import requests

from recall_radar.sources import BY_NAME, Source

log = logging.getLogger('recall_radar.ingest')
ROOT = Path(__file__).resolve().parents[1]
DATA = Path(os.environ.get('RECALL_RADAR_DATA', ROOT / 'data'))
HEADERS = {'User-Agent': 'recall-radar (public-data research pipeline)'}


class SchemaDrift(Exception):
    """NHTSA changed the file layout; a person should look before anything is loaded."""


def warehouse_path():
    return Path(os.environ.get('RECALL_RADAR_DB', DATA / 'recall_radar.duckdb'))


def _state():
    path = DATA / 'state.json'
    return json.loads(path.read_text(encoding='utf-8')) if path.exists() else {}


def _save_state(state):
    DATA.mkdir(parents=True, exist_ok=True)
    (DATA / 'state.json').write_text(json.dumps(state, indent=2, sort_keys=True), encoding='utf-8')


def remote_modified(source: Source, session=requests):
    response = session.head(source.url, headers=HEADERS, timeout=(10, 30), allow_redirects=True)
    response.raise_for_status()
    return response.headers.get('Last-Modified', '')


def download(source: Source, session=requests):
    """Fetch the zip if it changed. Returns (zip_path, last_modified, downloaded?)."""
    target = DATA / 'downloads' / f'{source.name}.zip'
    modified = remote_modified(source, session)
    state = _state()
    if target.exists() and modified and state.get(source.name, {}).get('last_modified') == modified:
        return target, modified, False
    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_suffix('.part')
    with session.get(source.url, headers=HEADERS, timeout=(10, 120), stream=True) as response:
        response.raise_for_status()
        with open(partial, 'wb') as out:
            for chunk in response.iter_content(1 << 20):
                out.write(chunk)
    partial.replace(target)
    return target, modified, True


def check_layout(text_path, expected, sample=None):
    """Count lines and confirm each has the documented number of tab-separated fields."""
    lines = 0
    with open(text_path, encoding='utf-8', errors='replace', newline='') as handle:
        for line in handle:
            lines += 1
            width = line.count('\t') + 1
            if width != expected:
                raise SchemaDrift(f'{Path(text_path).name} line {lines}: {width} fields, layout documents {expected}')
            if sample and lines >= sample:
                break
    return lines


def land(source: Source, zip_path, modified='', connection=None):
    """Unzip, verify the layout and replace the raw table. Returns load facts for checks."""
    work = DATA / 'tmp'
    work.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(zip_path) as archive:
        member = max(archive.infolist(), key=lambda m: m.file_size)
        text_path = Path(archive.extract(member, work))
    try:
        lines = check_layout(text_path, len(source.columns))
        con = connection or duckdb.connect(str(warehouse_path()))
        con.execute('CREATE SCHEMA IF NOT EXISTS raw')
        columns = ', '.join(f"'{c}': 'VARCHAR'" for c in source.columns)
        kept = ', '.join(c for c in source.columns if c not in source.dropped)
        con.execute(f"""
            CREATE OR REPLACE TABLE raw.{source.name} AS
            SELECT {kept}, '{member.filename}' AS _source_file, '{modified}' AS _source_modified,
                   now() AS _loaded_at
            FROM read_csv('{text_path.as_posix()}', delim='\t', header=false, quote='', escape='',
                          columns={{{columns}}}, encoding='utf-8', ignore_errors=false, null_padding=false,
                          strict_mode=false)""")
        rows = con.execute(f'SELECT count(*) FROM raw.{source.name}').fetchone()[0]
        if connection is None:
            con.close()
    finally:
        text_path.unlink(missing_ok=True)
    if rows != lines:
        raise SchemaDrift(f'{source.name}: file has {lines} lines but {rows} rows landed')
    state = _state()
    previous = state.get(source.name, {}).get('rows')
    state[source.name] = {'last_modified': modified, 'rows': rows, 'previous_rows': previous,
                          'loaded_at': time.time(), 'file': member.filename}
    _save_state(state)
    return {'rows': rows, 'lines': lines, 'file': member.filename, 'last_modified': modified}


def age_days(last_modified, now=None):
    """How old NHTSA's file is, in days (None when the header is missing)."""
    if not last_modified:
        return None
    stamp = email.utils.parsedate_to_datetime(last_modified).timestamp()
    return ((now or time.time()) - stamp) / 86400


def refresh(name, force=False):
    """Download-if-changed and land one source. Skips the reload when nothing changed."""
    source = BY_NAME[name]
    zip_path, modified, fresh = download(source)
    state = _state().get(name, {})
    con = duckdb.connect(str(warehouse_path()))
    try:
        exists = con.execute("SELECT count(*) FROM information_schema.tables WHERE table_schema='raw' AND table_name=?",
                             [name]).fetchone()[0]
    finally:
        con.close()
    if not fresh and exists and not force and state.get('rows'):
        return {'rows': state['rows'], 'lines': state['rows'], 'file': state.get('file'), 'last_modified': modified,
                'skipped': True}
    return {**land(source, zip_path, modified), 'skipped': False}
