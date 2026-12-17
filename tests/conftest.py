"""A tiny synthetic NHTSA: three vehicle lines with known behaviour, pushed through the real ingest and dbt code."""
import datetime
import os
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

from recall_radar import ingest
from recall_radar.sources import BY_NAME, COMPLAINT_COLUMNS, RECALL_COLUMNS

ROOT = Path(__file__).resolve().parents[1]


def complaint(row_id, odino, make, model, component, received, prod_type='V', crash='N'):
    row = dict.fromkeys(COMPLAINT_COLUMNS, '')
    row.update(cmplid=str(row_id), odino=str(odino), mfr_name=f'{make} MOTORS', maketxt=make, modeltxt=model,
               yeartxt='2022', crash=crash, fire='N', injured='0', deaths='0', compdesc=component,
               ldate=received.strftime('%Y%m%d'), faildate=received.strftime('%Y%m%d'), prod_type=prod_type,
               cdescr='synthetic complaint', city='Nowhere', vin='SYNTHETIC00')
    return '\t'.join(row[c] for c in COMPLAINT_COLUMNS)


def recall(row_id, campaign, make, model, component, reported, units=1000):
    row = dict.fromkeys(RECALL_COLUMNS, '')
    row.update(record_id=str(row_id), campno=campaign, maketxt=make, modeltxt=model, yeartxt='2022',
               compname=component, mfgname=f'{make} MOTORS', rcltypecd='V', potaff=str(units),
               rcdate=reported.strftime('%Y%m%d'), desc_defect='synthetic defect', do_not_drive='No', park_outside='No')
    return '\t'.join(row[c] for c in RECALL_COLUMNS)


def months(first, last):
    current = first
    while current <= last:
        yield current
        current = (current.replace(day=28) + datetime.timedelta(days=4)).replace(day=1)


def synthetic_complaints():
    """ALPHA spikes before its recall; BRAVO is steady; CHARLIE is spiking right now with no recall."""
    rows, n = [], 0
    spike = {datetime.date(2023, 9, 1), datetime.date(2023, 10, 1), datetime.date(2023, 11, 1)}
    recent = {datetime.date(2024, 3, 1), datetime.date(2024, 4, 1), datetime.date(2024, 5, 1)}
    for month in months(datetime.date(2021, 1, 1), datetime.date(2024, 6, 1)):
        plan = [('ALPHA', 'STEERING:COLUMN', 20 if month in spike else 2),
                ('BRAVO', 'ENGINE', 5),
                ('CHARLIE', 'SERVICE BRAKES:HYDRAULIC', 12 if month in recent else 1)]
        for model, component, count in plan:
            for i in range(count):
                n += 1
                rows.append((month, complaint(n, 100000 + n, 'TESTCAR', model, component, month + datetime.timedelta(days=i % 20))))
    n += 1  # a tire complaint: must be left out of the vehicle analysis
    rows.append((datetime.date(2023, 5, 1), complaint(n, 100000 + n, 'TESTCAR', 'ALPHA', 'TIRES', datetime.date(2023, 5, 3), prod_type='T')))
    return rows


@pytest.fixture(scope='session')
def warehouse(tmp_path_factory):
    """Land the synthetic files with the real ingest code, then run the real dbt project on them."""
    home = tmp_path_factory.mktemp('radar')
    db = home / 'test.duckdb'
    patch = pytest.MonkeyPatch()
    patch.setattr(ingest, 'DATA', home)
    patch.setenv('RECALL_RADAR_DB', str(db))
    rows = synthetic_complaints()
    early = [text for month, text in rows if month.year <= 2023]
    late = [text for month, text in rows if month.year > 2023]
    late.append(early[0])  # the same complaint row re-issued in the second file must not double count
    recalls = [recall(1, '24V001000', 'TESTCAR', 'ALPHA', 'STEERING:COLUMN', datetime.date(2024, 1, 15), units=50000),
               recall(2, '23V002000', 'TESTCAR', 'BRAVO', 'ENGINE', datetime.date(2023, 12, 5))]
    facts = {}
    for name, lines in (('complaints_2020_2024', early), ('complaints_2025_2026', late), ('recalls_post_2010', recalls)):
        archive = home / f'{name}.zip'
        with zipfile.ZipFile(archive, 'w') as z:
            z.writestr(f'{name}.txt', '\r\n'.join(lines) + '\r\n')
        facts[name] = ingest.land(BY_NAME[name], archive, 'Mon, 01 Jul 2024 10:00:00 GMT')
    dbt = next(p for p in (Path(sys.executable).parent / 'dbt.exe', Path(sys.executable).parent / 'dbt') if p.exists())
    result = subprocess.run([str(dbt), 'build', '--profiles-dir', '.', '--target-path', str(home / 'target'),
                             '--log-path', str(home / 'logs')], cwd=ROOT / 'dbt', capture_output=True, text=True,
                            env={**os.environ, 'RECALL_RADAR_DB': str(db)})
    yield {'db': db, 'home': home, 'facts': facts, 'dbt': result, 'expected_rows': len(early) + len(late)}
    patch.undo()
