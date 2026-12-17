"""Dagster wiring: three raw assets, the dbt project, the dashboard export, checks and a daily schedule.

Run locally with:  dagster dev -m recall_radar.definitions
"""
import os
import shutil
import sys
from pathlib import Path

import dagster as dg
import duckdb
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets, get_asset_key_for_model

from recall_radar import checks, export, ingest
from recall_radar.sources import SOURCES

os.environ.setdefault('RECALL_RADAR_DB', str(ingest.warehouse_path()))
# dbt is installed next to this interpreter; that folder is not always on PATH (a venv that was not activated)
_beside = [Path(sys.executable).parent / name for name in ('dbt.exe', 'dbt')]
DBT = next((str(path) for path in _beside if path.exists()), None) or shutil.which('dbt') or 'dbt'
dbt_project = DbtProject(project_dir=ingest.ROOT / 'dbt', profiles_dir=ingest.ROOT / 'dbt')
dbt_project.prepare_if_dev()


def _raw_asset(source):
    @dg.asset(name=source.name, key_prefix='raw', group_name='raw', kinds={'duckdb'},
              description=f'NHTSA flat file landed as text: {source.url}')
    def landed(context: dg.AssetExecutionContext):
        facts = ingest.refresh(source.name)
        context.log.info('%s: %s rows%s', source.name, facts['rows'], ' (unchanged, skipped)' if facts['skipped'] else '')
        return dg.MaterializeResult(metadata={
            'rows': facts['rows'], 'file': facts['file'] or '', 'nhtsa_last_modified': facts['last_modified'],
            'skipped_unchanged': facts['skipped']})
    return landed


def _volume_check(source):
    @dg.asset_check(asset=dg.AssetKey(['raw', source.name]), name='row_volume', blocking=True,
                    description='Fails when the file is empty or lost rows it used to have.')
    def volume():
        state = ingest._state().get(source.name, {})
        con = duckdb.connect(str(ingest.warehouse_path()), read_only=True)
        try:
            rows = con.execute(f'select count(*) from raw.{source.name}').fetchall()[0][0]
        finally:
            con.close()
        passed, why = checks.volume_verdict(rows, state.get('previous_rows'))
        return dg.AssetCheckResult(passed=passed, description=why, metadata={'rows': rows})
    return volume


def _freshness_check(source):
    @dg.asset_check(asset=dg.AssetKey(['raw', source.name]), name='source_freshness',
                    description='Warns when NHTSA has stopped republishing the file.')
    def fresh():
        modified = ingest._state().get(source.name, {}).get('last_modified', '')
        passed, why = checks.freshness_verdict(ingest.age_days(modified))
        return dg.AssetCheckResult(passed=passed, description=why, severity=dg.AssetCheckSeverity.WARN)
    return fresh


# the 2020-2024 file is closed history: NHTSA still re-issues it daily, but freshness is judged on the live files
raw_assets = [_raw_asset(s) for s in SOURCES]
asset_checks = [_volume_check(s) for s in SOURCES] + [_freshness_check(s) for s in SOURCES if '2020_2024' not in s.name]


@dbt_assets(manifest=dbt_project.manifest_path)
def warehouse(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    # `build` runs models and their dbt tests together, so a failed test stops downstream models
    yield from dbt.cli(['build'], context=context).stream()


@dg.asset(deps=[get_asset_key_for_model([warehouse], 'mart_summary'),
                get_asset_key_for_model([warehouse], 'mart_emerging'),
                get_asset_key_for_model([warehouse], 'mart_backtest_recalls')],
          group_name='dashboard', kinds={'json'})
def dashboard_data():
    """Aggregates the static dashboard reads (dashboard/data.json)."""
    data = export.write()
    summary = data['summary']
    return dg.MaterializeResult(metadata={
        'emerging_now': summary['emerging_now'], 'as_of_month': summary['as_of_month'],
        'precision_pct': summary['precision_pct'], 'sensitivity_pct': summary['sensitivity_pct']})


# DuckDB allows one writer, so the whole run stays in one process
daily_refresh = dg.define_asset_job('daily_refresh', selection=dg.AssetSelection.all(),
                                    executor_def=dg.in_process_executor)

defs = dg.Definitions(
    assets=[*raw_assets, warehouse, dashboard_data],
    asset_checks=asset_checks,
    jobs=[daily_refresh],
    # NHTSA republishes around 09:00-10:30 UTC
    schedules=[dg.ScheduleDefinition(job=daily_refresh, cron_schedule='0 12 * * *', execution_timezone='UTC')],
    resources={'dbt': DbtCliResource(project_dir=dbt_project, dbt_executable=DBT)},
)
