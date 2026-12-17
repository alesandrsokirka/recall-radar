"""The Dagster wiring loads and says what the README says it does."""
import dagster as dg


def test_definitions_load_with_schedule_and_checks():
    from recall_radar.definitions import defs
    dg.Definitions.validate_loadable(defs)
    repo = defs.get_repository_def()
    assert repo.get_schedule_def('daily_refresh_schedule').cron_schedule == '0 12 * * *'
    keys = {k.to_user_string() for k in repo.assets_defs_by_key}
    assert {'raw/complaints_2020_2024', 'raw/complaints_2025_2026', 'raw/recalls_post_2010',
            'marts/mart_emerging', 'dashboard_data'} <= keys
    checks = {(c.asset_key.to_user_string(), c.name) for c in repo.asset_checks_defs_by_key}
    assert ('raw/recalls_post_2010', 'row_volume') in checks
    assert ('raw/complaints_2025_2026', 'source_freshness') in checks
