"""End to end on synthetic data: the answers are known in advance, so the SQL can be proved right."""
import duckdb
import pytest

from recall_radar import export


@pytest.fixture()
def con(warehouse):
    connection = duckdb.connect(str(warehouse['db']), read_only=True)
    yield connection
    connection.close()


def one(con, sql):
    return con.execute(sql).fetchall()[0]


def test_dbt_build_and_all_data_tests_pass(warehouse):
    assert warehouse['dbt'].returncode == 0, warehouse['dbt'].stdout[-3000:]


def test_every_line_lands_in_raw(warehouse):
    assert all(f['rows'] == f['lines'] for f in warehouse['facts'].values())
    assert sum(f['rows'] for n, f in warehouse['facts'].items() if n.startswith('complaints')) == warehouse['expected_rows']


def test_private_columns_never_reach_the_warehouse(con):
    columns = {r[0] for r in con.execute("select column_name from information_schema.columns where table_name like 'complaints_%'").fetchall()}
    assert not columns & {'city', 'vin', 'dealer_name', 'dealer_tel', 'vehicle_operator'}


def test_reissued_row_counts_once_and_tires_are_left_out(con, warehouse):
    staged = one(con, 'select count(*), count(distinct complaint_row_id) from staging.stg_complaints')
    assert staged[0] == staged[1] == warehouse['expected_rows'] - 2   # minus the duplicate and the tire row
    assert one(con, "select count(*) from staging.stg_complaints where component_group = 'TIRES'")[0] == 0


def test_component_group_is_the_part_before_the_colon(con):
    groups = {r[0] for r in con.execute('select distinct component_group from staging.stg_complaints').fetchall()}
    assert groups == {'STEERING', 'ENGINE', 'SERVICE BRAKES'}


def test_quiet_months_are_zero_not_missing(con):
    months = one(con, "select count(*) from intermediate.int_signal_monthly where model = 'ALPHA'")[0]
    assert months == 42   # Jan 2021 .. Jun 2024, one row each


def test_spike_is_flagged_in_the_month_it_starts(con):
    row = one(con, """select min(month), max(month) from intermediate.int_signal_monthly
                      where model = 'ALPHA' and is_flagged""")
    assert str(row[0]) == '2023-09-01'
    # Sep: recent 24 vs baseline 6 per window -> 24 / (6 + 1)
    ratio = one(con, "select spike_ratio from intermediate.int_signal_monthly where model = 'ALPHA' and month = '2023-09-01'")[0]
    assert ratio == pytest.approx(24 / 7)


def test_steady_series_is_never_flagged(con):
    assert one(con, "select count(*) from intermediate.int_signal_monthly where model = 'BRAVO' and is_flagged")[0] == 0


def test_as_of_is_the_last_complete_month(con):
    assert str(one(con, 'select as_of_month from marts.mart_as_of')[0]) == '2024-05-01'


def test_emerging_lists_only_the_current_spike_without_a_recall(con):
    rows = con.execute('select model, component_group, recent_complaints, last_recall_date from marts.mart_emerging').fetchall()
    assert rows == [('CHARLIE', 'SERVICE BRAKES', 36, None)]


def test_backtest_credits_the_flag_that_came_before_the_recall(con):
    rows = dict((r[0], r[1:]) for r in con.execute(
        'select model, flagged_before, lead_months from marts.mart_backtest_recalls').fetchall())
    assert rows['ALPHA'] == (True, 4)      # flagged Sep 2023, recalled Jan 2024
    assert rows['BRAVO'] == (False, None)


def test_alert_is_counted_as_followed_by_recall(con):
    row = one(con, "select recall_followed, is_echo from marts.mart_backtest_alerts where model = 'ALPHA' and alert_month = '2023-09-01'")
    assert row == (True, False)


def test_summary_numbers_come_from_the_marts(con):
    summary = dict(zip([d[0] for d in con.execute('select * from marts.mart_summary').description],
                       one(con, 'select * from marts.mart_summary')))
    assert summary['emerging_now'] == 1
    assert (summary['recalls_judged'], summary['recalls_flagged_before']) == (2, 1)
    assert summary['sensitivity_pct'] == 50.0


def test_export_has_no_complaint_text(con):
    data = export.build(con)
    assert data['summary']['emerging_now'] == 1 and data['emerging'][0]['model'] == 'CHARLIE'
    assert len(data['emerging'][0]['complaints_24m']) == 24
    assert data['catches'][0]['campaign_id'] == '24V001000' and data['catches'][0]['series']
    assert 'synthetic complaint' not in str(data)
