"""Write the small JSON file the static dashboard reads. Aggregates only: no complaint text leaves the warehouse."""
import datetime
import json
from pathlib import Path

import duckdb

from recall_radar.ingest import ROOT, warehouse_path

OUT = ROOT / 'dashboard' / 'data.json'


def _rows(con, sql, params=None):
    cur = con.execute(sql, params or [])
    names = [d[0] for d in cur.description]
    return [dict(zip(names, row)) for row in cur.fetchall()]


def _plain(value):
    if isinstance(value, (datetime.date, datetime.datetime)):
        return value.isoformat()[:10]
    if hasattr(value, 'is_integer'):
        return float(value)
    return float(value) if type(value).__name__ == 'Decimal' else value


def build(con):
    summary = _rows(con, 'select * from marts.mart_summary')[0]
    emerging = _rows(con, """
        select make, model, component_group, recent_complaints, baseline_per_window, spike_ratio, recent_severe,
               last_recall_date, complaints_24m
        from marts.mart_emerging order by spike_ratio desc limit 25""")
    # the biggest recalls the signal flagged first, one vehicle line per campaign
    catches = _rows(con, """
        select campaign_id, make, model, component_group, report_date, first_flag_month, lead_months,
               complaints_before, units_affected
        from marts.mart_backtest_recalls
        where flagged_before
        qualify row_number() over (partition by campaign_id order by complaints_before desc) = 1
        order by units_affected desc nulls last limit 8""")
    for catch in catches:
        catch['series'] = _rows(con, """
            select month, complaints, is_flagged from intermediate.int_signal_monthly
            where make = ? and model = ? and component_group = ?
              and month >= ?::date - interval 30 month and month <= ?::date + interval 6 month
            order by month""", [catch['make'], catch['model'], catch['component_group'],
                                catch['report_date'], catch['report_date']])
    data = {'generated_at': datetime.datetime.now(datetime.timezone.utc).isoformat(timespec='seconds'),
            'summary': summary, 'emerging': emerging, 'catches': catches}
    return json.loads(json.dumps(data, default=_plain))


def write(path=OUT, db=None):
    con = duckdb.connect(str(db or warehouse_path()), read_only=True)
    try:
        data = build(con)
    finally:
        con.close()
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text(json.dumps(data, indent=1), encoding='utf-8')
    return data


if __name__ == '__main__':
    result = write()
    print(f"wrote {OUT} ({len(result['emerging'])} emerging, {len(result['catches'])} catches)")
