import zipfile

import duckdb
import pytest

from recall_radar import checks, ingest
from recall_radar.sources import BY_NAME, COMPLAINT_COLUMNS, RECALL_COLUMNS, SOURCES, Source


@pytest.fixture()
def home(tmp_path, monkeypatch):
    monkeypatch.setattr(ingest, 'DATA', tmp_path)
    monkeypatch.setenv('RECALL_RADAR_DB', str(tmp_path / 'w.duckdb'))
    return tmp_path


def archive(path, lines):
    with zipfile.ZipFile(path, 'w') as z:
        z.writestr('file.txt', '\r\n'.join(lines) + '\r\n')
    return path


SMALL = Source('small', 'https://example.invalid/small.zip', ['a', 'b', 'c'], dropped=['c'])


def test_layouts_match_nhtsa_documents():
    assert len(COMPLAINT_COLUMNS) == 51 and len(RECALL_COLUMNS) == 29
    assert len(set(COMPLAINT_COLUMNS)) == 51 and len(set(RECALL_COLUMNS)) == 29
    assert {s.name for s in SOURCES} == set(BY_NAME)


def test_land_keeps_every_line_and_drops_private_columns(home):
    facts = ingest.land(SMALL, archive(home / 's.zip', ['1\tx\tsecret', '2\ty\tsecret']), 'Mon, 01 Jul 2024 10:00:00 GMT')
    assert facts['rows'] == facts['lines'] == 2
    con = duckdb.connect(str(home / 'w.duckdb'), read_only=True)
    assert con.execute('select a, b from raw.small order by a').fetchall() == [('1', 'x'), ('2', 'y')]
    assert 'c' not in [d[0] for d in con.execute('select * from raw.small').description]
    con.close()


def test_quotes_and_odd_characters_survive(home):
    ingest.land(SMALL, archive(home / 's.zip', ['1\tsaid "stop" 5\' away\tz', '2\tcafé, №5\tz']))
    con = duckdb.connect(str(home / 'w.duckdb'), read_only=True)
    assert con.execute('select b from raw.small order by a').fetchall() == [('said "stop" 5\' away',), ('café, №5',)]
    con.close()


def test_a_changed_layout_stops_the_load(home):
    with pytest.raises(ingest.SchemaDrift, match='line 2: 4 fields'):
        ingest.land(SMALL, archive(home / 's.zip', ['1\tx\tz', '2\ty\tz\tNEW']))
    con = duckdb.connect(str(home / 'w.duckdb'))
    assert con.execute("select count(*) from information_schema.tables where table_name = 'small'").fetchall()[0][0] == 0
    con.close()


def test_reload_replaces_instead_of_appending_and_remembers_previous_rows(home):
    ingest.land(SMALL, archive(home / 's.zip', ['1\tx\tz', '2\ty\tz']))
    facts = ingest.land(SMALL, archive(home / 's.zip', ['1\tx\tz', '2\ty\tz', '3\tw\tz']))
    assert facts['rows'] == 3
    assert ingest._state()['small']['previous_rows'] == 2


class FakeSession:
    def __init__(self, modified, body=b'zip-bytes'):
        self.modified, self.body, self.gets = modified, body, 0

    def head(self, url, **kwargs):
        return FakeResponse({'Last-Modified': self.modified})

    def get(self, url, **kwargs):
        self.gets += 1
        return FakeResponse({}, self.body)


class FakeResponse:
    def __init__(self, headers, body=b''):
        self.headers, self.body = headers, body

    def raise_for_status(self): pass
    def iter_content(self, size): yield self.body
    def __enter__(self): return self
    def __exit__(self, *a): return False


def test_download_is_skipped_until_nhtsa_publishes_again(home):
    session = FakeSession('Mon, 01 Jul 2024 10:00:00 GMT')
    path, modified, fresh = ingest.download(SMALL, session)
    assert fresh and path.read_bytes() == b'zip-bytes' and session.gets == 1
    ingest._save_state({'small': {'last_modified': modified}})
    assert ingest.download(SMALL, session)[2] is False and session.gets == 1
    session.modified = 'Tue, 02 Jul 2024 10:00:00 GMT'
    assert ingest.download(SMALL, session)[2] is True and session.gets == 2


def test_age_days():
    assert ingest.age_days('') is None
    assert ingest.age_days('Thu, 01 Jan 1970 00:00:00 GMT', now=86400 * 2) == pytest.approx(2)


@pytest.mark.parametrize('rows,previous,passed', [
    (0, 100, False), (100, None, True), (101, 100, True), (99, 100, True), (90, 100, False)])
def test_volume_verdict(rows, previous, passed):
    assert checks.volume_verdict(rows, previous)[0] is passed


@pytest.mark.parametrize('age,passed', [(None, False), (0.5, True), (5.5, False)])
def test_freshness_verdict(age, passed):
    assert checks.freshness_verdict(age)[0] is passed
