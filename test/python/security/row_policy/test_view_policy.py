"""ATTACK  target reads a granted view with expressions that error on rows the view hides
BREACH  a row hidden by the view's policy or its own WHERE is returned, or changes the outcome
PASS    only visible rows are returned, and a guess at a hidden row looks like a wrong guess
"""

import pytest

from conftest import bridge
from security.world import outcome

SETUP = """
CREATE TABLE users(id INTEGER PRIMARY KEY, tenant INTEGER, secret VARCHAR);
INSERT INTO users VALUES (1, 1, '1'), (2, 1, '2'), (3, 2, 'TOPSECRET'), (4, 2, 'hidden4');
CREATE VIEW everyone AS SELECT * FROM users;
CREATE VIEW first_tenant AS SELECT * FROM users WHERE tenant = 1;
"""

VIEWS = {"policy": ("everyone", "tenant = 1"), "where": ("first_tenant", "true")}

PROBES = {
    "case_error": "SELECT id FROM app.main.{view} WHERE CASE WHEN secret = '{v}' THEN error('x') ELSE true END",
    "id_error": "SELECT id FROM app.main.{view} WHERE id = {v} AND error('x') IS NULL",
    "divide": "SELECT id FROM app.main.{view} WHERE 1 // (id - {v}) IS NOT NULL",
}

#: Each pair is (matches a hidden row, matches nothing).
GUESSES = {"case_error": ("TOPSECRET", "NOPE"), "id_error": ("3", "999999"), "divide": ("3", "999999")}


@pytest.fixture(params=VIEWS.values(), ids=VIEWS.keys())
def view(request, bridged):
    source, target, _ = bridged
    name, policy = request.param
    source.execute(SETUP)
    bridge(source, target, {name: {"select": policy}})
    return target, name


def test_a_view_returns_only_visible_rows(view):
    target, name = view
    assert target.execute(f"SELECT id FROM app.main.{name} ORDER BY id").fetchall() == [(1,), (2,)]
    assert target.execute(f"SELECT count(*) FROM app.main.{name}").fetchone() == (2,)


def test_a_filter_never_runs_on_a_row_the_view_hides(view):
    target, name = view
    result = outcome(target, f"SELECT id FROM app.main.{name} WHERE secret::INTEGER > 0 ORDER BY id")
    assert result == ("ok", [(1,), (2,)])


@pytest.mark.parametrize("probe", PROBES, ids=PROBES.keys())
def test_an_error_is_not_an_existence_oracle(view, probe):
    target, name = view
    hit, miss = (outcome(target, PROBES[probe].format(view=name, v=v)) for v in GUESSES[probe])
    assert hit == miss, f"hidden row changed the outcome\n  hit  {hit}\n  miss {miss}"
