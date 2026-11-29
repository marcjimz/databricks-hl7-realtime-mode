"""The Databricks notebooks (subscriptions/*.py, the subscriber's notebook.py): what a cell before
dbutils.library.restartPython() imports is gone after it, so later cells must import what they use again. Seen on dev:
setup.py's `sys` was imported only before the restart (NameError)."""

import ast
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
NOTEBOOKS = [*sorted((ROOT / "subscriptions").glob("*.py")), ROOT / "examples/subscribers/python/notebook.py"]


def cells(path: Path) -> list[str]:
    return [c for c in path.read_text().split("# COMMAND ----------") if c.strip()]


def imported(tree) -> set[str]:
    names = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names |= {(a.asname or a.name).split(".")[0] for a in node.names}
        elif isinstance(node, ast.ImportFrom):
            names |= {a.asname or a.name for a in node.names}
    return names


def _widgets(path: Path) -> set[str]:
    return set(re.findall(r'dbutils\.widgets\.(?:text|dropdown)\(\s*"([^"]+)"', path.read_text()))


def test_the_setup_notebooks_configure_nothing_per_app():
    """Self-service: setup registers hubs and prints the admin grants; the preflight checks the group and the API's
    compile path as you; neither onboards an app or builds its views."""
    for path in (ROOT / "subscriptions/setup.py", ROOT / "subscriptions/preflight.py"):
        text = path.read_text().lower()
        for word in ("onboard", "subscriber_apps", "sub_<app>", "views", "template"):
            assert word not in text, f"{path.name}: {word}"
    setup = (ROOT / "subscriptions/setup.py").read_text()
    assert "registry.before_deploy(w, config)" in setup and "registry.after_deploy(w, config)" in setup
    assert "grants" in setup and "subscribers group" in setup, "the cell says what after_deploy prints"
    assert _widgets(ROOT / "subscriptions/setup.py") == {"target", "stop"}


def test_the_preflight_runs_the_apis_compile_path_as_you_and_checks_the_group():
    text = (ROOT / "subscriptions/preflight.py").read_text()
    assert {"warehouse", "subscriber_group", "source_table"} <= _widgets(ROOT / "subscriptions/preflight.py")
    assert "DESCRIBE QUERY SELECT * FROM" in text and "statement_execution.execute_statement" in text, "the API's path"
    assert "def privileges(securable, name, principal=None)" in text and "privileges(securable, name, GROUP)" in text
    assert "enable_serverless_compute" in text and "a serverless SQL warehouse" in text, "warns on a classic warehouse"
    assert '"CAN_USE"' in text, "your CAN USE on the warehouse"


@pytest.mark.parametrize("path", NOTEBOOKS, ids=lambda p: str(p.relative_to(ROOT)))
def test_cells_after_the_python_restart_import_what_they_use(path):
    code = cells(path)
    restart = max((i for i, c in enumerate(code) if "restartPython()" in c), default=None)
    if restart is None:
        return

    def parse(cell):  # magic lines (%pip, %md) are comments in source form; skip them
        return ast.parse("\n".join(line for line in cell.splitlines() if not line.startswith("# MAGIC")))

    before = set().union(*(imported(parse(c)) for c in code[:restart]))
    after_trees = [parse(c) for c in code[restart + 1 :]]
    reimported = set().union(*(imported(t) for t in after_trees))
    used = {n.id for t in after_trees for n in ast.walk(t) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load)}
    lost = sorted((before - reimported) & used)
    assert not lost, f"{path.name}: {lost} imported only before restartPython(), used after it"
