"""The Databricks notebooks (subscriptions/*.py, the subscriber's notebook.py): what a cell before
dbutils.library.restartPython() imports is gone after it, so later cells must import what they use again. Seen on dev:
setup.py's `sys` was imported only before the restart (NameError)."""

import ast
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
