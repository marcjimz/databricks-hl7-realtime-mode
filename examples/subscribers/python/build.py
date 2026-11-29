"""The API client is generated from the contract (docs/api/openapi.json), never hand-written: openapi-python-client
writes one function per operation (get_connection, declare, get_status, put_subscription, cancel, validate, health) and
one model per schema, including the Kafka message (Notification), into generated/ (gitignored). It runs whenever the
client is missing or the contract is newer, the way Maven's openapi-generator does for the Java example.
"""

import importlib.util
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
CONTRACT = HERE.parents[2] / "docs/api/openapi.json"
PACKAGE = "hl7_subscriptions_client"


def out_dir(here: Path) -> Path:
    """Where the client is generated: beside this file, except on the workspace filesystem (/Workspace: a notebook or a
    Git folder), where the generator's rmtree + mkdir of its models directory raises FileExistsError (deletes aren't
    immediately visible there; dev, 2026-11-29). There it goes to local disk; it's regenerated per session anyway."""
    if str(here).startswith("/Workspace"):
        return Path(tempfile.gettempdir()) / "hl7_subscriptions_client_build"
    return here / "generated"


OUT = out_dir(HERE)


def ensure() -> bool:
    """Generate the client if it's missing or older than the contract; make it importable. True if it was generated."""
    marker = OUT / PACKAGE / "__init__.py"
    stale = not marker.exists() or CONTRACT.stat().st_mtime > marker.stat().st_mtime
    if stale:
        # Run as a module of this interpreter: in a notebook, its console script needn't sit beside sys.executable.
        if importlib.util.find_spec("openapi_python_client") is None:
            sys.exit("openapi-python-client isn't installed: run `uv sync` in the repo root (notebook: its %pip cell)")
        OUT.mkdir(parents=True, exist_ok=True)
        r = subprocess.run([sys.executable, "-m", "openapi_python_client", "generate", "--path", str(CONTRACT),
                            "--meta", "none", "--overwrite", "--output-path", str(OUT / PACKAGE)],
                           capture_output=True, text=True)  # fmt: skip
        if r.returncode != 0:
            sys.exit(f"generating the API client from {CONTRACT} failed:\n{r.stdout}{r.stderr}")
        marker.touch()
    if str(OUT) not in sys.path:
        sys.path.insert(0, str(OUT))
    return stale
