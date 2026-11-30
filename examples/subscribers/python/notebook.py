# Databricks notebook source
# MAGIC %md
# MAGIC # Subscribe as yourself
# MAGIC
# MAGIC This runs the example subscriber (`subscriber.py`, in this folder) as **you**, not a service principal
# MAGIC (`identity=user`). It declares the rules in `RULES` to the Subscription API, with your destination the first time,
# MAGIC waits until the subscription hub runs them, then prints each notification that arrives on your Event Hub for
# MAGIC `seconds`. The last cell cancels them. Self-service: nothing is configured for you by the platform.
# MAGIC
# MAGIC **Before you run it**
# MAGIC - You are a member of the subscribers group (`hl7-subscribers` by default): it holds **SELECT** on the source
# MAGIC   table, **CAN USE** on the Subscription API's Databricks App (the `api_app` widget) and on its SQL warehouse, and
# MAGIC   the **Databricks SQL access** entitlement. Every rule is compiled as you: `SELECT ... FROM <source>` must work for
# MAGIC   you in the SQL editor.
# MAGIC - You have **ACCESS** on your own Unity Catalog service credential (the `destination_credential` widget), whose
# MAGIC   identity has Event Hubs Data Receiver on your own Event Hub (the `destination_topic` widget). Both are needed the
# MAGIC   first time only; the API keeps them.
# MAGIC - Serverless compute with **Environment version 4** (Python 3.12), set in the notebook's Environment panel. The
# MAGIC   API client needs Python 3.11 or later; environment version 1 is Python 3.10.
# MAGIC - PyPI is reachable: the cells below install the example's packages, then generate its API client from
# MAGIC   `docs/api/openapi.json`. Open this notebook from a Git folder of the repo, so both are there.

# COMMAND ----------

# ruff: noqa: E402, E501, F821, UP036 - a notebook: later imports, a long %pip line, its globals, any Python
import sys

print(sys.version)
if sys.version_info < (3, 11):
    raise RuntimeError(f"Python {sys.version_info.major}.{sys.version_info.minor}: the example needs 3.11 or later. "
                       "Pick Environment version 4 in the notebook's Environment panel, then run again.")  # fmt: skip

# COMMAND ----------

# MAGIC %pip install confluent-kafka==2.16.0 openapi-python-client==0.30.0 httpx2==2.16.0 attrs==26.1.0 databricks-sdk==0.160.0

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("api_app", "hl7-subscriptions-dev", "Subscription API app")
dbutils.widgets.text("destination_topic", "", "Your Event Hub (topic); blank once the API has it")
dbutils.widgets.text(
    "destination_credential", "", "Your UC service credential (Receiver on it); blank once the API has it"
)
dbutils.widgets.text("consumer_group", spark.sql("SELECT current_user()").first()[0].split("@")[0] + "-notebook",
                     "Consumer group")  # fmt: skip
dbutils.widgets.text("seconds", "300", "Listen for (seconds)")
dbutils.widgets.text("source", "epic_realtime", "Source table (its name, as rules say FROM <source>)")

# COMMAND ----------

import os
import sys
from pathlib import Path

# This notebook's folder: its working directory in a Git folder, else its own path in the workspace.
here = Path(os.getcwd())
if not (here / "subscriber.py").exists():
    path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    here = Path(path if path.startswith("/Workspace") else "/Workspace" + path).parent
sys.path.insert(0, str(here))

import subscriber  # generates the API client on first use

# COMMAND ----------

# MAGIC %md
# MAGIC ## Your rules
# MAGIC
# MAGIC Subscription name -> Databricks SQL: `SELECT <columns> FROM <source> WHERE <filter>`, with any Databricks SQL
# MAGIC built-in in the filter. Every run declares exactly this set: a rule you delete is cancelled, and an unchanged one
# MAGIC keeps its revision. Try a rule in the SQL editor first, as yourself: it returns what you'll receive, and a column
# MAGIC or table you can't read is refused there with the same words.

# COMMAND ----------

SOURCE = dbutils.widgets.get("source")
RULES = {
    # Edit, then run the next cell again.
    "adt-registrations": f"""
        SELECT patient_id, msg_type, patient_point_of_care FROM {SOURCE}
        WHERE msg_type LIKE 'ADT^A04%'""",
}

# COMMAND ----------


def settings() -> list[str]:
    """The widgets as subscriber.py's key=value settings (the destination only when given: the API keeps it)."""
    args = [f"api.app={dbutils.widgets.get('api_app')}", "identity=user"]
    topic, credential = (
        dbutils.widgets.get("destination_topic").strip(),
        dbutils.widgets.get("destination_credential").strip(),
    )
    if topic or credential:
        args += [f"destination.topic={topic}", f"destination.credential={credential}"]
    return args


try:
    subscriber.main([*settings(), f"consumer.group={dbutils.widgets.get('consumer_group')}",
                     f"--duration={dbutils.widgets.get('seconds')}"], rules=RULES)  # fmt: skip
except SystemExit as e:
    if e.code:  # 0 is done; anything else is the ERROR line above
        raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clean up
# MAGIC
# MAGIC Declaring an empty set cancels every subscription you declared.

# COMMAND ----------

try:
    subscriber.main(settings(), rules={})
except SystemExit as e:
    if e.code:
        raise
