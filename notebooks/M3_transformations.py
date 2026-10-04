# Databricks notebook source
# MAGIC %md
# MAGIC # M3 — Transformations
# MAGIC
# MAGIC This notebook has no logic in it, and that is the lesson.
# MAGIC
# MAGIC Every transformation it runs lives in `kings_ops.transforms`, as a function
# MAGIC taking DataFrames and returning a DataFrame. The notebook reads widgets, calls
# MAGIC those functions, and writes the results. What is left here is the part that
# MAGIC genuinely needs a workspace: parameters, table names, and writes.
# MAGIC
# MAGIC Why it is built this way:
# MAGIC
# MAGIC * **A notebook cell is not testable.** There is no way to assert on the output
# MAGIC   of a cell without running the notebook, and running the notebook needs a
# MAGIC   cluster. `tests/test_transforms.py` exercises all of this logic on a local
# MAGIC   `local[2]` SparkSession in seconds, with no workspace attached.
# MAGIC * **Cells share mutable global state.** Cell 14 works because cell 9 ran first,
# MAGIC   and nothing records that. Functions have arguments.
# MAGIC * **A notebook diffs badly.** Reviewing a change to dedupe logic should not
# MAGIC   mean reading a JSON blob of cell metadata.
# MAGIC
# MAGIC The rule to carry out of this module: if a cell is worth testing, it does not
# MAGIC belong in a cell.

# COMMAND ----------

# MAGIC %md ## Parameters
# MAGIC
# MAGIC Widgets are the one genuinely notebook-shaped input, so they are read here and
# MAGIC nowhere else. `widget_values` falls back to the defaults when `dbutils` is
# MAGIC absent, which is what lets this file be imported and read outside a workspace.

# COMMAND ----------

from kings_ops.transforms.adapter import TableIO, widget_values  # noqa: E402
from kings_ops.transforms.bronze import dedupe_pos_lines, pos_duplicate_counts  # noqa: E402
from kings_ops.transforms.gold import concession_per_cap_by_game  # noqa: E402
from kings_ops.transforms.silver import (  # noqa: E402
    assign_game_by_event_window,
    reconcile_attendance_vs_scans,
)

dbutils.widgets.text("catalog", "kings_dev")  # noqa: F821 - notebook-injected
dbutils.widgets.text("schema", "ops")  # noqa: F821

params = widget_values(
    dbutils,  # noqa: F821
    {"catalog": "kings_dev", "schema": "ops"},
)

io = TableIO(spark, catalog=params["catalog"], schema=params["schema"])  # noqa: F821
print(params)

# COMMAND ----------

# MAGIC %md ## Read
# MAGIC
# MAGIC Bronze table names are unchanged from M2 — `br_pos_line` and `br_gate_scan` are
# MAGIC written by `pipelines/bronze/bronze_streaming.py` and are not this module's to
# MAGIC rename. `games` is the existing dimension.

# COMMAND ----------

bronze_pos = io.read("br_pos_line")
bronze_scans = io.read("br_gate_scan")
games = io.read("games")

# COMMAND ----------

# MAGIC %md ## Transform
# MAGIC
# MAGIC Four calls. Each one is a function with a docstring explaining the decision it
# MAGIC encodes and a test asserting it still holds.

# COMMAND ----------

pos_lines = dedupe_pos_lines(bronze_pos)
pos_retries = pos_duplicate_counts(bronze_pos)

pos_assigned = assign_game_by_event_window(pos_lines, games)

attendance_recon = reconcile_attendance_vs_scans(bronze_scans, games)
per_cap = concession_per_cap_by_game(pos_assigned, games)

# COMMAND ----------

# MAGIC %md ## Write
# MAGIC
# MAGIC Silver and gold are full recomputations from bronze, so the writes overwrite.
# MAGIC Nothing here accumulates state across runs — re-running this notebook twice
# MAGIC produces the same tables, which is the property that makes a backfill safe.

# COMMAND ----------

io.write(pos_assigned, "sv_pos_line")
io.write(attendance_recon, "sv_attendance_reconciliation")
io.write(pos_retries, "sv_pos_retry_count")
io.write(per_cap, "gd_concession_per_cap")

# COMMAND ----------

# MAGIC %md ## Inspect
# MAGIC
# MAGIC The only cells whose output is the point. Everything above is mechanical.

# COMMAND ----------

display(  # noqa: F821
    attendance_recon.filter("reconciliation_status <> 'MATCHED'").orderBy("game_date")
)

# COMMAND ----------

display(per_cap.orderBy("game_date"))  # noqa: F821
