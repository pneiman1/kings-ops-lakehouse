"""
The thin layer that knows about Databricks, so that nothing else has to.

Everything in :mod:`kings_ops.transforms` other than this module takes
DataFrames and returns DataFrames. That is not a style preference — it is what
makes the transform logic runnable on a local ``local[2]`` SparkSession with no
workspace, no catalog and no credentials, which is what the tests do.

Two things cannot be expressed that way, and both live here:

``dbutils.widgets``
    Exists only inside a Databricks notebook. It is not importable, not
    installable, and not mockable in any honest way — so it is passed in, and
    its absence is a supported state rather than an error.

Table reads and writes
    Three-level Unity Catalog names resolve against a workspace. A local session
    has no catalog, so the catalog and schema are optional here; omit them and
    names stay unqualified, which is exactly what a temp view in a test needs.

This module deliberately does not import ``pyspark`` at module scope. It is
importable, and its name resolution is testable, on a machine with no Spark at
all.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # pragma: no cover - typing only
    from pyspark.sql import DataFrame, SparkSession


@dataclass(frozen=True)
class TableIO:
    """Table reads and writes against one catalog and schema.

    ``catalog`` and ``schema`` are optional. Both set is the deployed case and
    produces ``catalog.schema.table``; both unset is the local case and produces
    ``table``, which resolves against temp views and the session default.
    """

    spark: Any
    catalog: str | None = None
    schema: str | None = None

    def qualify(self, table: str) -> str:
        """Fully qualified table name.

        A dotted name is returned untouched: a caller that already resolved the
        name has a reason, and silently prefixing a catalog onto it would
        produce ``kings_dev.ops.kings_dev.ops.br_pos_line`` — a confusing
        failure for a value that was already correct.
        """
        if "." in table:
            return table
        parts = [p for p in (self.catalog, self.schema, table) if p]
        return ".".join(parts)

    def read(self, table: str) -> DataFrame:
        return self.spark.read.table(self.qualify(table))

    def write(self, df: DataFrame, table: str, *, mode: str = "overwrite") -> None:
        """Write a managed Delta table.

        ``overwrite`` is the default because every table these transforms
        produce is a full recomputation from bronze — silver and gold here are
        derived, not accumulated, so an append would duplicate the whole
        history on the second run.
        """
        writer = df.write.format("delta").mode(mode).option("overwriteSchema", "true")
        writer.saveAsTable(self.qualify(table))


def widget_values(dbutils: Any, defaults: dict[str, str]) -> dict[str, str]:
    """Notebook widget values, falling back to ``defaults`` off-platform.

    Pass ``dbutils`` from the notebook, where it is injected into the globals.
    Pass ``None`` anywhere else and the defaults come back unchanged — that is
    what makes a notebook's parameter block importable and inspectable without a
    workspace.

    A widget that exists but was never set comes back as an empty string from
    ``dbutils``; that is treated as unset, because an empty catalog name is
    never what the operator meant.
    """
    if dbutils is None:
        return dict(defaults)

    resolved = {}
    for name, default in defaults.items():
        try:
            value = dbutils.widgets.get(name)
        except Exception:  # noqa: BLE001 - widget not declared in this notebook
            value = ""
        resolved[name] = value or default
    return resolved


def local_session(app_name: str = "kings-ops-transforms") -> SparkSession:
    """A local SparkSession, for tests and for running a notebook's logic offline.

    Shuffle partitions are pinned to 2. The default of 200 is sized for a
    cluster and makes a two-row test spend most of its time scheduling empty
    tasks.
    """
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.master("local[2]")
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
