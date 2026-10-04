"""
Transform logic for the medallion layers, as plain DataFrame functions.

Every function in ``bronze``, ``silver`` and ``gold`` takes DataFrames and
returns a DataFrame. None of them read a table, write a table, read a widget, or
touch a catalog. That is what lets the whole layer run on a local ``local[2]``
session in CI with no workspace attached, and it is why the notebooks are thin:
a notebook here reads its widgets, calls these functions, and writes the result.

Layout
------
``bronze``   Deduplication of re-submitted source batches.
``silver``   Game assignment by event window; attendance reconciliation.
``gold``     Per-cap concession spend.
``adapter``  The only module that knows Databricks exists — widgets and table
             IO. Imported by notebooks and jobs, not by the transforms.

Submodules are not re-exported here on purpose. ``bronze``, ``silver`` and
``gold`` import PySpark; ``adapter`` does not, and re-exporting would make
``import kings_ops.transforms.adapter`` drag in PySpark and fail on a machine
that has none.
"""

from __future__ import annotations

__all__ = ["adapter", "bronze", "gold", "silver"]
