---
title: timeseries-table-format Python documentation
description: Build time-series tables locally or on S3, update values by row key, and query them with DataFusion SQL.
---

# timeseries-table-format

Store immutable Parquet segments locally or [on S3](guides/s3.md). The Python API
tracks coverage, handles overlapping downloads, updates selected row values, and queries your tables with
DataFusion SQL.

!!! note "Project status"
    This project is an early MVP. APIs and on-disk layouts may change before
    v1.0.

## Start here

Follow these pages in order:

1. [Check whether the project fits your workload](concepts/when_to_use_this.md).
2. [Install and verify the Python package](install.md).
3. [Create, append, and query your first table](tutorials/create_append_query.md).

## The basic workflow

1. Create a table root with an ordered index, index granularity, and optional entity
   columns.
2. Append Arrow data or stream it from a Parquet file. Stored keys raise an error by default.
   For a retry or a vendor correction, [choose an overlap policy](guides/reconcile_overlapping_downloads.md).
3. Register the table in a `Session` and query it with SQL. Results are returned
   as `pyarrow.Table` objects.

After the first-table tutorial, continue with the **Common tasks** section in
the navigation.
