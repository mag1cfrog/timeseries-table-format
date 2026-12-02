# Publish a complete snapshot

Use this pattern when readers should see a dataset only after all downloads,
appends, and application checks have finished. It publishes a new local table
at a previously unused path.

`create()` commits an empty table. Each subsequent `append()` commits separately.
A single append does not expose its unfinished rows, but a job containing several
appends can stop after some have committed. A table that opens successfully may
therefore contain only part of the intended dataset. Neither directory existence
nor a table version establishes that the job finished.

## Build, validate, and publish

1. Create a temporary directory beside the destination, on the same filesystem.
2. Build the table there and finish all appends.
3. Validate the result against the application's expected dataset.
4. Release objects using the temporary path, then rename the completed table to
   the destination.
5. Open the table and register SQL sessions using its published path.

```python
--8<-- "crates/timeseries-table-python/examples/publish_complete_snapshot.py"
```

Run it from the repository root with
`python crates/timeseries-table-python/examples/publish_complete_snapshot.py`.
The example performs two appends, checks the total row count, publishes the table,
and queries it from the final path. The documentation tests cover success,
interrupted input, failed validation, rename failure, and an existing destination.

The row-count check is sufficient for this small, known example. In a data
pipeline, also validate the requested identities and time windows, expected
missing sessions, and any required value checks. Two datasets can have the same
row count and contain different rows. Keep these checks before the rename.

## Handle interruptions and existing destinations

Ordinary failures before the rename leave the destination unpublished. The
temporary-directory context removes staging files when it exits normally or
unwinds an exception. A killed process can leave a staging directory behind;
readers should only use the final path. Inspect abandoned staging directories
before removing them, and ensure no active job owns them.

An existing destination causes the example to fail, even if it is empty. It does
not resume, delete, or replace that path. If a job stops after the rename, the
destination may already contain the completed table; inspect and validate it
before deciding whether another build is needed.

## Filesystem and concurrency limits

Use one publisher with exclusive ownership of the destination name. The existence
checks are not a lock and do not protect against another process creating the
destination between the check and rename. This recipe does not replace a table
that readers are already using; publish under a new name for that case.

The pattern relies on the local filesystem's same-filesystem directory-rename
semantics. Cross-filesystem moves and copy-then-delete fallbacks do not provide
the same publication boundary. It does not add a guarantee of durability through
power loss beyond the filesystem and table engine's guarantees.

Windows can reject a rename when another process holds files open. Finish reads
and release objects referencing staging paths before publication, and let rename
errors propagate. A successful rename does not retarget an existing table handle
or SQL registration; create those again using the final path. Test publication
on the filesystem and operating system used by your application.
