use super::*;
use crate::{
    TableLocation,
    coverage::layout::SEGMENT_COVERAGE_DIR,
    metadata::logical_schema::LogicalTimestampUnit,
    storage::{self, layout},
    table::test_util::{
        collect_scan_rows, make_table_meta_with_unit, set_commit_timestamp, utc_datetime,
    },
    transaction_log::CommitError,
};
use arrow::array::{Float64Array, RecordBatch, StringArray, TimestampMillisecondArray};
use std::{path::Path, sync::Arc};
use tempfile::TempDir;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

async fn populated() -> TestResult<(TempDir, TimeSeriesTable)> {
    let dir = TempDir::new()?;
    let mut table = TimeSeriesTable::create(
        TableLocation::local(dir.path()),
        make_table_meta_with_unit(LogicalTimestampUnit::Millis),
    )
    .await?;
    for symbol in ["A", "B"] {
        for start in [0_i64, 120_000] {
            table
                .append(RecordBatch::try_new(
                    table.state().table_meta.arrow_schema_ref()?,
                    vec![
                        Arc::new(TimestampMillisecondArray::from(vec![start, start + 60_000])),
                        Arc::new(StringArray::from(vec![symbol; 2])),
                        Arc::new(Float64Array::from(vec![start as f64, 12.5])),
                    ],
                )?)
                .await?;
        }
    }
    Ok((dir, table))
}

async fn rows(table: &TimeSeriesTable) -> TestResult<Vec<(i64, String, f64)>> {
    let mut rows = collect_scan_rows(
        table,
        utc_datetime(1970, 1, 1, 0, 0, 0),
        utc_datetime(1970, 1, 2, 0, 0, 0),
    )
    .await?;
    rows.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
    Ok(rows)
}

async fn artifacts(table: &TimeSeriesTable) -> TestResult<Vec<String>> {
    let mut paths = Vec::new();
    for dir in ["data", SEGMENT_COVERAGE_DIR] {
        paths.extend(
            storage::list_files(table.location().as_ref(), Path::new(dir))
                .await?
                .into_iter()
                .map(|file| file.path),
        );
    }
    paths.sort();
    Ok(paths)
}

#[tokio::test]
async fn optimize_compacts_an_already_single_entity_layout_in_one_commit() -> TestResult {
    let (_dir, mut table) = populated().await?;
    let before = table.clone();
    let report = table.optimize().await?;
    assert_eq!(report.candidate_source_segments, 0);
    assert_eq!(
        (
            report.source_segments_replaced,
            report.replacement_segments_written
        ),
        (4, 2)
    );
    assert_eq!((report.rows_read, report.rows_written), (8, 8));
    assert_eq!(report.distinct_identities_materialized, 2);
    assert_eq!(report.committed_version, before.state().version + 1);
    assert_eq!(rows(&table).await?, rows(&before).await?);
    assert!(table.optimize().await?.no_op);
    Ok(())
}

#[tokio::test]
async fn merges_publish_all_groups_and_keep_old_snapshots_readable() -> TestResult {
    let (_dir, mut table) = populated().await?;
    let old = table.clone();
    let expected = rows(&old).await?;
    let v = old.state().version;
    let report = table.compact().await?;
    assert_eq!(
        report,
        CompactReport {
            starting_version: v,
            committed_version: v + 1,
            source_segments_replaced: 4,
            replacement_segments_written: 2,
            no_op: false
        }
    );
    let reopened = TimeSeriesTable::open(table.location().clone()).await?;
    assert_eq!(table.state(), reopened.state());
    assert_eq!(reopened.state().segments.len(), 2);
    assert_eq!(reopened.state().table_coverage, old.state().table_coverage);
    assert_eq!(rows(&reopened).await?, expected);
    assert_eq!(rows(&old).await?, expected);
    assert_eq!(table.log.load_commit(v + 1).await?.actions.len(), 6);
    let before = artifacts(&table).await?;
    let noop = table.compact().await?;
    assert_eq!(
        noop,
        CompactReport {
            starting_version: v + 1,
            committed_version: v + 1,
            source_segments_replaced: 0,
            replacement_segments_written: 0,
            no_op: true
        }
    );
    assert_eq!(before, artifacts(&table).await?);
    assert_eq!(table.log.load_current_version().await?, v + 1);
    assert_eq!(table.compact_with_target_size(NonZeroU64::MIN).await?, noop);
    assert_eq!(artifacts(&table).await?, before);
    Ok(())
}

#[tokio::test]
async fn vacuum_preserves_compaction_inputs_until_a_missing_publication_has_aged() -> TestResult {
    use crate::VacuumMode;
    use chrono::{Duration, Utc};

    let (dir, mut table) = populated().await?;
    let before = table.clone();
    let cutoff = utc_datetime(2020, 1, 1, 0, 0, 0);
    let early = cutoff - Duration::minutes(1);
    for version in 1..=before.state().version {
        set_commit_timestamp(dir.path(), version, early)?;
    }
    for path in before.state().segments.keys() {
        std::fs::File::options()
            .write(true)
            .open(dir.path().join(path))?
            .set_modified(early.into())?;
    }

    let compact = table.compact().await?.committed_version;
    let latest = table
        .log
        .commit_with_expected_version(compact, vec![])
        .await?;
    table.refresh().await?;
    // Both JSON timestamps predate the cutoff, including a rollback on the successor.
    // Only the successor has evidence of its actual (later) publication.
    set_commit_timestamp(dir.path(), compact, early)?;
    set_commit_timestamp(dir.path(), latest, early - Duration::minutes(1))?;
    let marker = dir.path().join(layout::publication_time_rel_path(compact));
    let later_marker = dir.path().join(layout::publication_time_rel_path(latest));
    let later_observation = (cutoff + Duration::minutes(1)).to_rfc3339();
    std::fs::remove_file(&marker)?;
    std::fs::write(&later_marker, &later_observation)?;

    let retained = before.state().version..=latest;
    assert_eq!(table.versions_to_retain_since(cutoff).await?, retained);
    assert_eq!(
        table
            .vacuum(cutoff, VacuumMode::DryRun)
            .await?
            .oldest_retained_version_after,
        *retained.start()
    );
    assert!(!marker.exists());

    storage::inject_atomic_write_failure(marker.clone());
    assert!(table.vacuum(cutoff, VacuumMode::Apply).await.is_err());
    assert_eq!(table.oldest_retained_version().await?, 1);
    assert_eq!(rows(&before).await?, rows(&table).await?);

    let start = Utc::now();
    let repaired = table.vacuum(cutoff, VacuumMode::Apply).await?;
    let observed = std::fs::read_to_string(&marker)?.parse::<chrono::DateTime<Utc>>()?;
    assert!((start..=Utc::now()).contains(&observed));
    assert_eq!(std::fs::read_to_string(later_marker)?, later_observation);
    assert_eq!(repaired.oldest_retained_version_after, *retained.start());
    assert_eq!(rows(&before).await?, rows(&table).await?);

    // Move the repaired observation into the past to exercise both sides of its boundary.
    let aged = cutoff + Duration::days(7);
    std::fs::write(&marker, aged.to_rfc3339())?;
    let at_boundary = table.vacuum(aged, VacuumMode::Apply).await?;
    assert_eq!(at_boundary.oldest_retained_version_after, *retained.start());
    assert_eq!(
        std::fs::read_to_string(marker)?.parse::<chrono::DateTime<Utc>>()?,
        aged
    );
    assert_eq!(rows(&before).await?, rows(&table).await?);
    let expired = table
        .vacuum(aged + Duration::nanoseconds(1), VacuumMode::Apply)
        .await?;
    assert_eq!(expired.oldest_retained_version_after, latest);
    assert!(
        before
            .state()
            .segments
            .keys()
            .all(|path| !dir.path().join(path).exists())
    );
    Ok(())
}

#[tokio::test]
async fn compaction_uses_the_later_time_when_the_clock_moves_back_before_publication() -> TestResult
{
    use crate::table::VacuumMode;

    let (dir, mut table) = populated().await?;
    let compact = table.compact().await?;
    let prepared = utc_datetime(2025, 6, 1, 0, 0, 0);
    let published = prepared - chrono::Duration::hours(1);
    for version in 1..=compact.starting_version {
        set_commit_timestamp(dir.path(), version, published)?;
    }
    set_commit_timestamp(dir.path(), compact.committed_version, prepared)?;
    std::fs::write(
        dir.path()
            .join(layout::publication_time_rel_path(compact.committed_version)),
        published.to_rfc3339(),
    )?;

    for (cutoff, oldest) in [
        (
            published + chrono::Duration::minutes(1),
            compact.starting_version,
        ),
        (prepared, compact.starting_version),
        (
            prepared + chrono::Duration::nanoseconds(1),
            compact.committed_version,
        ),
    ] {
        assert_eq!(
            table
                .vacuum(cutoff, VacuumMode::Apply)
                .await?
                .oldest_retained_version_after,
            oldest
        );
    }
    Ok(())
}

#[tokio::test]
async fn retention_gives_old_compaction_inputs_the_full_window_after_replacement() -> TestResult {
    use chrono::Duration;

    let (dir, mut table) = populated().await?;
    let before = table.clone();
    let old = utc_datetime(2025, 1, 1, 0, 0, 0);
    let replaced = utc_datetime(2025, 6, 1, 0, 0, 0);
    for version in 1..=before.state().version {
        set_commit_timestamp(dir.path(), version, old)?;
    }
    for path in artifacts(&before).await? {
        std::fs::File::options()
            .write(true)
            .open(dir.path().join(path))?
            .set_modified(old.into())?;
    }

    let report = table.compact().await?;
    assert_eq!(report.source_segments_replaced, 4);
    assert!(
        before
            .state()
            .segments
            .keys()
            .all(|path| !table.state().segments.contains_key(path))
    );
    set_commit_timestamp(dir.path(), report.committed_version, replaced)?;

    let window = Duration::days(7);
    let expires = replaced + window;
    let tick = Duration::nanoseconds(1);
    let files = artifacts(&table).await?;
    for now in [replaced, expires - tick, expires] {
        assert_eq!(
            table.versions_to_retain_since(now - window).await?,
            report.starting_version..=report.committed_version,
        );
    }
    assert_eq!(
        table
            .versions_to_retain_since(expires + tick - window)
            .await?,
        report.committed_version..=report.committed_version,
    );
    assert_eq!(artifacts(&table).await?, files);
    assert_eq!(rows(&before).await?, rows(&table).await?);
    Ok(())
}

#[tokio::test]
async fn vacuum_reclaims_compaction_inputs_only_after_their_last_snapshot_expires() -> TestResult {
    use crate::table::{VacuumArtifactDisposition, VacuumArtifactReason, VacuumMode};
    use std::collections::BTreeSet;

    let (dir, mut table) = populated().await?;
    let before = table.clone();
    let old = utc_datetime(2025, 1, 1, 0, 0, 0);
    let replaced = utc_datetime(2025, 6, 1, 0, 0, 0);
    for version in 1..=before.state().version {
        set_commit_timestamp(dir.path(), version, old)?;
    }
    let compact = table.compact().await?;
    set_commit_timestamp(dir.path(), compact.committed_version, replaced)?;
    table.write_checkpoint().await?;

    let mut inputs = BTreeSet::new();
    for segment in before.state().segments.values() {
        inputs.insert(segment.path.clone());
        inputs.insert(segment.coverage_path.clone().unwrap());
    }
    let live_coverage = &table.state().table_coverage.as_ref().unwrap().coverage_path;
    let mut old_snapshots = BTreeSet::new();
    for directory in ["data", "_coverage"] {
        for file in storage::list_files(table.location().as_ref(), Path::new(directory)).await? {
            std::fs::File::options()
                .write(true)
                .open(dir.path().join(&file.path))?
                .set_modified(old.into())?;
            if file.path.starts_with("_coverage/table/") && &file.path != live_coverage {
                old_snapshots.insert(file.path);
            }
        }
    }
    assert_eq!(inputs.len(), 8);
    assert_eq!(old_snapshots.len(), 3);
    let mut expired = old_snapshots.clone();
    expired.extend(inputs);
    for (cutoff, expected) in [
        (replaced, old_snapshots),
        (replaced + chrono::Duration::nanoseconds(1), expired),
    ] {
        // A stale handle and a checkpoint at CURRENT must still preview the full history.
        let report = before.vacuum(cutoff, VacuumMode::DryRun).await?;
        assert_eq!(report.table_version, compact.committed_version);
        assert_eq!(report.removable_files, expected.len());
        for file in &report.artifacts {
            if expected.contains(&file.path) {
                assert_eq!(
                    file.disposition,
                    VacuumArtifactDisposition::Removable,
                    "{}",
                    file.path
                );
                assert_eq!(file.reason, VacuumArtifactReason::Unreferenced);
            } else {
                assert_eq!(
                    file.disposition,
                    VacuumArtifactDisposition::Retained,
                    "{}",
                    file.path
                );
                assert!(matches!(
                    file.reason,
                    VacuumArtifactReason::ReferencedByCommit { .. }
                ));
            }
            assert!(dir.path().join(&file.path).is_file());
        }
    }
    assert_eq!(before.oldest_retained_version().await?, 1);
    let boundary = before.vacuum(replaced, VacuumMode::Apply).await?;
    assert_eq!(
        before.oldest_retained_version().await?,
        compact.starting_version
    );
    assert_eq!(boundary.deleted_files, 3); // Only superseded table coverage snapshots.
    let expected_rows = rows(&before).await?;
    assert_eq!(rows(&table).await?, expected_rows);
    // Recent physical writes still get the file-age window after snapshot references expire.
    let touched = before.state().segments.keys().next().unwrap();
    let later_cutoff = replaced + chrono::Duration::seconds(1);
    std::fs::File::options()
        .write(true)
        .open(dir.path().join(touched))?
        .set_modified(later_cutoff.into())?;
    let report = table.vacuum(later_cutoff, VacuumMode::DryRun).await?;
    let recent = report
        .artifacts
        .iter()
        .find(|file| &file.path == touched)
        .unwrap();
    assert_eq!(recent.disposition, VacuumArtifactDisposition::Retained);
    assert_eq!(recent.reason, VacuumArtifactReason::WithinRetention);
    storage::inject_atomic_write_failure(dir.path().join(layout::oldest_retained_rel_path()));
    assert!(
        before
            .vacuum(later_cutoff, VacuumMode::Apply)
            .await
            .is_err()
    );
    assert_eq!(
        before.oldest_retained_version().await?,
        compact.starting_version
    );
    assert_eq!(rows(&before).await?, expected_rows);
    for file in &report.artifacts {
        assert!(dir.path().join(&file.path).is_file());
    }
    let applied = before.vacuum(later_cutoff, VacuumMode::Apply).await?;
    assert_eq!(applied.deleted_files, 7);
    assert_eq!(applied.deleted_bytes, report.removable_bytes);
    for file in &report.artifacts {
        assert_eq!(
            dir.path().join(&file.path).is_file(),
            file.disposition != VacuumArtifactDisposition::Removable,
            "{}",
            file.path
        );
    }
    let reopened = TimeSeriesTable::open(table.location().clone()).await?;
    assert_eq!(rows(&reopened).await?, expected_rows);
    let latest = compact.committed_version;
    assert_eq!(reopened.oldest_retained_version().await?, latest);
    assert_eq!(
        reopened.versions_to_retain_since(old).await?,
        latest..=latest
    );
    assert!(match before.versions_to_retain_since(old).await {
        Err(TableError::StateAccess {
            source: boxed_source,
        }) =>
            matches!(*boxed_source, crate::TableStateAccessError::SnapshotExpired { version, oldest } if version == compact.starting_version && oldest == latest),
        _ => false,
    });
    assert_eq!(
        reopened
            .vacuum(later_cutoff, VacuumMode::Apply)
            .await?
            .deleted_files,
        0
    );
    Ok(())
}

#[tokio::test]
async fn expired_handle_rejects_new_range_scans_until_refreshed() -> TestResult {
    use crate::table::{TableStateAccessError, VacuumMode};

    let (dir, mut table) = populated().await?;
    let mut reader = table.clone();
    let expected = rows(&reader).await?;
    let compact = table.compact().await?;
    let replaced = utc_datetime(2025, 6, 1, 0, 0, 0);
    for version in 1..=compact.committed_version {
        set_commit_timestamp(dir.path(), version, replaced)?;
    }
    let cutoff = replaced + chrono::Duration::nanoseconds(1);
    table.vacuum(cutoff, VacuumMode::DryRun).await?;
    assert_eq!(rows(&reader).await?, expected);

    // All files have recent mtimes. The snapshot expires even if every file still exists.
    let applied = table.vacuum(cutoff, VacuumMode::Apply).await?;
    assert_eq!(applied.deleted_files, 0);
    let start = utc_datetime(1970, 1, 1, 0, 0, 0);
    let end = utc_datetime(1970, 1, 2, 0, 0, 0);
    assert!(match reader.scan_range(start, end).await {
        Err(TableError::StateAccess {
            source: boxed_source,
        }) =>
            matches!(*boxed_source, TableStateAccessError::SnapshotExpired { version, oldest } if version == compact.starting_version && oldest == compact.committed_version),
        _ => false,
    });
    assert!(reader.refresh().await?);
    assert_eq!(rows(&reader).await?, expected);
    Ok(())
}

#[tokio::test]
async fn stale_maintenance_handles_fail_before_creating_rewrites() -> TestResult {
    let (dir, mut stale) = populated().await?;
    let version = stale.state().version;
    stale
        .log
        .commit_with_expected_version(
            version,
            vec![LogAction::UpdateTableMeta(stale.state().table_meta.clone())],
        )
        .await?;
    assert!(
        matches!(stale.compact().await, Err(TableError::Compact { source }) if matches!(source.as_ref(), CompactError::Commit {
            source: CommitError::Conflict { .. }
        }))
    );
    assert!(
        matches!(stale.optimize().await, Err(TableError::Optimize { source }) if matches!(source.as_ref(), crate::table::OptimizeError::Commit {
            source: CommitError::Conflict { .. }
        }))
    );
    assert!(!dir.path().join(layout::ENTITY_REWRITE_DATA_DIR).exists());
    assert_eq!(stale.state().version, version);
    Ok(())
}

#[tokio::test]
async fn expired_compaction_and_optimization_report_the_winning_version() -> TestResult {
    use crate::table::{OptimizeError, VacuumMode};
    for (optimize, reclaim_dir) in [
        (false, "data"),
        (true, "data"),
        (false, SEGMENT_COVERAGE_DIR),
        (true, SEGMENT_COVERAGE_DIR),
    ] {
        let (dir, mut stale) = populated().await?;
        let mut winner = stale.clone();
        let base = stale.state().version;
        let (reclaim, mut expected_files): (Vec<_>, Vec<_>) = artifacts(&stale)
            .await?
            .into_iter()
            .partition(|path| Path::new(path).starts_with(reclaim_dir));
        for path in &reclaim {
            std::fs::File::options()
                .write(true)
                .open(dir.path().join(path))?
                .set_modified(std::time::SystemTime::UNIX_EPOCH)?;
        }
        let mut pause =
            storage::pause_write_new_after_create(dir.path().join(SEGMENT_COVERAGE_DIR));
        let mut staging = Box::pin(async {
            if optimize {
                stale.optimize().await.map(|_| ())
            } else {
                stale.compact().await.map(|_| ())
            }
        });
        tokio::select! {
            () = pause.wait_until_paused() => {},
            result = &mut staging => panic!("finished before staging pause: {result:?}"),
        }
        winner.compact().await?;
        for version in 1..=winner.state().version {
            set_commit_timestamp(dir.path(), version, chrono::DateTime::UNIX_EPOCH)?;
        }
        let cutoff = utc_datetime(2001, 1, 1, 0, 0, 0);
        let report = winner.vacuum(cutoff, VacuumMode::Apply).await?;
        assert_eq!(report.oldest_retained_version_after, base + 1);
        assert_eq!(report.deleted_files, reclaim.len());
        pause.release();
        let error = staging.await.unwrap_err();
        let conflict = match error {
            TableError::Optimize { source } if optimize => {
                let OptimizeError::Commit { source } = *source else {
                    panic!("expected version conflict: {source}");
                };
                source
            }
            TableError::Compact { source } if !optimize => {
                let CompactError::Commit { source } = *source else {
                    panic!("expected version conflict: {source}");
                };
                source
            }
            other => panic!("expected version conflict: {other}"),
        };
        assert!(
            matches!(conflict, CommitError::Conflict { expected, found, .. } if expected == base && found == base + 1)
        );
        assert_eq!(stale.state().version, base);
        for segment in winner.state().segments.values() {
            expected_files.push(segment.path.clone());
            expected_files.push(segment.coverage_path.clone().unwrap());
        }
        expected_files.sort();
        assert_eq!(artifacts(&winner).await?, expected_files);
    }
    Ok(())
}

#[tokio::test]
async fn stale_writer_cleans_its_own_files_and_keeps_winners_readable() -> TestResult {
    let (dir, mut stale) = populated().await?;
    let previous = stale.state().clone();
    let mut winner = stale.clone();
    let mut expected = artifacts(&winner).await?;
    let mut pause = storage::pause_write_new_after_create(dir.path().join(SEGMENT_COVERAGE_DIR));
    let mut compaction = Box::pin(stale.compact());
    tokio::select! {
        () = pause.wait_until_paused() => {},
        result = &mut compaction => panic!("finished before staging pause: {result:?}"),
    }
    winner.compact().await?;
    for segment in winner.state().segments.values() {
        expected.push(segment.path.clone());
        expected.push(segment.coverage_path.clone().unwrap());
    }
    expected.sort();
    pause.release();
    assert!(
        matches!(compaction.await, Err(TableError::Compact { source }) if matches!(source.as_ref(), CompactError::Commit {
            source: CommitError::Conflict { .. }
        }))
    );
    assert_eq!(stale.state(), &previous);
    assert_eq!(expected, artifacts(&winner).await?);
    assert_eq!(rows(&winner).await?, rows(&stale).await?);
    Ok(())
}

#[tokio::test]
async fn uncertain_publication_keeps_replacements_and_leaves_handle_on_old_snapshot() -> TestResult
{
    for published in [false, true] {
        let (dir, mut table) = populated().await?;
        let old = table.state().clone();
        let expected = rows(&table).await?;
        let before = artifacts(&table).await?;
        if published {
            storage::inject_parent_sync_failure(dir.path().join(layout::current_rel_path()));
        } else {
            storage::inject_write_new_failure(
                dir.path().join(layout::commit_rel_path(old.version + 1)),
                true,
            );
        }
        let Err(TableError::Compact { source }) = table.compact().await else {
            panic!("expected uncertain commit");
        };
        let CompactError::Commit { source } = *source else {
            panic!("unexpected compact error: {source:?}");
        };
        assert!(source.may_have_committed());
        assert_eq!(
            matches!(source, CommitError::PublicationUncertain { .. }),
            published
        );
        assert_eq!(table.state(), &old);
        let after = artifacts(&table).await?;
        assert_eq!(after.len(), before.len() + 4);
        assert!(before.iter().all(|path| after.contains(path)));
        let reopened = TimeSeriesTable::open(table.location().clone()).await?;
        assert_eq!(reopened.state().version, old.version + u64::from(published));
        assert_eq!(rows(&reopened).await?, expected);
        for segment in reopened.state().segments.values() {
            assert!(
                dir.path()
                    .join(segment.coverage_path.as_ref().unwrap())
                    .is_file()
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn cancelling_before_current_rename_rolls_back_outputs_and_commit() -> TestResult {
    let (dir, mut table) = populated().await?;
    let old = table.state().clone();
    let before = artifacts(&table).await?;
    let mut pause =
        storage::pause_atomic_write_before_rename(dir.path().join(layout::current_rel_path()));
    let mut future = Box::pin(table.compact());
    tokio::select! {
        () = pause.wait_until_paused() => {},
        result = &mut future => panic!("finished before publication pause: {result:?}"),
    }
    drop(future);
    pause.release();
    assert_eq!(before, artifacts(&table).await?);
    assert!(
        !dir.path()
            .join(layout::commit_rel_path(old.version + 1))
            .exists()
    );
    assert_eq!(
        TimeSeriesTable::open(table.location().clone())
            .await?
            .state(),
        &old
    );
    Ok(())
}

#[tokio::test]
async fn rollback_reports_both_commit_and_cleanup_failure() -> TestResult {
    let (dir, mut table) = populated().await?;
    let state = table.state().clone();
    let before = artifacts(&table).await?;
    storage::inject_write_new_failure(
        dir.path().join(layout::commit_rel_path(state.version + 1)),
        false,
    );
    storage::inject_cleanup_failure(dir.path().join(layout::ENTITY_REWRITE_DATA_DIR));
    let Err(TableError::Compact { source }) = table.compact().await else {
        panic!("expected commit and cleanup errors");
    };
    let CompactError::Cleanup { source, failures } = *source else {
        panic!("unexpected compact error: {source:?}");
    };
    assert!(matches!(*source, CompactError::Commit { source } if !source.may_have_committed()));
    assert_eq!(failures.len(), 1);
    assert_eq!(table.state(), &state);
    // Drop retries the failed unlink after the one-shot failure.
    assert_eq!(before, artifacts(&table).await?);
    Ok(())
}

#[tokio::test]
async fn no_op_checks_version_and_writer_protocol() -> TestResult {
    let (_dir, mut table) = populated().await?;
    table.compact().await?;
    let mut stale = table.clone();
    let mut meta = table.state().table_meta.clone();
    meta.required_writer_features.insert("future_writer".into());
    table
        .log
        .commit_with_expected_version(
            table.state().version,
            vec![LogAction::UpdateTableMeta(meta)],
        )
        .await?;
    assert!(
        matches!(stale.compact().await, Err(TableError::Compact { source }) if matches!(source.as_ref(), CompactError::Commit {
            source: CommitError::Conflict { .. }
        }))
    );
    table.refresh().await?;
    assert!(
        matches!(table.compact().await, Err(TableError::Compact { source }) if matches!(source.as_ref(), CompactError::Protocol { .. }))
    );
    Ok(())
}
