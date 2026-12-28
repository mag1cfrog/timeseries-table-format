use std::fs;

use super::*;
use crate::{TimeSeriesTable, transaction_log::checkpoint::encode_checkpoint};

#[tokio::test]
async fn open_and_refresh_replay_only_commits_after_the_checkpoint() -> TestResult {
    let (tmp, store) = create_test_log_store();
    let meta = sample_table_meta();
    let mut stale = TimeSeriesTable::create(store.location().clone(), meta.clone()).await?;
    let old = sample_segment("old", 1);
    store
        .commit_with_expected_version(
            1,
            vec![
                LogAction::AddSegment(old.clone()),
                LogAction::AddSegment(sample_segment("kept", 2)),
                LogAction::UpdateTableCoverage {
                    index_kind: sample_time_index_spec().kind,
                    coverage_path: "_coverage/v2.roar".into(),
                },
            ],
        )
        .await?;
    stale.write_checkpoint().await?;
    let updated = meta.with_added_columns(vec![LogicalField {
        name: "size".into(),
        data_type: LogicalDataType::Int64,
        nullable: true,
        metadata: Default::default(),
    }])?;
    store
        .commit_with_expected_version(
            2,
            vec![
                LogAction::UpdateTableMeta(updated),
                LogAction::RemoveSegment { path: old.path },
                LogAction::AddSegment(sample_segment("new", 4)),
            ],
        )
        .await?;
    store
        .commit_with_expected_version(
            3,
            vec![LogAction::UpdateTableCoverage {
                index_kind: sample_time_index_spec().kind,
                coverage_path: "_coverage/v4.roar".into(),
            }],
        )
        .await?;
    let (expected, _) = store.replay_full_history().await?;
    for version in 1..=2 {
        fs::remove_file(tmp.path().join(layout::commit_rel_path(version)))?;
    }

    let reopened = TimeSeriesTable::open(store.location().clone()).await?;
    assert_eq!(*reopened.state(), expected);
    assert!(stale.refresh().await?);
    assert_eq!(*stale.state(), expected);

    fs::remove_file(tmp.path().join(layout::commit_rel_path(3)))?;
    assert!(
        matches!(stale.load_latest_state().await, Err(crate::TableError::StateAccess { source }) if matches!(source.as_ref(), crate::TableStateAccessError::Commit {
            source: CommitError::Storage {
                source: StorageError::NotFound { .. }
            }
        }))
    );
    Ok(())
}

#[tokio::test]
async fn checkpoint_at_current_needs_no_commit_files_even_at_max_version() -> TestResult {
    let (tmp, store) = create_test_log_store();
    let table = TimeSeriesTable::create(store.location().clone(), sample_table_meta()).await?;
    table.write_checkpoint().await?;
    fs::remove_file(tmp.path().join(layout::commit_rel_path(1)))?;
    assert_eq!(
        *TimeSeriesTable::open(store.location().clone())
            .await?
            .state(),
        *table.state()
    );

    let mut state = table.state().clone();
    state.version = u64::MAX;
    encode_checkpoint(
        &state,
        fs::File::create(tmp.path().join(layout::checkpoint_rel_path(u64::MAX)))?,
    )?;
    fs::write(
        tmp.path().join(layout::latest_checkpoint_rel_path()),
        u64::MAX.to_string(),
    )?;
    fs::write(
        tmp.path().join(layout::current_rel_path()),
        u64::MAX.to_string(),
    )?;
    assert_eq!(store.rebuild_table_state().await?, state);
    Ok(())
}

#[tokio::test]
async fn tail_validation_uses_checkpoint_segments_and_schema() -> TestResult {
    let (_tmp, store) = create_test_log_store();
    let meta = sample_table_meta();
    let table = TimeSeriesTable::create(store.location().clone(), meta.clone()).await?;
    let segment = sample_segment("duplicate", 1);
    store
        .commit_with_expected_version(1, vec![LogAction::AddSegment(segment.clone())])
        .await?;
    table.write_checkpoint().await?;
    store
        .commit_with_expected_version(2, vec![LogAction::AddSegment(segment)])
        .await?;
    assert!(matches!(
        store.rebuild_table_state().await,
        Err(CommitError::DuplicateLiveSegmentPath { .. })
    ));

    let (_tmp, store) = create_test_log_store();
    let table = TimeSeriesTable::create(store.location().clone(), meta).await?;
    table.write_checkpoint().await?;
    let incompatible = TableMeta::new_time_series(sample_time_index_spec());
    store
        .commit_with_expected_version(1, vec![LogAction::UpdateTableMeta(incompatible)])
        .await?;
    assert!(matches!(
        store.rebuild_table_state().await,
        Err(CommitError::SchemaEvolution { .. })
    ));
    Ok(())
}

#[tokio::test]
async fn only_an_absent_pointer_falls_back_to_full_replay() -> TestResult {
    let (tmp, store) = create_test_log_store();
    let table = TimeSeriesTable::create(store.location().clone(), sample_table_meta()).await?;
    table.write_checkpoint().await?;
    let latest = tmp.path().join(layout::latest_checkpoint_rel_path());
    let path = tmp.path().join(layout::checkpoint_rel_path(1));
    fs::write(&path, b"broken")?;
    assert!(matches!(
        store.rebuild_table_state().await,
        Err(CommitError::CheckpointDecode { version: 1, .. })
    ));
    fs::remove_file(&latest)?;
    assert_eq!(store.rebuild_table_state().await?, *table.state());

    for contents in ["", "broken", "0", "2"] {
        fs::write(&latest, contents)?;
        assert!(matches!(
            store.rebuild_table_state().await,
            Err(CommitError::InvalidCheckpointPointer { current: 1, .. })
        ));
    }
    fs::write(&latest, "1\n")?;
    fs::remove_file(&path)?;
    assert!(
        matches!(store.rebuild_table_state().await, Err(CommitError::Storage { source: StorageError::NotFound { path, .. } }) if path.ends_with("0000000001.checkpoint.parquet"))
    );
    Ok(())
}

#[tokio::test]
async fn checkpoint_lookup_preserves_a_legacy_file_in_the_table_root() -> TestResult {
    let (tmp, store) = create_test_log_store();
    let legacy_file = tmp.path().join("_checkpoints");
    fs::write(&legacy_file, b"existing user file")?;

    let table = TimeSeriesTable::create(store.location().clone(), sample_table_meta()).await?;
    store
        .commit_with_expected_version(1, vec![LogAction::AddSegment(sample_segment("kept", 2))])
        .await?;
    let reopened = TimeSeriesTable::open(store.location().clone()).await?;
    assert_eq!(reopened.state().version, 2);
    assert!(reopened.state().segments.contains_key("data/kept.parquet"));
    assert_eq!(table.write_checkpoint().await?, 2);
    assert_eq!(fs::read(legacy_file)?, b"existing user file");
    Ok(())
}

#[tokio::test]
async fn checkpoint_publication_preserves_legacy_directory_contents() -> TestResult {
    let (tmp, store) = create_test_log_store();
    let table = TimeSeriesTable::create(store.location().clone(), sample_table_meta()).await?;
    let legacy = tmp.path().join("_checkpoints/table_state");
    fs::create_dir_all(&legacy)?;
    let user_files = ["LATEST", "LATEST.tmp", "0000000001.checkpoint.tmp"];
    for name in user_files {
        fs::write(legacy.join(name), name)?;
    }

    let reopened = TimeSeriesTable::open(store.location().clone()).await?;
    assert_eq!(reopened.state(), table.state());
    assert_eq!(reopened.write_checkpoint().await?, 1);
    let published = tmp.path().join("_timeseries_log/checkpoints");
    assert_eq!(fs::read_to_string(published.join("LATEST"))?, "1\n");
    assert!(published.join("0000000001.checkpoint.parquet").is_file());
    for name in user_files {
        assert_eq!(fs::read_to_string(legacy.join(name))?, name);
    }
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn checkpoint_lookup_reports_a_dangling_latest_link() -> TestResult {
    use std::os::unix::fs::symlink;

    let (tmp, store) = create_test_log_store();
    let table = TimeSeriesTable::create(store.location().clone(), sample_table_meta()).await?;
    table.write_checkpoint().await?;
    let latest = tmp.path().join(layout::latest_checkpoint_rel_path());
    let target = latest.with_file_name("pointer-target");
    fs::rename(&latest, &target)?;
    symlink(&target, &latest)?;
    assert_eq!(store.rebuild_table_state().await?, *table.state());

    fs::remove_file(&target)?;
    assert!(matches!(
        store.rebuild_table_state().await,
        Err(CommitError::Storage { source: StorageError::OtherIo { path, .. } })
            if path.ends_with("LATEST")
    ));
    assert!(table.write_checkpoint().await.is_err());
    assert_eq!(fs::read_link(&latest)?, target);
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn replay_rejects_a_checkpoint_fifo_with_or_without_a_symlink() -> TestResult {
    use std::os::unix::fs::symlink;

    let (tmp, store) = create_test_log_store();
    let table = TimeSeriesTable::create(store.location().clone(), sample_table_meta()).await?;
    table.write_checkpoint().await?;
    let path = tmp.path().join(layout::checkpoint_rel_path(1));
    fs::remove_file(&path)?;
    let fifo_name = std::ffi::CString::new(path.as_os_str().as_encoded_bytes())?;
    // SAFETY: fifo_name supplies a live, NUL-terminated Unix path.
    if unsafe { libc::mkfifo(fifo_name.as_ptr(), 0o600) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    for linked in [false, true] {
        if linked {
            let target = path.with_extension("fifo");
            fs::rename(&path, &target)?;
            symlink(target, &path)?;
        }
        // A read/write peer releases a regressed blocking reader after the timeout.
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            store.rebuild_table_state(),
        )
        .await;
        if result.is_err() {
            fs::OpenOptions::new().read(true).write(true).open(&path)?;
        }
        assert!(matches!(result?, Err(CommitError::Storage {
            source: StorageError::OtherIo { source: crate::storage::StorageBackendError::Filesystem { source }, .. }
        }) if source.kind() == std::io::ErrorKind::InvalidData));
    }
    Ok(())
}

#[tokio::test]
async fn historical_replay_uses_only_applicable_checkpoints_and_commits() -> TestResult {
    let (tmp, store) = create_test_log_store();
    let table = TimeSeriesTable::create(store.location().clone(), sample_table_meta()).await?;
    let mut states = vec![table.state().clone()];
    for version in 2..=4 {
        store
            .commit_with_expected_version(
                version - 1,
                vec![LogAction::AddSegment(sample_segment(
                    &format!("s{version}"),
                    version.try_into()?,
                ))],
            )
            .await?;
        states.push(store.rebuild_table_state().await?);
        if version == 2 {
            table.write_checkpoint().await?;
        }
    }
    assert!(matches!(
        store.rebuild_through(Some(5)).await,
        Err(CommitError::VersionNotFound {
            version: 5,
            current: 4
        })
    ));
    // A later commit must not be decoded when opening an older version.
    fs::write(tmp.path().join(layout::commit_rel_path(4)), b"bad")?;
    assert_eq!(store.rebuild_through(Some(1)).await?, states[0]);
    fs::remove_file(tmp.path().join(layout::commit_rel_path(1)))?;
    assert_eq!(store.rebuild_through(Some(2)).await?, states[1]);
    assert_eq!(store.rebuild_through(Some(3)).await?, states[2]);
    assert!(store.rebuild_through(Some(4)).await.is_err());
    Ok(())
}
