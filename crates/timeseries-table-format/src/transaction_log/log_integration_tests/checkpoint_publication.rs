use std::fs::{self, File};

use super::*;
use crate::{
    CheckpointError, TableError, TimeSeriesTable, storage,
    transaction_log::checkpoint::{decode_checkpoint, encode_checkpoint},
};

#[tokio::test]
async fn publication_pins_one_version_and_allows_concurrent_commits() -> TestResult {
    let (tmp, store) = create_test_log_store();
    let table = TimeSeriesTable::create(store.location().clone(), sample_table_meta()).await?;
    let latest = tmp.path().join(layout::latest_checkpoint_rel_path());
    let checkpoint = tmp.path().join(layout::checkpoint_rel_path(1));
    let mut pause = storage::pause_atomic_write_before_rename(latest.clone());
    let writer = table.clone();
    let publishing = tokio::spawn(async move { writer.write_checkpoint().await });
    pause.wait_until_paused().await;

    assert!(!latest.exists());
    assert_eq!(
        decode_checkpoint(File::open(&checkpoint)?, 1)?,
        *table.state()
    );
    assert!(matches!(
        table.write_checkpoint().await,
        Err(TableError::Checkpoint {
            source: CheckpointError::InProgress
        })
    ));
    store
        .commit_with_expected_version(1, vec![LogAction::AddSegment(sample_segment("new", 2))])
        .await?;
    pause.release();
    assert_eq!(publishing.await??, 1);
    assert_eq!(fs::read_to_string(&latest)?, "1\n");

    assert_eq!(table.write_checkpoint().await?, 2);
    assert_eq!(table.state().version, 1);
    assert_eq!(store.load_current_version().await?, 2);
    assert_eq!(fs::read_to_string(latest)?, "2\n");
    assert_eq!(
        decode_checkpoint(File::open(checkpoint)?, 1)?,
        *table.state()
    );
    assert_eq!(
        decode_checkpoint(
            File::open(tmp.path().join(layout::checkpoint_rel_path(2)))?,
            2
        )?,
        store.rebuild_table_state().await?
    );
    Ok(())
}

#[tokio::test]
async fn a_newer_checkpoint_supersedes_an_earlier_replay() -> TestResult {
    let (tmp, store) = create_test_log_store();
    let table = TimeSeriesTable::create(store.location().clone(), sample_table_meta()).await?;
    let earlier = table.state();
    store
        .commit_with_expected_version(1, vec![LogAction::AddSegment(sample_segment("new", 2))])
        .await?;
    assert_eq!(table.write_checkpoint().await?, 2);
    assert!(matches!(
        store.publish_checkpoint(earlier.clone()).await,
        Err(CheckpointError::Superseded {
            selected: 1,
            published: 2
        })
    ));
    assert!(!tmp.path().join(layout::checkpoint_rel_path(1)).exists());
    assert_eq!(
        fs::read_to_string(tmp.path().join(layout::latest_checkpoint_rel_path()))?,
        "2\n"
    );
    Ok(())
}

#[tokio::test]
async fn retry_reuses_the_finished_file_before_and_after_pointer_rename() -> TestResult {
    let (tmp, store) = create_test_log_store();
    let table = TimeSeriesTable::create(store.location().clone(), sample_table_meta()).await?;
    let latest = tmp.path().join(layout::latest_checkpoint_rel_path());
    let checkpoint = tmp.path().join(layout::checkpoint_rel_path(1));

    storage::inject_parent_sync_failure(checkpoint.clone());
    assert!(table.write_checkpoint().await.is_err());
    assert!(!latest.exists());
    File::options()
        .write(true)
        .open(&checkpoint)?
        .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(12345))?;
    let metadata = fs::metadata(&checkpoint)?;
    let mut pause = storage::pause_atomic_write_before_rename(latest.clone());
    let writer = table.clone();
    let task = tokio::spawn(async move { writer.write_checkpoint().await });
    pause.wait_until_paused().await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    pause.release();
    assert!(!latest.exists());
    assert!(
        storage::temporary_files_in(&tmp.path().join(layout::checkpoint_rel_dir()))?.is_empty()
    );

    storage::inject_parent_sync_failure(latest.clone());
    assert!(table.write_checkpoint().await.is_err());
    assert_eq!(fs::read_to_string(&latest)?, "1\n");
    assert_eq!(table.write_checkpoint().await?, 1);
    assert_eq!(metadata.modified()?, fs::metadata(checkpoint)?.modified()?);
    Ok(())
}

#[tokio::test]
async fn rejects_mismatched_or_missing_published_files_and_invalid_pointers() -> TestResult {
    let (tmp, store) = create_test_log_store();
    let table = TimeSeriesTable::create(store.location().clone(), sample_table_meta()).await?;
    assert_eq!(table.write_checkpoint().await?, 1);
    let latest = tmp.path().join(layout::latest_checkpoint_rel_path());
    let path = tmp.path().join(layout::checkpoint_rel_path(1));
    fs::remove_file(&path)?;
    assert!(matches!(
        table.write_checkpoint().await,
        Err(TableError::Checkpoint {
            source: CheckpointError::Storage {
                source: StorageError::NotFound { .. }
            }
        })
    ));
    assert!(!path.exists());

    fs::remove_file(&latest)?;
    let mut other = table.state().clone();
    let segment = sample_segment("other", 1);
    other.segments.insert(segment.path.clone(), segment);
    encode_checkpoint(&other, File::create_new(&path)?)?;
    assert!(matches!(
        table.write_checkpoint().await,
        Err(TableError::Checkpoint {
            source: CheckpointError::StateMismatch { version: 1 }
        })
    ));
    assert_eq!(decode_checkpoint(File::open(&path)?, 1)?, other);
    assert!(!latest.exists());

    for contents in ["", "0", "2", "broken"] {
        fs::write(&latest, contents)?;
        assert!(matches!(
            table.write_checkpoint().await,
            Err(TableError::Checkpoint {
                source: CheckpointError::InvalidLatest { .. }
            })
        ));
        assert_eq!(fs::read_to_string(&latest)?, contents);
    }
    Ok(())
}

#[tokio::test]
async fn checkpoint_requires_writer_support_and_all_log_actions() -> TestResult {
    let (tmp, store) = create_test_log_store();
    let table = TimeSeriesTable::create(store.location().clone(), sample_table_meta()).await?;
    let path = tmp.path().join(layout::commit_rel_path(1));
    let mut commit = serde_json::from_slice::<serde_json::Value>(&fs::read(&path)?)?;
    commit["actions"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({"FutureAction":{}}));
    fs::write(&path, serde_json::to_vec(&commit)?)?;
    assert!(matches!(
        table.write_checkpoint().await,
        Err(TableError::Checkpoint {
            source: CheckpointError::UnknownAction { version: 1 }
        })
    ));
    commit["actions"].as_array_mut().unwrap().pop();
    commit["actions"][0]["UpdateTableMeta"]["required_writer_features"] =
        serde_json::json!(["future_writer"]);
    fs::write(&path, serde_json::to_vec(&commit)?)?;
    assert!(matches!(
        table.write_checkpoint().await,
        Err(TableError::Checkpoint {
            source: CheckpointError::Log {
                source: CommitError::Protocol { .. }
            }
        })
    ));
    assert!(!tmp.path().join(layout::checkpoint_rel_dir()).exists());
    Ok(())
}

#[tokio::test]
async fn failed_parquet_write_preserves_the_previous_latest() -> TestResult {
    let (tmp, store) = create_test_log_store();
    let table = TimeSeriesTable::create(store.location().clone(), sample_table_meta()).await?;
    table.write_checkpoint().await?;
    store
        .commit_with_expected_version(1, vec![LogAction::AddSegment(sample_segment("new", 1))])
        .await?;
    let next = tmp.path().join(layout::checkpoint_rel_path(2));
    storage::inject_output_finish_failure(next.clone());
    assert!(matches!(
        table.write_checkpoint().await,
        Err(TableError::Checkpoint {
            source: CheckpointError::Storage { .. }
        })
    ));
    assert!(!next.exists());
    assert!(
        storage::temporary_files_in(&tmp.path().join(layout::checkpoint_rel_dir()))?.is_empty()
    );
    let latest = tmp.path().join(layout::latest_checkpoint_rel_path());
    assert_eq!(fs::read_to_string(&latest)?, "1\n");
    assert_eq!(table.write_checkpoint().await?, 2);
    assert_eq!(fs::read_to_string(latest)?, "2\n");
    Ok(())
}

#[tokio::test]
async fn checkpoint_requires_a_durable_current_before_publishing() -> TestResult {
    let (tmp, store) = create_test_log_store();
    let table = TimeSeriesTable::create(store.location().clone(), sample_table_meta()).await?;
    table.write_checkpoint().await?;
    let current = tmp.path().join(layout::current_rel_path());
    storage::inject_parent_sync_failure(current.clone());
    assert!(matches!(
        store
            .commit_with_expected_version(1, vec![LogAction::AddSegment(sample_segment("new", 1))])
            .await,
        Err(CommitError::PublicationUncertain { .. })
    ));
    assert_eq!(store.load_current_version().await?, 2);
    storage::inject_parent_sync_failure(current);
    assert!(matches!(
        table.write_checkpoint().await,
        Err(TableError::Checkpoint {
            source: CheckpointError::Storage { .. }
        })
    ));
    assert!(!tmp.path().join(layout::checkpoint_rel_path(2)).exists());
    assert_eq!(
        fs::read_to_string(tmp.path().join(layout::latest_checkpoint_rel_path()))?,
        "1\n"
    );
    assert_eq!(table.write_checkpoint().await?, 2);
    Ok(())
}

#[tokio::test]
async fn create_rejects_a_restored_checkpoint_before_writing_commit_one() -> TestResult {
    let (original, old_log) = create_test_log_store();
    let old = TimeSeriesTable::create(old_log.location().clone(), sample_table_meta()).await?;
    old.write_checkpoint().await?;
    let (restored, new_log) = create_test_log_store();
    fs::create_dir_all(restored.path().join(layout::log_rel_dir()))?;
    fs::rename(
        original.path().join(layout::checkpoint_rel_dir()),
        restored.path().join(layout::checkpoint_rel_dir()),
    )?;

    let mut new_index = sample_time_index_spec();
    new_index.column = "new_timestamp".into();
    let new_meta = TableMeta::new_time_series(new_index);
    let result = TimeSeriesTable::create(new_log.location().clone(), new_meta).await;
    assert!(matches!(
        result,
        Err(TableError::Create {
            source: crate::CreateTableError::Commit {
                source: CommitError::ExistingCheckpointPointer
            }
        })
    ));
    assert!(!restored.path().join(layout::commit_rel_path(1)).exists());
    assert!(!restored.path().join(layout::current_rel_path()).exists());
    assert_eq!(
        fs::read_to_string(restored.path().join(layout::latest_checkpoint_rel_path()))?,
        "1\n"
    );
    Ok(())
}

#[tokio::test]
async fn published_checkpoint_compresses_every_column_with_zstd() -> TestResult {
    use parquet::{basic::Compression, file::metadata::ParquetMetaDataReader};

    let (tmp, store) = create_test_log_store();
    let table = TimeSeriesTable::create(store.location().clone(), sample_table_meta()).await?;
    store
        .commit_with_expected_version(1, vec![LogAction::AddSegment(sample_segment("one", 1))])
        .await?;
    let version = table.write_checkpoint().await?;
    let file = File::open(tmp.path().join(layout::checkpoint_rel_path(version)))?;
    let footer = ParquetMetaDataReader::new().parse_and_finish(&file)?;
    assert_eq!(footer.file_metadata().num_rows(), 1);
    assert!(footer.num_row_groups() > 0);
    for group in footer.row_groups() {
        assert!(group.num_columns() > 0);
        for column in group.columns() {
            assert!(
                matches!(column.compression(), Compression::ZSTD(_)),
                "{}",
                column.column_path()
            );
        }
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn cancelled_encoder_keeps_its_lock_while_commits_proceed() -> TestResult {
    use std::{sync::mpsc, thread, time::Duration};
    let (tmp, store) = create_test_log_store();
    let table = TimeSeriesTable::create(store.location().clone(), sample_table_meta()).await?;
    let checkpoint = tmp.path().join(layout::checkpoint_rel_path(1));
    let latest = tmp.path().join(layout::latest_checkpoint_rel_path());
    let (entered, encoding) = futures::channel::oneshot::channel();
    let (release, resume) = mpsc::channel();
    let timeout = Duration::from_secs(10);
    storage::on_first_output_write(
        checkpoint.clone(),
        Box::new(move || {
            let _ = entered.send(thread::current().id());
            // Keep a regression on the runtime thread from hanging the test.
            let _ = resume.recv_timeout(timeout);
        }),
    );
    let writer = table.clone();
    let task = tokio::spawn(async move { writer.write_checkpoint().await });
    assert_ne!(
        tokio::time::timeout(timeout, encoding).await??,
        thread::current().id()
    );
    store
        .commit_with_expected_version(1, vec![LogAction::AddSegment(sample_segment("new", 1))])
        .await?;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(matches!(
        table.write_checkpoint().await,
        Err(TableError::Checkpoint {
            source: CheckpointError::InProgress
        })
    ));
    release.send(())?;
    let location = store.location().as_ref();
    let lock_path = layout::checkpoint_lock_rel_path();
    tokio::time::timeout(timeout, async {
        loop {
            if let Some(lock) = storage::try_acquire_publication_lock(location, &lock_path).await? {
                drop(lock);
                return Ok::<_, StorageError>(());
            }
            tokio::task::yield_now().await;
        }
    })
    .await??;
    assert!(checkpoint.is_file());
    assert!(!latest.exists());
    assert_eq!(table.write_checkpoint().await?, 2);
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn retry_validates_and_reuses_a_linked_checkpoint() -> TestResult {
    let (tmp, store) = create_test_log_store();
    let table = TimeSeriesTable::create(store.location().clone(), sample_table_meta()).await?;
    table.write_checkpoint().await?;
    let latest = tmp.path().join(layout::latest_checkpoint_rel_path());
    let path = tmp.path().join(layout::checkpoint_rel_path(1));
    let target = tmp.path().join("restored.parquet");
    fs::rename(&path, &target)?;
    std::os::unix::fs::symlink(&target, &path)?;

    assert_eq!(
        TimeSeriesTable::open(store.location().clone())
            .await?
            .state(),
        table.state()
    );
    assert_eq!(table.write_checkpoint().await?, 1);
    fs::remove_file(&latest)?;
    assert_eq!(table.write_checkpoint().await?, 1);
    assert_eq!(fs::read_link(&path)?, target);
    assert_eq!(fs::read_to_string(&latest)?, "1\n");

    fs::remove_file(&latest)?;
    fs::remove_file(&target)?;
    assert!(table.write_checkpoint().await.is_err());
    assert_eq!(fs::read_link(path)?, target);
    assert!(!latest.exists());
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn publishing_preserves_existing_temporary_siblings() -> TestResult {
    let (tmp, store) = create_test_log_store();
    let table = TimeSeriesTable::create(store.location().clone(), sample_table_meta()).await?;
    fs::create_dir_all(tmp.path().join(layout::checkpoint_rel_dir()))?;
    let target = tmp.path().join("existing-file");
    fs::write(&target, b"keep")?;
    let siblings = [
        tmp.path()
            .join(layout::checkpoint_rel_path(1))
            .with_extension("tmp"),
        tmp.path()
            .join(layout::latest_checkpoint_rel_path())
            .with_extension("tmp"),
    ];
    for path in &siblings {
        std::os::unix::fs::symlink(&target, path)?;
    }

    let reserved = tmp
        .path()
        .join(layout::checkpoint_rel_dir())
        .join("WRITE_LOCK.pending.tmp");
    std::os::unix::fs::symlink(&target, &reserved)?;
    assert!(table.write_checkpoint().await.is_err());
    assert_eq!(fs::read_link(&reserved)?, target);
    fs::remove_file(reserved)?;

    assert_eq!(table.write_checkpoint().await?, 1);
    assert_eq!(fs::read(&target)?, b"keep");
    for path in siblings {
        assert_eq!(fs::read_link(path)?, target);
    }
    assert_eq!(
        TimeSeriesTable::open(store.location().clone())
            .await?
            .state(),
        table.state()
    );
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn retry_reclaims_temporary_file_after_process_kill() -> TestResult {
    use std::{env, os::unix::process::ExitStatusExt, path::PathBuf, process::Command};

    const CHILD_TABLE: &str = "TSF_TEST_KILLED_PUBLISHER_TABLE";
    if let Some(root) = env::var_os(CHILD_TABLE) {
        let root = PathBuf::from(root);
        return kill_publisher_at_staging_boundary(&root).await;
    }

    let temp = tempfile::tempdir()?;
    for stage in ["current", "parquet", "latest"] {
        let root = temp.path().join(stage);
        let location = TableLocation::local(&root);
        let table = TimeSeriesTable::create(location.clone(), sample_table_meta()).await?;
        let store = TransactionLogStore::new(location.clone());
        let child = Command::new(env::current_exe()?)
            .arg("retry_reclaims_temporary_file_after_process_kill")
            .env(CHILD_TABLE, &root)
            .output()?;
        assert_eq!(child.status.signal(), Some(libc::SIGKILL), "{child:?}");

        let directory = root.join(if stage == "current" {
            layout::log_rel_dir()
        } else {
            layout::checkpoint_rel_dir()
        });
        let debris = storage::temporary_files_in(&directory)?;
        assert_eq!(debris.len(), 1, "{stage}");
        assert_eq!(
            TimeSeriesTable::open(location.clone()).await?.state(),
            table.state()
        );
        let neighbor = directory.join(".tsf-aaaaaaaa-aaaa-4aaa-aaaa-aaaaaaaaaaaa.tmp");
        fs::write(&neighbor, b"unrelated")?;
        assert_eq!(
            store
                .commit_with_expected_version(
                    1,
                    vec![LogAction::AddSegment(sample_segment("new", 2))]
                )
                .await?,
            2
        );
        if stage != "current" {
            assert_eq!(table.write_checkpoint().await?, 2);
        }
        assert!(
            !debris[0].exists(),
            "{stage} retry left its temporary file behind"
        );
        assert_eq!(fs::read(neighbor)?, b"unrelated");
        let reopened = TimeSeriesTable::open(location).await?;
        assert_eq!(
            reopened.state(),
            &store.replay_full_history(|_, _, _| {}).await?.0
        );
    }
    Ok(())
}

#[cfg(unix)]
async fn kill_publisher_at_staging_boundary(root: &std::path::Path) -> TestResult {
    let table = TimeSeriesTable::open(TableLocation::local(root)).await?;
    let store = TransactionLogStore::new(TableLocation::local(root));
    let kill = || {
        // SIGKILL terminates the whole test process without dropping its guards.
        unsafe { libc::raise(libc::SIGKILL) };
        unreachable!();
    };
    let stage = root.file_name().unwrap().to_str().unwrap();
    if stage == "parquet" {
        storage::on_first_output_write(root.join(layout::checkpoint_rel_path(1)), Box::new(kill));
        table.write_checkpoint().await?;
    } else {
        let pointer = if stage == "current" {
            layout::current_rel_path()
        } else {
            layout::latest_checkpoint_rel_path()
        };
        let mut pause = storage::pause_atomic_write_before_rename(root.join(pointer));
        let publish = async {
            if stage == "current" {
                store
                    .commit_with_expected_version(
                        1,
                        vec![LogAction::AddSegment(sample_segment("new", 2))],
                    )
                    .await?;
            } else {
                table.write_checkpoint().await?;
            }
            Ok::<_, Box<dyn std::error::Error>>(())
        };
        // Keep the suspended writer alive until SIGKILL.
        tokio::pin!(publish);
        tokio::select! {
            result = &mut publish => result?,
            () = pause.wait_until_paused() => kill(),
        }
    }
    panic!("publisher finished before reaching the {stage} kill point");
}
