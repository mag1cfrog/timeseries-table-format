//! Atomic publication of merged Parquet segments.

use snafu::ResultExt;
use std::num::NonZeroU64;

use crate::{
    table::{
        CompactError, TableError, TimeSeriesTable,
        compaction::{plan_compaction, staging::stage_plan},
        error::CompactSnafu,
    },
    transaction_log::LogAction,
};

/// Result of compacting a table snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactReport {
    /// Snapshot used to select inputs.
    pub starting_version: u64,
    /// Published version, or the starting version for a no-op.
    pub committed_version: u64,
    /// Number of previously live segments replaced.
    pub source_segments_replaced: usize,
    /// Number of replacement segments made live.
    pub replacement_segments_written: usize,
    /// True if no segments needed replacement.
    pub no_op: bool,
}

impl TimeSeriesTable {
    /// Merge small segments with a 1 GiB target. Tables with entity columns merge per entity.
    ///
    /// All replacements become visible in one commit. An empty plan leaves the
    /// version unchanged. Earlier snapshots can read the original files until [`Self::vacuum`] expires those snapshots.
    ///
    /// # Errors
    /// Returns [`TableError::Compact`] for planning, staging, or commit failures.
    /// A concurrent commit conflicts. If publication is uncertain, reopen the
    /// table to determine which segments are live before retrying.
    pub async fn compact(&mut self) -> Result<CompactReport, TableError> {
        self.compact_snapshot(None).await.context(CompactSnafu)
    }

    /// Merge groups whose combined compressed input size fits the target.
    /// Publication and error semantics match [`Self::compact`].
    pub async fn compact_with_target_size(
        &mut self,
        target_file_size_bytes: NonZeroU64,
    ) -> Result<CompactReport, TableError> {
        self.compact_snapshot(Some(target_file_size_bytes))
            .await
            .context(CompactSnafu)
    }

    #[tracing::instrument(name = "table.compact", level = "debug", skip_all, fields(starting_version = self.state.version))]
    async fn compact_snapshot(
        &mut self,
        target: Option<NonZeroU64>,
    ) -> Result<CompactReport, CompactError> {
        self.log.ensure_writable()?;
        self.ensure_write_compatible()?;
        let starting_version = self.state.version;
        self.log.check_current_version(starting_version).await?;
        let plan = plan_compaction(&self.state, target)?;
        let mut staged = stage_plan(self, &plan).await?;
        let mut removed = Vec::new();
        let mut outputs = Vec::new();
        for group in staged.groups {
            removed.extend(group.inputs.iter().map(|s| s.path.clone()));
            outputs.push(group.output);
        }
        let mut report = CompactReport {
            starting_version,
            committed_version: starting_version,
            source_segments_replaced: removed.len(),
            replacement_segments_written: outputs.len(),
            no_op: outputs.is_empty(),
        };
        if report.no_op {
            self.log.check_current_version(starting_version).await?;
            return Ok(report);
        }

        let actions = removed
            .iter()
            .map(|path| LogAction::RemoveSegment { path: path.clone() })
            .chain(outputs.iter().cloned().map(LogAction::AddSegment))
            .collect();
        let result = self
            .log
            .publish_commit(
                starting_version,
                "compact",
                actions,
                Default::default(),
                || {
                    staged.files.preserve();
                },
            )
            .await;
        report.committed_version = match result {
            Ok(version) => version,
            Err(source) if source.may_have_committed() => return Err(source.into()),
            Err(source) => {
                let failures = staged.files.cleanup();
                return Err(CompactError::from(source).with_cleanup_failures(failures));
            }
        };
        for path in removed {
            self.state.segments.remove(&path);
        }
        for meta in outputs {
            self.state.segments.insert(meta.path.clone(), meta);
        }
        self.state.version = report.committed_version;
        Ok(report)
    }
}

#[cfg(test)]
mod tests;
