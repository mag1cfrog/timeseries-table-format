//! Errors from planning, staging, and publishing compaction.

use crate::{
    coverage::{CoverageSidecarError, SegmentCoverageError},
    metadata::schema_compat::SchemaCompatibilityError,
    storage::StorageError,
    transaction_log::{CommitError, SegmentError},
};
use snafu::Snafu;

/// A compaction failed before or during publication.
#[derive(Debug, Snafu)]
#[snafu(module)]
#[non_exhaustive]
pub enum CompactError {
    /// The inputs or staged replacements violated a compaction invariant.
    #[snafu(display("Invalid compaction plan or output: {reason}"))]
    Invalid {
        /// Invariant that failed.
        reason: &'static str,
    },
    /// A source Parquet footer disagrees with the committed segment metadata.
    #[snafu(display(
        "Compaction source {path} differs from snapshot for {field}: expected {expected}, found {found}"
    ))]
    SourceMetadataMismatch {
        /// Table-relative path of the source segment.
        path: String,
        /// First differing metadata field.
        field: &'static str,
        /// Value in the committed snapshot.
        expected: String,
        /// Value observed in storage.
        found: String,
    },
    /// Segment bounds could not be ordered for planning.
    #[snafu(context(false), display("Compaction planning failed: {source}"))]
    Plan {
        /// Invalid ordered-index bounds.
        source: crate::IndexValueError,
    },
    /// The snapshot requires an unsupported writer feature.
    #[snafu(context(false), display("Compaction protocol error: {source}"))]
    Protocol {
        /// Original compatibility failure.
        source: crate::TableProtocolError,
    },
    /// A segment could not be aligned to the table schema.
    #[snafu(context(false), display("Compaction schema error: {source}"))]
    Schema {
        /// Original schema failure.
        #[snafu(source(from(SchemaCompatibilityError, Box::new)), backtrace)]
        source: Box<SchemaCompatibilityError>,
    },
    /// A storage operation failed.
    #[snafu(context(false), display("Compaction storage error: {source}"))]
    Storage {
        /// Original storage failure.
        #[snafu(backtrace)]
        source: StorageError,
    },
    /// A Parquet file could not be read or written.
    #[snafu(context(false), display("Compaction Parquet error: {source}"))]
    Parquet {
        /// Original Parquet failure.
        source: parquet::errors::ParquetError,
    },
    /// Preparing a Single segment for a combined entity rewrite failed.
    #[snafu(context(false), display("Compaction entity source failed: {source}"))]
    EntitySource {
        /// Original validation or read failure.
        #[snafu(
            source(from(crate::formats::parquet::EntityRewriteError, Box::new)),
            backtrace
        )]
        source: Box<crate::formats::parquet::EntityRewriteError>,
    },
    /// An Arrow batch could not be processed.
    #[snafu(context(false), display("Compaction batch error: {source}"))]
    Arrow {
        /// Original Arrow failure.
        source: arrow::error::ArrowError,
    },
    /// Physical segment metadata could not be verified.
    #[snafu(
        context(false),
        display("Compaction segment inspection failed: {source}")
    )]
    Inspection {
        /// Original segment inspection failure.
        #[snafu(source(from(SegmentError, Box::new)), backtrace)]
        source: Box<SegmentError>,
    },
    /// Exact entity coverage could not be computed.
    #[snafu(context(false), display("Compaction coverage error: {source}"))]
    Coverage {
        /// Original coverage failure.
        #[snafu(source(from(SegmentCoverageError, Box::new)), backtrace)]
        source: Box<SegmentCoverageError>,
    },
    /// A coverage sidecar could not be read or written.
    #[snafu(context(false), display("Compaction sidecar error: {source}"))]
    Sidecar {
        /// Original sidecar failure.
        #[snafu(backtrace)]
        source: CoverageSidecarError,
    },
    /// Snapshot version checking or publication failed.
    #[snafu(context(false), display("Compaction commit failed: {source}"))]
    Commit {
        /// Original commit failure, including conflict or uncertainty.
        #[snafu(backtrace)]
        source: CommitError,
    },
    /// Staging or publication failed and rollback could not remove every owned file.
    #[snafu(display("{source}; compaction cleanup also failed: [{}]", failures.iter().map(ToString::to_string).collect::<Vec<_>>().join("; ")))]
    Cleanup {
        /// Original staging or publication failure.
        #[snafu(backtrace)]
        source: Box<CompactError>,
        /// Files that could not be removed during rollback.
        failures: Vec<StorageError>,
    },
}

impl CompactError {
    pub(crate) fn with_cleanup_failures(self, failures: Vec<StorageError>) -> Self {
        if failures.is_empty() {
            self
        } else {
            Self::Cleanup {
                source: Box::new(self),
                failures,
            }
        }
    }
}
