//! Sort and merge Arrow batches using the table's ordered index.

use arrow::array::make_comparator;
use futures::{TryStreamExt, stream::Fuse};

use super::{
    ArrowError, Backtrace, EntityRewriteError, INSPECTION_BATCH_SIZE, RecordBatch, RewriteBatches,
    SortOptions, StreamExt, interleave_record_batch, invalid_input, sort_to_indices, stream,
    take_record_batch,
};

pub(super) fn sort_batch(
    batch: &RecordBatch,
    index_column: &str,
    path: &str,
) -> Result<RecordBatch, EntityRewriteError> {
    let index = batch
        .column_by_name(index_column)
        .ok_or_else(|| invalid_input("missing ordered index column"))?;
    let sorted = sort_to_indices(index.as_ref(), Some(SortOptions::default()), None)
        .map_err(|source| arrow_error(path, source))?;
    take_record_batch(batch, &sorted).map_err(|source| arrow_error(path, source))
}

pub(super) fn sliced_batches(batch: RecordBatch) -> RewriteBatches<'static> {
    let rows = batch.num_rows();
    stream::iter(
        (0..rows)
            .step_by(INSPECTION_BATCH_SIZE)
            .map(move |offset| Ok(batch.slice(offset, INSPECTION_BATCH_SIZE.min(rows - offset)))),
    )
    .boxed()
}

struct RunCursor {
    input: Fuse<RewriteBatches<'static>>,
    batch: Option<RecordBatch>,
    row: usize,
}

impl RunCursor {
    fn new(input: RewriteBatches<'static>) -> Self {
        Self {
            input: input.fuse(),
            batch: None,
            row: 0,
        }
    }

    async fn fill(&mut self) -> Result<(), EntityRewriteError> {
        if self
            .batch
            .as_ref()
            .is_some_and(|batch| self.row < batch.num_rows())
        {
            return Ok(());
        }
        self.batch = None;
        self.row = 0;
        while let Some(batch) = self.input.try_next().await? {
            if batch.num_rows() != 0 {
                self.batch = Some(batch);
                break;
            }
        }
        Ok(())
    }

    fn take_remaining_batch(&mut self) -> Option<RecordBatch> {
        self.batch
            .take()
            .map(|batch| batch.slice(self.row, batch.num_rows() - self.row))
    }
}

pub(super) fn merge_runs(
    left: RewriteBatches<'static>,
    right: RewriteBatches<'static>,
    index_column: usize,
    path: String,
) -> RewriteBatches<'static> {
    stream::try_unfold(
        (RunCursor::new(left), RunCursor::new(right), path),
        move |(mut left, mut right, path)| async move {
            tokio::task::yield_now().await;
            left.fill().await?;
            right.fill().await?;
            let batch = match (&left.batch, &right.batch) {
                (Some(a), Some(b)) => {
                    let compare = make_comparator(
                        a.column(index_column).as_ref(),
                        b.column(index_column).as_ref(),
                        SortOptions::default(),
                    )
                    .map_err(|source| arrow_error(&path, source))?;
                    let limit = INSPECTION_BATCH_SIZE
                        .min(a.num_rows() - left.row + b.num_rows() - right.row);
                    let mut indices = Vec::with_capacity(limit);
                    while left.row < a.num_rows()
                        && right.row < b.num_rows()
                        && indices.len() < limit
                    {
                        if compare(left.row, right.row).is_le() {
                            indices.push((0, left.row));
                            left.row += 1;
                        } else {
                            indices.push((1, right.row));
                            right.row += 1;
                        }
                    }
                    Some(
                        interleave_record_batch(&[a, b], &indices)
                            .map_err(|source| arrow_error(&path, source))?,
                    )
                }
                (Some(_), None) => left.take_remaining_batch(),
                (None, Some(_)) => right.take_remaining_batch(),
                (None, None) => None,
            };
            Ok(batch.map(|batch| (batch, (left, right, path))))
        },
    )
    .boxed()
}

fn arrow_error(path: &str, source: ArrowError) -> EntityRewriteError {
    EntityRewriteError::Arrow {
        path: path.to_owned(),
        source,
        backtrace: Backtrace::capture(),
    }
}
