//! Sort and merge Arrow batches using the table's ordered index.

use arrow::{
    array::{MutableArrayData, make_array, make_comparator},
    compute::interleave,
};
use futures::{TryStreamExt, stream::Fuse};

use super::{
    ArrowError, Backtrace, EntityRewriteError, INSPECTION_BATCH_SIZE, RecordBatch, RewriteBatches,
    SortOptions, StreamExt, invalid_input, sort_to_indices, stream, take_record_batch,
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

pub(super) fn gather_rows(
    batches: &[&RecordBatch],
    rows: &[(usize, usize)],
    path: &str,
) -> Result<RecordBatch, EntityRewriteError> {
    let schema = batches[0].schema();
    let columns = (0..schema.fields().len())
        .map(|column| {
            let arrays: Vec<_> = batches
                .iter()
                .map(|batch| batch.column(column).as_ref())
                .collect();
            if !schema.field(column).data_type().is_nested() {
                return interleave(&arrays, rows);
            }
            // Copy ranges so bit-packed lists never allocate an index per child element.
            let data: Vec<_> = arrays.iter().map(|array| array.to_data()).collect();
            let mut selected = MutableArrayData::new(data.iter().collect(), false, rows.len());
            for &(batch, row) in rows {
                selected.try_extend(batch, row, row + 1)?;
            }
            Ok(make_array(selected.freeze()))
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(|source| arrow_error(path, source))?;
    RecordBatch::try_new(schema, columns).map_err(|source| arrow_error(path, source))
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
                    Some(gather_rows(&[a, b], &indices, &path)?)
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{BooleanBuilder, Int64Array, ListBuilder};

    use super::*;

    fn batch(
        index: Vec<i64>,
        flags: &[Option<&[Option<bool>]>],
    ) -> Result<RecordBatch, ArrowError> {
        let mut builder = ListBuilder::new(BooleanBuilder::new());
        for list in flags {
            if let Some(values) = list {
                for &value in *values {
                    builder.values().append_option(value);
                }
            }
            builder.append(list.is_some());
        }
        RecordBatch::try_from_iter([
            ("index", Arc::new(Int64Array::from(index)) as _),
            ("flags", Arc::new(builder.finish()) as _),
        ])
    }

    #[tokio::test]
    async fn gather_and_merge_preserve_nullable_boolean_lists()
    -> Result<(), Box<dyn std::error::Error>> {
        let left = batch(vec![0, 1, 3], &[None, Some(&[Some(false), None]), None])?.slice(1, 2);
        let right = batch(vec![2, 4], &[Some(&[]), Some(&[Some(true)])])?;
        let expected = batch(
            vec![1, 2, 3, 4],
            &[
                Some(&[Some(false), None]),
                Some(&[]),
                None,
                Some(&[Some(true)]),
            ],
        )?;
        let gathered = gather_rows(&[&left, &right], &[(0, 0), (1, 0), (0, 1), (1, 1)], "test")?;
        assert_eq!(gathered, expected);

        let schema = left.schema();
        let merged: Vec<_> = merge_runs(
            stream::iter([Ok(left)]).boxed(),
            stream::iter([Ok(right)]).boxed(),
            0,
            "test".into(),
        )
        .try_collect()
        .await?;
        assert_eq!(arrow::compute::concat_batches(&schema, &merged)?, expected);
        Ok(())
    }
}
