use std::{
    collections::{HashMap, HashSet},
    hash::{BuildHasher, BuildHasherDefault, DefaultHasher},
    io,
    ops::Range,
    path::Path,
};

use arrow::{
    compute::concat_batches,
    ipc::{reader::StreamReader, writer::StreamWriter},
};
use parquet::arrow::ArrowWriter;

use super::{
    AppendWriterOptions, ArrowError, Backtrace, BufferedMixedRows, ENTITY_REWRITE_DATA_DIR,
    EntityCoverage, EntityIdentity, EntityRewriteError, IndexSpec, OutputSink, RecordBatch,
    RewriteBatches, RewriteFileGuards, RewriteParquetFile, SchemaRef, StreamExt, TableLocation,
    Uuid, buffer_rewrite_batches, entity_arrays, entity_identity_at, invalid_input,
    open_new_rewrite_output, sort, stream, take_rewrite_rows, write_rewrite_batches,
};
use crate::storage::{layout::SORTED_ENTITY_REWRITE_DATA_DIR, open_regular_file};

const MAX_PARTITION_WRITERS: usize = 8;

pub(super) struct EntityOutputs<'a> {
    pub(super) location: &'a TableLocation,
    pub(super) source_path: &'a str,
    pub(super) index: &'a IndexSpec,
    pub(super) schema: &'a SchemaRef,
    pub(super) attempt_id: Uuid,
    pub(super) created_paths: &'a mut RewriteFileGuards,
    pub(super) identities: usize,
    pub(super) target_bytes: usize,
    pub(super) pack_entities: bool,
    pub(super) dedicated_entities: HashSet<&'a EntityIdentity>,
    pub(super) open_pack: Option<(Range<usize>, RewriteParquetFile)>,
}

pub(super) struct WrittenEntityFile {
    pub(super) entities: Range<usize>,
    pub(super) path: String,
    pub(super) rows: u64,
}

struct Bucket {
    ranks: Range<usize>,
    guard: usize,
}

impl EntityOutputs<'_> {
    fn can_pack(&self, identity: &EntityIdentity) -> bool {
        self.pack_entities && !self.dedicated_entities.contains(identity)
    }

    fn attempt_file_path(&self, ordinal: usize, extension: &str) -> String {
        let directory = if self.pack_entities {
            SORTED_ENTITY_REWRITE_DATA_DIR
        } else {
            ENTITY_REWRITE_DATA_DIR
        };
        format!("{directory}/{}/{ordinal:010}.{extension}", self.attempt_id)
    }

    pub(super) async fn stage(
        mut self,
        prefix: Vec<RecordBatch>,
        input: RewriteBatches<'_>,
        coverage: &EntityCoverage,
        cache_bytes: usize,
    ) -> Result<Vec<WrittenEntityFile>, EntityRewriteError> {
        let hasher = BuildHasherDefault::<DefaultHasher>::default();
        let mut identities: Vec<_> = coverage
            .iter()
            .map(|(identity, _)| identity)
            .enumerate()
            .collect();
        // Split hash-ordered identities by rank. Even equal hashes cannot prevent progress.
        if !self.pack_entities {
            identities
                .sort_by_cached_key(|&(ordinal, identity)| (hasher.hash_one(identity), ordinal));
        }
        let ranks = identities
            .iter()
            .enumerate()
            .map(|(rank, &(_, key))| (key, rank))
            .collect();
        let mut written = Vec::new();
        let mut pending = Vec::new();
        self.partition(
            with_prefix(prefix, input),
            &ranks,
            0..identities.len(),
            &mut pending,
        )
        .await?;

        while let Some(Bucket {
            ranks: range,
            guard,
        }) = pending.pop()
        {
            let mut input = self.open_bucket(guard).await?;
            let (prefix, fits) = buffer_rewrite_batches(&mut input, cache_bytes).await?;
            if fits {
                let keys = &identities[range];
                let buffered = BufferedMixedRows::new(
                    prefix,
                    keys.iter().map(|&(_, key)| key),
                    self.source_path,
                    self.index,
                )?;
                for &(ordinal, key) in keys {
                    self.write_buffered(ordinal, key, &buffered, &mut written)
                        .await?;
                }
                drop(input);
            } else if range.len() == 1 {
                let (ordinal, identity) = identities[range.start];
                self.sort_entity(
                    ordinal,
                    guard,
                    with_prefix(prefix, input),
                    cache_bytes,
                    self.can_pack(identity),
                    &mut written,
                )
                .await?;
                continue;
            } else {
                self.partition(with_prefix(prefix, input), &ranks, range, &mut pending)
                    .await?;
            }
            self.remove_ipc(guard)?;
        }

        self.finish_pack(&mut written).await?;
        self.created_paths
            .retain(|(path, _)| !path.ends_with(".ipc"));
        Ok(written)
    }

    async fn sort_entity(
        &mut self,
        ordinal: usize,
        bucket_guard: usize,
        mut input: RewriteBatches<'_>,
        cache_bytes: usize,
        can_pack: bool,
        written: &mut Vec<WrittenEntityFile>,
    ) -> Result<(), EntityRewriteError> {
        let mut runs = Vec::new();
        loop {
            // Leave room for coalescing the buffered batches and taking the sorted rows.
            let (buffered, fits) = buffer_rewrite_batches(&mut input, cache_bytes / 4).await?;
            if buffered.is_empty() {
                break;
            }
            let batch = concat_batches(self.schema, &buffered)
                .map_err(|source| ipc_error(self.source_path, source))?;
            drop(buffered);
            if batch.num_rows() != 0 {
                let sorted = sort::sort_batch(&batch, &self.index.column, self.source_path)?;
                drop(batch);
                runs.push(self.write_run(sort::sliced_batches(sorted)).await?);
            }
            if fits {
                break;
            }
        }
        drop(input);
        self.remove_ipc(bucket_guard)?;

        // Merge two runs at a time; the last merge writes Parquet directly.
        while runs.len() > 2 {
            let mut next = Vec::with_capacity(runs.len().div_ceil(2));
            for pair in runs.chunks(2) {
                let merged = if let [left, right] = *pair {
                    let input = self.merge_ipc(left, right).await?;
                    let output = self.write_run(input).await?;
                    self.remove_ipc(left)?;
                    self.remove_ipc(right)?;
                    output
                } else {
                    pair[0]
                };
                next.push(merged);
            }
            runs = next;
        }

        let encoded_size = if can_pack {
            let output = self.open_sorted_runs(&runs).await?;
            Some(self.standalone_size(output).await?)
        } else {
            None
        };
        let output = self.open_sorted_runs(&runs).await?;
        self.write_sorted_entity(ordinal, output, encoded_size, written)
            .await?;
        for run in runs {
            self.remove_ipc(run)?;
        }
        Ok(())
    }

    async fn open_sorted_runs(
        &mut self,
        runs: &[usize],
    ) -> Result<RewriteBatches<'static>, EntityRewriteError> {
        match runs {
            [left, right] => self.merge_ipc(*left, *right).await,
            [only] => self.open_bucket(*only).await,
            _ => Err(invalid_input("oversized entity has no rows to sort")),
        }
    }

    async fn merge_ipc(
        &mut self,
        left: usize,
        right: usize,
    ) -> Result<RewriteBatches<'static>, EntityRewriteError> {
        let index_column = self
            .schema
            .index_of(&self.index.column)
            .map_err(|source| ipc_error(self.source_path, source))?;
        Ok(sort::merge_runs(
            self.open_bucket(left).await?,
            self.open_bucket(right).await?,
            index_column,
            self.source_path.to_owned(),
        ))
    }

    async fn write_run(
        &mut self,
        mut input: RewriteBatches<'_>,
    ) -> Result<usize, EntityRewriteError> {
        let first = input
            .next()
            .await
            .transpose()?
            .ok_or_else(|| invalid_input("sorted run has no rows"))?;
        let (guard, mut writer) = self.open_writer(&first).await?;
        let mut input = stream::iter([Ok(first)]).chain(input);
        while let Some(batch) = input.next().await {
            writer
                .write(&batch?)
                .map_err(|source| ipc_error(&self.created_paths[guard].0, source))?;
        }
        self.finish_ipc(guard, writer).await?;
        Ok(guard)
    }

    fn remove_ipc(&mut self, guard: usize) -> Result<(), EntityRewriteError> {
        self.created_paths[guard]
            .1
            .remove_staged_file()
            .map_err(|source| EntityRewriteError::Storage { source })
    }

    async fn partition(
        &mut self,
        mut input: RewriteBatches<'_>,
        ranks: &HashMap<&EntityIdentity, usize>,
        range: Range<usize>,
        pending: &mut Vec<Bucket>,
    ) -> Result<(), EntityRewriteError> {
        let bucket_width = range.len().div_ceil(MAX_PARTITION_WRITERS);
        let bucket_count = range.len().div_ceil(bucket_width);
        let mut writers: Vec<_> = (0..bucket_count).map(|_| None).collect();
        while let Some(batch) = input.next().await {
            let batch = batch?;
            let entities = entity_arrays(&batch, self.source_path, &self.index.entity_columns)
                .map_err(|source| EntityRewriteError::CoverageInspection { source })?;
            let mut selected = vec![Vec::new(); bucket_count];
            for row in 0..batch.num_rows() {
                let key = entity_identity_at(&entities, row, self.source_path)
                    .map_err(|source| EntityRewriteError::CoverageInspection { source })?;
                let rank = ranks
                    .get(&key)
                    .filter(|rank| range.contains(rank))
                    .ok_or_else(|| {
                        invalid_input("source row has no committed entity in this partition")
                    })?;
                selected[(*rank - range.start) / bucket_width].push(row as u32);
            }
            for (slot, rows) in writers.iter_mut().zip(selected) {
                if rows.is_empty() {
                    continue;
                }
                let batch = take_rewrite_rows(&batch, rows.into_iter(), self.source_path)?;
                let (guard, writer) = match slot {
                    Some(writer) => writer,
                    None => slot.insert(self.open_writer(&batch).await?),
                };
                writer
                    .write(&batch)
                    .map_err(|source| ipc_error(&self.created_paths[*guard].0, source))?;
            }
        }

        let pending_start = pending.len();
        for (bucket, writer) in writers.into_iter().enumerate() {
            let start = range.start + bucket * bucket_width;
            let end = start + bucket_width.min(range.end - start);
            let (guard, writer) = writer
                .ok_or_else(|| invalid_input("partition is missing committed entity rows"))?;
            self.finish_ipc(guard, writer).await?;
            pending.push(Bucket {
                ranks: start..end,
                guard,
            });
        }
        if self.pack_entities {
            pending[pending_start..].reverse();
        }
        Ok(())
    }

    async fn finish_ipc(
        &mut self,
        guard: usize,
        writer: StreamWriter<OutputSink>,
    ) -> Result<(), EntityRewriteError> {
        writer
            .into_inner()
            .map_err(|source| ipc_error(&self.created_paths[guard].0, source))?
            .finish()
            .await
            .map_err(|source| EntityRewriteError::Storage { source })
    }

    async fn open_writer(
        &mut self,
        batch: &RecordBatch,
    ) -> Result<(usize, StreamWriter<OutputSink>), EntityRewriteError> {
        let guard = self.created_paths.len();
        let path = self.attempt_file_path(guard, "ipc");
        let (sink, file_guard) =
            open_new_rewrite_output(self.location.as_ref(), Path::new(&path), guard == 0)
                .await
                .map_err(|source| EntityRewriteError::Storage { source })?;
        self.created_paths.push((path, file_guard));
        let writer = StreamWriter::try_new(sink, &batch.schema())
            .map_err(|source| ipc_error(&self.created_paths[guard].0, source))?;
        Ok((guard, writer))
    }

    async fn open_bucket(
        &mut self,
        guard: usize,
    ) -> Result<RewriteBatches<'static>, EntityRewriteError> {
        let path = self.created_paths[guard].0.clone();
        let file = open_regular_file(self.location.as_ref(), Path::new(&path))
            .await
            .map_err(|source| EntityRewriteError::Storage { source })?;
        let reader = StreamReader::try_new_buffered(file, None)
            .map_err(|source| ipc_error(&path, source))?;
        Ok(stream::iter(reader)
            .then(move |batch| {
                let batch = batch.map_err(|source| ipc_error(&path, source));
                async {
                    tokio::task::yield_now().await;
                    batch
                }
            })
            .boxed())
    }

    pub(super) async fn write_buffered(
        &mut self,
        ordinal: usize,
        identity: &EntityIdentity,
        buffered: &BufferedMixedRows<'_>,
        written: &mut Vec<WrittenEntityFile>,
    ) -> Result<(), EntityRewriteError> {
        let batch = buffered.sorted_entity_batch(identity, &self.index.column, self.source_path)?;
        let encoded_size = if self.can_pack(identity) {
            Some(
                self.standalone_size(sort::sliced_batches(batch.clone()))
                    .await?,
            )
        } else {
            None
        };
        self.write_sorted_entity(ordinal, sort::sliced_batches(batch), encoded_size, written)
            .await
    }

    async fn standalone_size(
        &mut self,
        mut input: RewriteBatches<'_>,
    ) -> Result<usize, EntityRewriteError> {
        // Measure the entity with the final writer settings without creating a temporary Parquet file.
        let properties = AppendWriterOptions::default().writer_properties();
        let error = |source| RewriteParquetFile::parquet_error(self.source_path, source);
        let mut writer = ArrowWriter::try_new(io::sink(), self.schema.clone(), Some(properties))
            .map_err(error)?;
        while let Some(batch) = input.next().await {
            writer.write(&batch?).map_err(error)?;
            if writer.bytes_written() > self.target_bytes {
                return Ok(writer.bytes_written());
            }
        }
        writer.finish().map_err(error)?;
        Ok(writer.bytes_written())
    }

    async fn write_sorted_entity(
        &mut self,
        ordinal: usize,
        input: RewriteBatches<'_>,
        encoded_size: Option<usize>,
        written: &mut Vec<WrittenEntityFile>,
    ) -> Result<(), EntityRewriteError> {
        if let Some(size) = encoded_size.filter(|&size| size <= self.target_bytes) {
            self.write_pack(ordinal, input, size, written).await?;
        } else {
            self.finish_pack(written).await?;
            written.extend(self.write_entity(ordinal, input).await?);
        }
        Ok(())
    }

    async fn write_pack(
        &mut self,
        ordinal: usize,
        mut input: RewriteBatches<'_>,
        encoded_size: usize,
        written: &mut Vec<WrittenEntityFile>,
    ) -> Result<(), EntityRewriteError> {
        if let Some((_, file)) = &mut self.open_pack
            && file.reached_target(self.target_bytes - encoded_size)?
        {
            self.finish_pack(written).await?;
        }
        while let Some(batch) = input.next().await {
            let (entities, file) = match &mut self.open_pack {
                Some(pack) => pack,
                None => {
                    let path = self.attempt_file_path(self.created_paths.len(), "parquet");
                    let file = RewriteParquetFile::open(
                        self.location,
                        &path,
                        self.created_paths,
                        self.schema.clone(),
                        AppendWriterOptions::default().writer_properties(),
                    )
                    .await?;
                    self.open_pack.insert((ordinal..ordinal, file))
                }
            };
            entities.end = ordinal + 1;
            file.write(&batch?)?;
        }
        if let Some((_, file)) = &mut self.open_pack
            && file.reached_target(self.target_bytes)?
        {
            self.finish_pack(written).await?;
        }
        Ok(())
    }

    pub(super) async fn finish_pack(
        &mut self,
        written: &mut Vec<WrittenEntityFile>,
    ) -> Result<(), EntityRewriteError> {
        if let Some((entities, file)) = self.open_pack.take() {
            let (path, rows) = file.finish().await?;
            written.push(WrittenEntityFile {
                entities,
                path,
                rows,
            });
        }
        Ok(())
    }

    pub(super) async fn write_entity(
        &mut self,
        ordinal: usize,
        mut input: RewriteBatches<'_>,
    ) -> Result<Vec<WrittenEntityFile>, EntityRewriteError> {
        let mut files = Vec::new();
        let mut file_ordinal = ordinal;
        while let Some(batch) = input.next().await {
            let output_ordinal = if self.pack_entities {
                self.created_paths.len()
            } else {
                file_ordinal
            };
            let path = self.attempt_file_path(output_ordinal, "parquet");
            let mut batches = stream::iter([batch]).chain(&mut input).boxed();
            let rows = write_rewrite_batches(
                self.location,
                &path,
                self.created_paths,
                self.schema.clone(),
                &mut batches,
                Some(self.target_bytes),
            )
            .await?;
            files.push(WrittenEntityFile {
                entities: ordinal..ordinal + 1,
                path,
                rows,
            });
            file_ordinal = file_ordinal
                .checked_add(self.identities)
                .ok_or_else(|| super::invalid_output("output file ordinal overflow"))?;
        }
        Ok(files)
    }
}

fn with_prefix(prefix: Vec<RecordBatch>, input: RewriteBatches<'_>) -> RewriteBatches<'_> {
    stream::iter(prefix.into_iter().map(Ok))
        .chain(input)
        .boxed()
}

fn ipc_error(path: &str, source: ArrowError) -> EntityRewriteError {
    EntityRewriteError::Arrow {
        path: path.to_owned(),
        source,
        backtrace: Backtrace::capture(),
    }
}
