use super::*;

// The tracker bounds distinct paths at 32,768. A single bulk request must cross
// that limit before the backend returns its first result.
const OVERFLOW_PATHS: usize = 32_769;

#[derive(Arbitrary, Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum DeleteFault {
    #[default]
    None,
    NotFound,
    Batch,
    PartialBatch,
}

impl DeleteFault {
    fn batch(self) -> bool {
        matches!(self, Self::Batch | Self::PartialBatch)
    }

    fn refuses_alternate_keys(self) -> bool {
        matches!(self, Self::NotFound | Self::PartialBatch)
    }

    fn check_output(
        self,
        chunk: &[Option<Path>],
        started: usize,
        result: object_store::Result<Path>,
    ) {
        if self.batch() {
            assert!(matches!(result, Err(Error::Generic { store: "batch", .. })));
            ephyra::label("batch delete error");
            ephyra::classify(started >= OVERFLOW_PATHS, "delete tracker overflow");
        } else if let Some(path) = &chunk[0] {
            if self == DeleteFault::NotFound && started % 2 == 1 {
                assert!(
                    matches!(result, Err(Error::NotFound { path: key, .. }) if key == path.as_ref())
                );
                ephyra::label("per-key delete error");
            } else {
                assert_eq!(result.unwrap(), *path);
            }
        } else {
            assert!(matches!(result, Err(Error::Generic { store: "input", .. })));
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct Deletes {
    fault: DeleteFault,
    batch_size: usize,
    started: Vec<Path>,
    deleted: Vec<Path>,
}

impl RecordedStore {
    pub(super) fn delete_results(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let (fault, batch_size) = {
            let state = self.deletes.lock().unwrap();
            (state.fault, state.batch_size)
        };
        let started = Arc::clone(&self.deletes);
        let deleted = Arc::clone(&self.deletes);
        let paths = paths.map(move |path| {
            let path = path?;
            let mut state = started.lock().unwrap();
            state.started.push(path.clone());
            // Refuse alternate keys without a mutation. The other keys succeed.
            if fault.refuses_alternate_keys() && state.started.len() % 2 == 1 {
                Err(Error::NotFound {
                    path: path.to_string(),
                    source: "delete refused".into(),
                })
            } else {
                Ok(path)
            }
        });
        let results = self
            .memory
            .delete_stream(paths.boxed())
            .inspect_ok(move |path| deleted.lock().unwrap().deleted.push(path.clone()));
        if fault.batch() {
            // A lost response hides all successful deletes in the chunk.
            return results
                .chunks(batch_size)
                .map(|_| {
                    Err(Error::Generic {
                        store: "batch",
                        source: "lost delete response".into(),
                    })
                })
                .boxed();
        }
        results.boxed()
    }
}

impl CachedStore {
    pub(super) async fn delete_stream(
        &mut self,
        names: &[ObjectName],
        inject_input_error: bool,
        drop_after: Option<usize>,
        fault: DeleteFault,
        overflow: bool,
    ) {
        let mut inputs: Vec<_> = names.iter().map(|name| Some(name.path())).collect();
        if inject_input_error {
            inputs.insert(1, None);
        }
        let (fault, batch_size) = if overflow {
            inputs.extend((0..OVERFLOW_PATHS).map(|i| Some(Path::from(format!("extra/{i}")))));
            (DeleteFault::Batch, inputs.len())
        } else if fault == DeleteFault::PartialBatch {
            (fault, 2)
        } else if fault == DeleteFault::Batch {
            (fault, 3)
        } else {
            (fault, 1)
        };
        *self.store.deletes.lock().unwrap() = Deletes {
            fault,
            batch_size,
            ..Deletes::default()
        };
        let mut expected = self
            .check_delete_outputs(&inputs, fault, batch_size, drop_after)
            .await;
        let deletes = std::mem::take(&mut *self.store.deletes.lock().unwrap());
        assert_eq!(deletes.started, expected);
        if fault != DeleteFault::None && !expected.is_empty() {
            ephyra::classify(
                inject_input_error && expected.len() > 1,
                "input and output delete errors",
            );
            ephyra::classify(
                drop_after.is_some() && expected.len() < names.len(),
                "partial delete after error",
            );
        }
        if fault.refuses_alternate_keys() {
            expected = expected.into_iter().skip(1).step_by(2).collect();
        }
        assert_eq!(deletes.deleted, expected);
        for name in ObjectName::ALL {
            if deletes.started.len() >= OVERFLOW_PATHS || deletes.started.contains(&name.path()) {
                self.check_invalidated(name).await;
            }
        }
        for path in deletes.deleted {
            if ObjectName::from_path(&path).is_some() {
                self.reference.delete(&path).await.unwrap();
            }
        }
    }

    async fn check_delete_outputs(
        &mut self,
        inputs: &[Option<Path>],
        fault: DeleteFault,
        batch_size: usize,
        drop_after: Option<usize>,
    ) -> Vec<Path> {
        let paths = stream::iter(inputs.to_vec()).map(|path| {
            path.ok_or_else(|| Error::Generic {
                store: "input",
                source: "delete input".into(),
            })
        });
        let cache = self.cache().clone();
        let mut results = cache.delete_stream(paths.boxed());
        let mut expected = Vec::new();
        let mut refilled = false;
        let mut chunks = inputs
            .chunks(batch_size)
            .take(drop_after.unwrap_or(usize::MAX));
        while let Some(chunk) = chunks.next() {
            let result = results.next().await.expect("one result per chunk");
            expected.extend(chunk.iter().flatten().cloned());
            fault.check_output(chunk, expected.len(), result);
            // Check before EOF or Drop can hide a missed invalidation.
            if refilled {
                let path = &expected[0];
                assert_eq!(cache.known_size(path).await, None);
                // The next chunk can delete the same path. Even a miss must reach the store.
                let stored = self.store.memory.head(path).await;
                let cached = cache.head(path).await;
                assert!(matches!(
                    self.store.gets.lock().unwrap().as_slice(),
                    [head] if head.options.head && head.path == *path
                ));
                if let Some((stored, cached)) = Self::both_succeed(stored, cached) {
                    assert_eq!(stored, cached);
                }
                self.apply_recorded_gets().await;
            }
            // A bulk error hides the refused keys. Refill one before the next error.
            refilled = fault == DeleteFault::PartialBatch
                && chunks.len() > 0
                && self.refill_after_delete_error(&expected[0]).await;
        }
        if drop_after.is_none() {
            assert!(results.next().await.is_none());
        }
        expected
    }

    async fn refill_after_delete_error(&mut self, path: &Path) -> bool {
        let stored = self.store.memory.get(path).await;
        let cached = self.cache().get(path).await;
        let Some((stored, cached)) = Self::both_succeed(stored, cached) else {
            self.apply_recorded_gets().await;
            return false;
        };
        assert_eq!(stored.meta, cached.meta);
        assert_same_bytes(&Self::body(cached).await, &Self::body(stored).await);
        self.apply_recorded_gets().await;
        // A warm HEAD proves that the cache holds metadata even for an empty object.
        self.cache().head(path).await.unwrap();
        assert!(self.store.gets.lock().unwrap().is_empty());
        ephyra::label("refill between bulk delete errors");
        true
    }
}

#[test]
fn next_bulk_error_forgets_refilled_metadata_for_an_empty_object() {
    let mut cached = CachedStore::new(CacheShape {
        bypass_below: 0,
        merged_up_to: 0,
        footer_racing: false,
        intent: None,
        zero_copy_min_bytes: 0,
        memory_blocks: 1,
        disk_blocks: None,
        disk_write_through: false,
        write_through_limit: None,
        max_tracked_paths: Some(1),
    });
    block_on(async {
        cached
            .write(&Write::Put {
                name: ObjectName::First,
                size: ByteCount {
                    blocks: 0,
                    extra: 0,
                },
                mode: WriteMode::Overwrite,
            })
            .await;
        cached
            .delete_stream(
                &ObjectName::ALL,
                false,
                None,
                DeleteFault::PartialBatch,
                false,
            )
            .await;
    });
    cached.assert_at_rest();
}
