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
}

impl DeleteFault {
    fn check_output(
        self,
        chunk: &[Option<Path>],
        started: usize,
        result: object_store::Result<Path>,
    ) {
        if self == DeleteFault::Batch {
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
            if fault == DeleteFault::NotFound && state.started.len() % 2 == 1 {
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
        if fault == DeleteFault::Batch {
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
        let paths = stream::iter(inputs.clone()).map(|path| {
            path.ok_or_else(|| Error::Generic {
                store: "input",
                source: "delete input".into(),
            })
        });
        let mut results = self.cache().delete_stream(paths.boxed());
        let mut expected = Vec::new();
        for chunk in inputs
            .chunks(batch_size)
            .take(drop_after.unwrap_or(usize::MAX))
        {
            let result = results.next().await.expect("one result per chunk");
            expected.extend(chunk.iter().flatten().cloned());
            fault.check_output(chunk, expected.len(), result);
        }
        if drop_after.is_none() {
            assert!(results.next().await.is_none());
        }
        drop(results);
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
        if fault == DeleteFault::NotFound {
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
}
