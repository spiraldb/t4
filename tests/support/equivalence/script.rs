//! Cache operations extend store scenarios without a change to the fuzz corpus format.

use super::CacheInspector;
use super::EquivalenceHarness;
use super::FileName;
use super::StoreAdapter;
use super::T4Caching;

#[derive(Debug)]
pub(in super::super) enum Op {
    Store(t4_models::Op),
    Invalidate { file: FileName },
    InvalidateAll,
}

impl Op {
    /// Derive occasional invalidations from the external write size. Both
    /// property and fuzz runs retain the original byte layout for each operation.
    pub(in super::super) fn expand(op: t4_models::Op) -> impl Iterator<Item = Self> {
        let invalidation = match op {
            t4_models::Op::PutBehind { file, size } => match size.bytes() % 8 {
                6 => Some(Self::Invalidate { file }),
                7 => Some(Self::InvalidateAll),
                _ => None,
            },
            _ => None,
        };
        std::iter::once(Self::Store(op)).chain(invalidation)
    }
}

impl<I: CacheInspector> EquivalenceHarness<I> {
    pub(in super::super) async fn run_script(&mut self, operations: impl IntoIterator<Item = Op>) {
        for (step, op) in operations.into_iter().enumerate() {
            if let Op::Store(op) = &op {
                self.run_step(step, op).await;
            } else {
                self.invalidate(&op, &[self.cache().clone()]).await;
            }
        }
    }

    pub(super) async fn invalidate(&mut self, op: &Op, roles: &[T4Caching]) {
        match *op {
            Op::Invalidate { file } => {
                self.cache().invalidate(&StoreAdapter::path(file)).await;
                self.model.invalidate(file);
            }
            Op::InvalidateAll => {
                self.cache().invalidate_all().await;
                self.model.invalidate_all();
            }
            Op::Store(_) => unreachable!(),
        }
        for (file, _) in self.model.files() {
            if matches!(op, Op::Invalidate { file: target } if *target != file) {
                continue;
            }
            for role in roles {
                assert_eq!(
                    role.known_size(&StoreAdapter::path(file)).await,
                    None,
                    "{op:?}"
                );
            }
            for pin in self.pinned.iter().filter(|pin| pin.file == file) {
                assert!(pin.handle.try_read_memory(0..1).is_none());
            }
        }
        self.check_model().await;
    }
}
