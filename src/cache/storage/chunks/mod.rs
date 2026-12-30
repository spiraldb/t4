mod chunk_table;
mod free_chunks;

#[cfg(any(
    all(test, feature = "shuttle"),
    feature = "__fuzz",
    feature = "simulation"
))]
pub(super) use chunk_table::ChunkAtRestError;
pub(super) use chunk_table::ChunkLease;
pub(super) use chunk_table::ChunkPin;
pub(super) use chunk_table::ChunkTable;
pub(super) use chunk_table::ChunkTier;
pub(super) use chunk_table::OwnedChunkHold;
