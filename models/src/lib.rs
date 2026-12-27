//! Shared operation generators and reference models for `t4` testing harnesses.
//!
//! This crate is intentionally independent of `t4` and depends only on `arbitrary`, so both
//! fuzz targets (`fuzz/`) and property tests (`tests/properties.rs`) share one oracle and one
//! set of scenario generators.

mod content;
mod oracle;
mod read_plan;
mod reference_store;
mod scenarios;

pub use content::{
    BLOCK_SIZE, ByteRange, FileName, FileSize, ObjectContent, Offset, PAGE_SIZE, PageAlignment,
    ReadOutcome, ReadRequest,
};
pub use oracle::{StoreErrorKind, TestGate, assert_same_bytes};
pub use read_plan::{ModelBlockSource, ModelPlannedGet, ReadPlanOracle};
pub use reference_store::{FileState, ReferenceStore, StaleVersion};
pub use scenarios::{
    ByteScript, CacheFileNames, Op, PolicyChoice, ReadsChoice, Scenario, TierConfig,
};

#[cfg(test)]
mod tests;
