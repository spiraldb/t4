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

pub use content::BLOCK_SIZE;
pub use content::ByteRange;
pub use content::FileName;
pub use content::FileSize;
pub use content::ObjectContent;
pub use content::Offset;
pub use content::PAGE_SIZE;
pub use content::PageAlignment;
pub use content::ReadOutcome;
pub use content::ReadRequest;
pub use oracle::StoreErrorKind;
pub use oracle::TestGate;
pub use oracle::assert_same_bytes;
pub use read_plan::ModelBlockSource;
pub use read_plan::ModelPlannedGet;
pub use read_plan::ReadPlanOracle;
pub use reference_store::FileState;
pub use reference_store::ReferenceStore;
pub use reference_store::StaleVersion;
pub use scenarios::ByteScript;
pub use scenarios::CacheFileNames;
pub use scenarios::Op;
pub use scenarios::PolicyChoice;
pub use scenarios::ReadSurface;
pub use scenarios::ReadsChoice;
pub use scenarios::Scenario;
pub use scenarios::TierConfig;

#[cfg(test)]
mod tests;
