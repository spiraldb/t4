pub mod block_store;
pub mod disk_caches;
pub mod fixture_pool;
pub mod host_counters;
#[cfg(feature = "query-bench")]
pub mod io_latency;
#[cfg(feature = "query-bench")]
pub mod replay;
pub mod request_cost;
#[cfg(feature = "query-bench")]
pub mod request_trace;
pub mod simulated_store;
pub mod sparse_ranges;
pub mod synthetic_objects;
#[cfg(feature = "query-bench")]
pub mod table_store;

pub type Error = Box<dyn std::error::Error + Send + Sync>;
