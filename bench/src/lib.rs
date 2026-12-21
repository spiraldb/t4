pub mod disk_caches;
pub mod host_counters;
#[cfg(feature = "query-bench")]
pub mod io_latency;
// Only Linux builds `ktls_transport`, its user; it is tested everywhere.
#[cfg(feature = "query-bench")]
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
mod http1_connection;
#[cfg(feature = "query-bench")]
pub mod ktls_transport;
#[cfg(feature = "query-bench")]
pub mod replay;
pub mod request_cost;
#[cfg(feature = "query-bench")]
pub mod request_trace;
pub mod simulated_store;
pub mod synthetic_objects;
#[cfg(feature = "query-bench")]
pub mod table_store;

pub type Error = Box<dyn std::error::Error + Send + Sync>;
