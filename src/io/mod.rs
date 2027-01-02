// The disk types also describe reads in the common cache. Only the Unix or simulated
// worker consumes their requests and uses the buffer helpers for disk tests.
#[cfg_attr(
    not(any(
        unix,
        feature = "simulation",
        all(feature = "shuttle", any(test, t4_simulated))
    )),
    expect(dead_code)
)]
pub(crate) mod aligned_buf;
#[cfg(any(
    unix,
    feature = "simulation",
    all(feature = "shuttle", any(test, t4_simulated))
))]
pub(crate) mod backend_loop;
pub(crate) mod error;
pub(crate) mod file_system;
#[cfg_attr(
    not(any(
        unix,
        feature = "simulation",
        all(feature = "shuttle", any(test, t4_simulated))
    )),
    expect(dead_code)
)]
pub(crate) mod io_task;
pub(crate) mod io_worker;
#[cfg(any(all(feature = "io-uring", target_os = "linux"), test))]
#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
mod submission_bell;
pub(crate) mod sync;
#[cfg_attr(
    not(any(
        unix,
        feature = "simulation",
        all(feature = "shuttle", any(test, t4_simulated))
    )),
    allow(dead_code)
)]
pub(crate) mod waker_relay;
mod waker_slots;

pub(crate) use waker_slots::WakerSlots;

#[cfg(all(unix, not(all(feature = "shuttle", any(test, t4_simulated)))))]
mod blocking;
#[cfg(all(unix, not(all(feature = "shuttle", any(test, t4_simulated)))))]
mod generic;

cfg_if::cfg_if! {
    if #[cfg(all(feature = "shuttle", any(test, t4_simulated)))] {
        pub(crate) mod simulated;
        use simulated::new_backend;
    } else if #[cfg(all(feature = "io-uring", target_os = "linux"))] {
        mod io_uring;
        mod linux_driver;
        use linux_driver::new_backend;
    } else if #[cfg(unix)] {
        use generic::new_backend;
    }
}

#[cfg(any(test, all(unix, feature = "shuttle", feature = "__fuzz", t4_simulated)))]
pub(crate) mod test_schedule;

pub(crate) mod time;
