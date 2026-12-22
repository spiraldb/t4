//! Shared `T4_REQUIRE_IO_URING` policy for integration tests and fuzz equivalence harnesses.

/// Decides whether an `io_uring` build failure may fall back or skip in restricted environments.
pub struct IoUringPolicy;

impl IoUringPolicy {
    fn required() -> bool {
        matches!(std::env::var("T4_REQUIRE_IO_URING").as_deref(), Ok("1"))
    }

    fn is_disallowed(error: &t4::Error) -> bool {
        matches!(
            error,
            t4::Error::Io(io_err)
                if matches!(io_err.raw_os_error(), Some(libc::EPERM | libc::ENOSYS))
        )
    }

    /// Returns `true` when `error` indicates `io_uring` is disallowed by the host environment and
    /// fallback is permitted. Panics when `T4_REQUIRE_IO_URING=1` refuses fallback.
    pub fn allow_fallback(error: &t4::Error) -> bool {
        if !Self::is_disallowed(error) {
            return false;
        }
        if Self::required() {
            panic!("T4_REQUIRE_IO_URING=1 is set, refusing fallback after io_uring error: {error}");
        }
        true
    }
}
