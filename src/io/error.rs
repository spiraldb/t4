use std::fmt;

/// Represents the result of a cache operation that can return an [`Error`].
pub type Result<T> = std::result::Result<T, Error>;

/// Describes an error from a cache operation.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// An I/O operation failed. [`std::error::Error::source`] returns the original error.
    Io(std::io::Error),
    /// The requested byte range falls outside the file.
    RangeOutOfBounds,
    /// An argument is invalid. The message explains why.
    InvalidArgument(&'static str),
    /// Another cache owns a cache file, or a shared-mode connection timed out after
    /// [`crate::CacheBuilder::OWNER_WAIT`]. Shared mode also returns this error when another OS
    /// user owns the socket or the owner uses an incompatible protocol version.
    Busy,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "io error: {err}"),
            Self::RangeOutOfBounds => write!(f, "requested range is out of bounds"),
            Self::InvalidArgument(msg) => write!(f, "invalid argument: {msg}"),
            Self::Busy => write!(f, "a cache file is owned by another cache"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            Self::RangeOutOfBounds | Self::InvalidArgument(_) | Self::Busy => None,
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

#[cfg(any(
    feature = "simulation",
    all(feature = "shuttle", any(test, t4_simulated))
))]
impl Error {
    /// Maps an `io::ErrorKind` to a platform raw OS error code suitable for CQE encoding.
    pub(crate) fn raw_os_error(kind: std::io::ErrorKind) -> i32 {
        #[cfg(unix)]
        {
            match kind {
                std::io::ErrorKind::NotFound => libc::ENOENT,
                std::io::ErrorKind::PermissionDenied => libc::EACCES,
                std::io::ErrorKind::AlreadyExists => libc::EEXIST,
                std::io::ErrorKind::WouldBlock => libc::EAGAIN,
                std::io::ErrorKind::InvalidInput => libc::EINVAL,
                std::io::ErrorKind::TimedOut => libc::ETIMEDOUT,
                std::io::ErrorKind::Interrupted => libc::EINTR,
                std::io::ErrorKind::BrokenPipe => libc::EPIPE,
                std::io::ErrorKind::StorageFull => libc::ENOSPC,
                std::io::ErrorKind::Unsupported => libc::EOPNOTSUPP,
                _ => libc::EIO,
            }
        }
        #[cfg(windows)]
        {
            match kind {
                std::io::ErrorKind::NotFound => 2,         // ERROR_FILE_NOT_FOUND
                std::io::ErrorKind::PermissionDenied => 5, // ERROR_ACCESS_DENIED
                std::io::ErrorKind::AlreadyExists => 183,  // ERROR_ALREADY_EXISTS
                std::io::ErrorKind::WouldBlock => 10035,   // WSAEWOULDBLOCK
                std::io::ErrorKind::InvalidInput => 87,    // ERROR_INVALID_PARAMETER
                std::io::ErrorKind::TimedOut => 10060,     // WSAETIMEDOUT
                std::io::ErrorKind::Interrupted => 10004,  // WSAEINTR
                std::io::ErrorKind::BrokenPipe => 109,     // ERROR_BROKEN_PIPE
                std::io::ErrorKind::StorageFull => 112,    // ERROR_DISK_FULL
                std::io::ErrorKind::Unsupported => 120,    // ERROR_CALL_NOT_IMPLEMENTED
                _ => 1117,                                 // ERROR_IO_DEVICE
            }
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = kind;
            5
        }
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use super::Error;

    #[test]
    fn io_error_exposes_its_source_and_message() {
        let error = Error::Io(std::io::Error::other("read failed"));
        let source = error
            .source()
            .unwrap()
            .downcast_ref::<std::io::Error>()
            .unwrap();
        assert_eq!(source.to_string(), "read failed");
        assert_eq!(error.to_string(), "io error: read failed");
    }

    #[test]
    fn cache_errors_have_messages_without_sources() {
        for (error, message) in [
            (Error::RangeOutOfBounds, "requested range is out of bounds"),
            (
                Error::InvalidArgument("zero size"),
                "invalid argument: zero size",
            ),
            (Error::Busy, "a cache file is owned by another cache"),
        ] {
            assert!(error.source().is_none());
            assert_eq!(error.to_string(), message);
        }
    }

    #[cfg(any(feature = "simulation", feature = "shuttle"))]
    #[test]
    fn raw_os_error_preserves_distinct_error_kinds_across_round_trip() {
        use std::io::ErrorKind;

        for kind in [
            ErrorKind::NotFound,
            ErrorKind::PermissionDenied,
            ErrorKind::AlreadyExists,
            ErrorKind::WouldBlock,
            ErrorKind::InvalidInput,
            ErrorKind::TimedOut,
            #[cfg(unix)]
            ErrorKind::Interrupted,
            ErrorKind::BrokenPipe,
            ErrorKind::StorageFull,
            ErrorKind::Unsupported,
        ] {
            let err = std::io::Error::from_raw_os_error(Error::raw_os_error(kind));
            assert_eq!(err.kind(), kind);
        }
        // Rust does not decode WSAEINTR as Interrupted on Windows.
        #[cfg(windows)]
        assert_eq!(Error::raw_os_error(ErrorKind::Interrupted), 10004);
    }
}
