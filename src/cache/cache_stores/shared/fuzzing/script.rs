//! The session generator and the simulated client share these frame inputs.
use std::ops::Range;

use crate::cache::policy::ReadIntent;
use crate::cache::policy::ReadPlan;

#[derive(Clone, Debug)]
pub(in crate::cache) enum FuzzedHello {
    DescriptorMismatch {
        region: bool,
    },
    WrongFile {
        region: bool,
    },
    Admitted {
        region: bool,
    },
    Versioned {
        version: u32,
        region: bool,
    },
    /// Its descriptor of the cache file can't write it.
    ReadOnly {
        region: bool,
    },
    /// A hello's bytes, as many as there are, with its descriptors.
    Raw {
        bytes: Vec<u8>,
        region: bool,
    },
}

/// Each frame is well formed; most aren't where the protocol allows them. A fetch's bytes are its
/// true bytes where the client knows the fetch, as a shared file's must be.
///
/// A read's number is wider than a byte, so that a script can open one read more than the 256
/// a session may have open.
#[derive(Clone, Debug)]
pub(in crate::cache) enum FuzzedStep {
    Batch(Vec<FuzzedStep>),
    /// `count` `Abandon` frames in one write: 2,048 queued frames stall a session's inbox.
    Burst {
        read: u16,
        fetch: u8,
        count: u16,
    },
    ForgetPath {
        path: FuzzedPath,
        scope: u8,
        e_tag: Option<String>,
        size: Option<u64>,
    },
    ForgetAllPaths,
    StartRead {
        call: u8,
        read: u16,
        path: FuzzedPath,
        /// The file's own unless set.
        e_tag: Option<String>,
        size: Option<u64>,
        spans: Vec<Range<u64>>,
        intent: Option<ReadIntent>,
        output: Option<FuzzedSpan>,
    },
    TakeGets {
        call: u8,
        read: u16,
        plan: ReadPlan,
    },
    /// `len` bytes, or the rest of the fetch.
    Land {
        read: u16,
        fetch: u8,
        len: Option<u32>,
    },
    LandStaged {
        read: u16,
        fetch: u8,
        len: Option<u32>,
        staged: FuzzedSpan,
    },
    Commit {
        call: u8,
        read: u16,
        fetch: u8,
    },
    Abandon {
        read: u16,
        fetch: u8,
    },
    Oversized {
        call: u8,
        read: u16,
    },
    Finish {
        call: u8,
        read: u16,
    },
    EndRead {
        read: u16,
    },
    KnownSize {
        call: u8,
        path: FuzzedPath,
        e_tag: Option<String>,
    },
    Hello {
        version: u32,
        region: bool,
    },
    /// Any body, after its length.
    Frame {
        body: Vec<u8>,
    },
    /// A length, and fewer bytes than it says, maybe: the client killed mid-frame.
    CutOff {
        length: u64,
        body: Vec<u8>,
    },
    /// The client writes its own region, lent or not.
    Scribble {
        offset: u64,
        len: u32,
        byte: u8,
    },
    /// Waits for the owner to answer what came before, or close.
    Fence,
    /// Fences, then panics unless the owner kept the connection (`true`) or closed it.
    #[cfg(test)]
    ExpectConnected(bool),
    /// What a well-behaved client sends next for `read`, as far as the owner's answers say: a
    /// read of `file` if none, then its plans, its fetches (`staged` in the region, if any) and
    /// their commits, its finish, and its end.
    Proceed {
        read: u16,
        file: u8,
        staged: bool,
    },
}

impl FuzzedStep {
    /// Reads the first shared file's first byte into no span.
    pub(in crate::cache) fn start_read(call: u8, read: u16) -> Self {
        Self::StartRead {
            call,
            read,
            path: FuzzedPath::Picked(0),
            e_tag: None,
            size: None,
            spans: std::iter::once(0..1).collect(),
            intent: None,
            output: None,
        }
    }

    /// On a fresh read, wait for the fetch plan before the three frames share a write.
    pub(in crate::cache) fn oversized_during_fetch(call: u8, read: u16) -> [Self; 4] {
        let proceed = Self::Proceed {
            read,
            file: 0,
            staged: true,
        };
        let batch = Self::Batch(vec![
            Self::Land {
                read,
                fetch: 0,
                len: Some(1),
            },
            Self::LandStaged {
                read,
                fetch: 0,
                len: Some(1),
                staged: FuzzedSpan::Fresh,
            },
            Self::Oversized { call, read },
        ]);
        [proceed.clone(), proceed, Self::Fence, batch]
    }
}

#[derive(Clone, Debug)]
pub(in crate::cache) enum FuzzedPath {
    /// One of the store's files, or past them a path it doesn't hold.
    Picked(u8),
    Named(Vec<u8>),
}

#[derive(Clone, Debug)]
pub(in crate::cache) enum FuzzedSpan {
    /// Free in the region, and as long as the bytes need.
    Fresh,
    Named {
        offset: u64,
        len: u64,
    },
}
