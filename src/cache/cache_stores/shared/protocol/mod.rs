#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
mod address;
#[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
#[path = "simulated_address.rs"]
mod address;
mod frame_socket;
mod frames;
mod handshake;
mod region;

pub(super) use address::OwnerAddress;
pub(super) use frame_socket::FrameReceiver;
pub(super) use frame_socket::FrameSender;
pub(super) use frame_socket::FrameSocket;
pub(super) use frame_socket::Outbound;
#[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
pub(in crate::cache) use frame_socket::Transport;
#[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
pub(super) use frame_socket::simulated::Listener;
pub(super) use frames::ClientFrame;
pub(super) use frames::FetchSpec;
pub(super) use frames::FrameReader;
#[cfg(feature = "__fuzz")]
pub use frames::FuzzedFrame;
pub(super) use frames::MAX_OPEN_READS;
#[cfg(all(test, feature = "object-store"))]
pub(super) use frames::MOST_READ_BYTES;
pub(super) use frames::NextStep;
pub(super) use frames::OwnedPathRetirement;
pub(super) use frames::OwnerFrame;
pub(super) use frames::PROTOCOL_VERSION;
pub(super) use handshake::Hello;
pub(super) use region::ClientRegion;
pub(super) use region::OwnerRegion;
pub(super) use region::RegionSpan;
pub(super) use region::SpanName;

#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
mod shutdown_wake;
#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
pub(super) use shutdown_wake::ShutdownBell;
#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
pub(super) use shutdown_wake::ShutdownWake;
