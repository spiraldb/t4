#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
use std::fs::File;
#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
use std::io::IoSlice;
#[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
use std::io::Read;
#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
use std::mem::MaybeUninit;
#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
use std::os::fd::AsFd;
use std::time::Duration;

use bytes::Bytes;
#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
use rustix::net::SendAncillaryBuffer;
#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
use rustix::net::SendAncillaryMessage;

use super::frame_socket::FrameSocket;
use super::frames::ClientFrame;
use super::frames::FrameReader;
use super::frames::PROTOCOL_VERSION;
use super::region::ClientRegion;
use super::region::RegionDescriptor;
use crate::io::error::Error;
use crate::io::error::Result;
use crate::io::file_system::FileIdentity;
use crate::io::file_system::OpenFile;

/// Admission is by write access to the first cache file: whoever may write it may use the cache.
pub(in crate::cache::cache_stores::shared) struct Hello {
    version: u32,
    cache_file: OpenFile,
    region: Option<RegionDescriptor>,
}

impl Hello {
    pub(in crate::cache::cache_stores::shared) const WAIT: Duration = Duration::from_secs(5);

    /// All an owner reads from a peer it hasn't admitted, so that a peer can't make it allocate.
    pub(in crate::cache::cache_stores::shared) const FRAME_BYTES: usize = 8 + 1 + 4 + 4 + 1;

    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
    const MOST_DESCRIPTORS: usize = FrameSocket::MAX_HANDSHAKE_DESCRIPTORS;

    pub(in crate::cache::cache_stores::shared) fn new(version: u32, cache_file: OpenFile) -> Self {
        Self {
            version,
            cache_file,
            region: None,
        }
    }

    pub(in crate::cache::cache_stores::shared) fn for_client(
        cache_file: OpenFile,
        region: Option<&ClientRegion>,
    ) -> std::io::Result<Self> {
        let hello = Self::new(PROTOCOL_VERSION, cache_file);
        let Some(region) = region else {
            return Ok(hello);
        };
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        let descriptor = region.descriptor().try_clone_to_owned()?;
        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
        let descriptor = region.descriptor();
        Ok(hello.with_region(descriptor))
    }

    #[must_use]
    pub(in crate::cache::cache_stores::shared) fn with_region(
        self,
        region: RegionDescriptor,
    ) -> Self {
        Self {
            region: Some(region),
            ..self
        }
    }

    pub(in crate::cache::cache_stores::shared) fn version(&self) -> u32 {
        self.version
    }

    pub(in crate::cache::cache_stores::shared) fn into_region(self) -> Option<RegionDescriptor> {
        self.region
    }

    pub(in crate::cache::cache_stores::shared) fn send(
        &self,
        socket: &FrameSocket,
    ) -> std::io::Result<()> {
        let frame = ClientFrame::Hello {
            version: self.version,
            region: self.region.is_some(),
        };
        self.send_as(socket, &frame.encode())
    }

    /// `frame` is the hello's own, or in a test, a protocol-breaking peer's.
    pub(in crate::cache::cache_stores::shared) fn send_as(
        &self,
        socket: &FrameSocket,
        frame: &[u8],
    ) -> std::io::Result<()> {
        debug_assert_eq!(frame.len(), Self::FRAME_BYTES);
        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
        {
            socket.send_descriptors(self.cache_file.try_clone()?, self.region.clone());
            socket.send(frame)
        }
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        {
            let cache_file = self.cache_file.as_fd();
            let descriptors = match &self.region {
                Some(region) => vec![cache_file, region.as_fd()],
                None => vec![cache_file],
            };
            let sent = loop {
                let mut space =
                    [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(Self::MOST_DESCRIPTORS))];
                let mut control = SendAncillaryBuffer::new(&mut space);
                let pushed = control.push(SendAncillaryMessage::ScmRights(&descriptors));
                assert!(pushed, "the buffer has room for every descriptor");
                match rustix::net::sendmsg(
                    socket,
                    &[IoSlice::new(frame)],
                    &mut control,
                    super::ShutdownWake::SEND_FLAGS,
                ) {
                    Err(rustix::io::Errno::INTR) => {}
                    sent => break sent?,
                }
            };
            socket.send(&frame[sent..])
        }
    }

    #[expect(
        clippy::expect_used,
        clippy::unwrap_in_result,
        reason = "The handshake checks the length and descriptor count first."
    )]
    pub(in crate::cache::cache_stores::shared) fn receive(socket: &FrameSocket) -> Result<Self> {
        let mut frame = [0; Self::FRAME_BYTES];
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        let descriptors = {
            let mut read = 0;
            let mut all_descriptors = Vec::new();
            while read < frame.len() {
                let (bytes, chunk_fds) = socket.receive_with_descriptors(&mut frame[read..])?;
                // Set at once after the receive, though a process spawned meanwhile could inherit them.
                #[cfg(not(target_os = "linux"))]
                if let Some(fds) = &chunk_fds {
                    for descriptor in fds {
                        rustix::io::fcntl_setfd(descriptor, rustix::io::FdFlags::CLOEXEC)
                            .map_err(std::io::Error::from)?;
                    }
                }
                let fds = chunk_fds
                    .ok_or_else(|| FrameReader::malformed("hello: more than two descriptors"))?;
                all_descriptors.extend(fds);
                if all_descriptors.len() > Self::MOST_DESCRIPTORS {
                    return Err(FrameReader::malformed("hello: more than two descriptors"));
                }
                if bytes == 0 {
                    return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
                }
                read += bytes;
            }
            all_descriptors
        };
        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
        let (cache_file, region_descriptor) = {
            (&*socket).read_exact(&mut frame)?;
            socket
                .take_descriptors()
                .ok_or_else(|| FrameReader::malformed("hello: descriptors missing"))?
        };
        let (length, body) = frame.split_at(size_of::<u64>());
        let length = u64::from_le_bytes(length.try_into().expect("a u64's bytes"));
        if length != body.len() as u64 {
            return Err(FrameReader::malformed("hello's length"));
        }
        let ClientFrame::Hello { version, region } =
            ClientFrame::decode(Bytes::copy_from_slice(body))?
        else {
            return Err(FrameReader::malformed("hello: another frame"));
        };
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        let (cache_file, region_descriptor) = {
            if descriptors.len() != 1 + usize::from(region) {
                return Err(FrameReader::malformed(
                    "hello: other descriptors than it says",
                ));
            }
            let mut descriptors = descriptors.into_iter();
            let cache_file = descriptors.next().expect("one descriptor at least");
            (OpenFile::from(File::from(cache_file)), descriptors.next())
        };
        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
        if region != region_descriptor.is_some() {
            return Err(FrameReader::malformed("hello: region descriptor"));
        }
        Ok(Self {
            version,
            cache_file,
            region: region_descriptor,
        })
    }

    pub(in crate::cache::cache_stores::shared) fn admit(
        &self,
        first_file: FileIdentity,
    ) -> Result<()> {
        if self.version != PROTOCOL_VERSION {
            return Err(Self::refused("of another protocol version"));
        }
        if self.cache_file.identity()? != first_file {
            return Err(Self::refused("with a descriptor of another file"));
        }
        if !self.cache_file.is_writable()? {
            return Err(Self::refused("with a descriptor not open for writing"));
        }
        Ok(())
    }

    fn refused(why: &str) -> Error {
        Error::Io(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            format!("a client's hello {why}"),
        ))
    }
}

#[cfg(test)]
#[cfg(not(feature = "shuttle"))]
mod tests {
    use std::io::Read;

    use super::FrameSocket;
    use super::Hello;
    use crate::cache::cache_stores::shared::protocol::frames::ClientFrame;
    use crate::cache::cache_stores::shared::protocol::frames::PROTOCOL_VERSION;
    use crate::io::error as io_error;

    #[test]
    fn second_hello_fragment_rejects_and_closes_extra_descriptors() {
        use std::io::IoSlice;
        use std::io::{self};
        use std::mem::MaybeUninit;
        use std::os::fd::AsFd;
        use std::os::unix::net::UnixStream;

        use rustix::net::SendAncillaryBuffer;
        use rustix::net::SendAncillaryMessage;
        use rustix::net::SendFlags;
        use rustix::net::sendmsg;

        let frame = ClientFrame::Hello {
            version: PROTOCOL_VERSION,
            region: false,
        }
        .encode();
        assert_eq!(frame.len(), Hello::FRAME_BYTES);
        let (sender, receiver) = UnixStream::pair().unwrap();
        let owner = FrameSocket::new(receiver).unwrap();
        let (mut reader, writer) = io::pipe().unwrap();
        rustix::fs::fcntl_setfl(&reader, rustix::fs::OFlags::NONBLOCK).unwrap();
        for fragment in frame.chunks(9) {
            let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
            let mut control = SendAncillaryBuffer::new(&mut space);
            let descriptors = [writer.as_fd()];
            assert!(control.push(SendAncillaryMessage::ScmRights(&descriptors)));
            assert_eq!(
                sendmsg(
                    &sender,
                    &[IoSlice::new(fragment)],
                    &mut control,
                    SendFlags::empty()
                )
                .unwrap(),
                fragment.len()
            );
        }
        drop(writer);
        assert!(matches!(
            Hello::receive(&owner),
            Err(io_error::Error::Io(error)) if error.kind() == io::ErrorKind::InvalidData
        ));
        assert_eq!(reader.read(&mut [0]).unwrap(), 0);
    }

    #[test]
    fn receive_closes_all_received_descriptors_on_ctrunc() {
        let frame = ClientFrame::Hello {
            version: PROTOCOL_VERSION,
            region: true,
        }
        .encode();
        for count in [3, 32, FrameSocket::MAX_TEST_SCM_RIGHTS] {
            let (owner, mut reader) = FrameSocket::with_pipe_writers(&frame, count);
            assert!(Hello::receive(&owner).is_err());
            assert!(matches!(reader.read(&mut [0]), Ok(0)), "pipe writer leaked");
        }
    }
}
