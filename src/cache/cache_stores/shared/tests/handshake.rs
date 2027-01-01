use super::*;
#[cfg(feature = "shuttle")]
use crate::io::sync::thread;
#[cfg(feature = "shuttle")]
use crate::io::test_schedule::TestSchedule;

fn answer_to(address: &OwnerAddress, hello: impl FnOnce(&FrameSocket)) -> Option<OwnerFrame> {
    let socket = FrameSocket::new(address.connect(geteuid()).unwrap()).unwrap();
    hello(&socket);
    match FrameReceiver::new(socket.try_clone().unwrap()).receive(64) {
        Ok(Some(answer)) => Some(OwnerFrame::decode(answer).unwrap()),
        Ok(None) => None,
        Err(error) => {
            let kind = error.kind();
            assert!(
                !matches!(
                    kind,
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ),
                "the owner neither answered nor closed: {error}"
            );
            None
        }
    }
}

#[cfg(feature = "shuttle")]
#[test]
fn the_owner_admits_only_a_writer_of_its_first_cache_file() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let _owner = shared(&inner, &dir).build().unwrap();
        let cache_path = dir.path().join("cache");
        let writable = || dir.file_system.open_existing(&cache_path, true).unwrap();
        let address = OwnerAddress::of(
            writable().identity().unwrap(),
            #[cfg(feature = "shuttle")]
            &dir.transport,
        )
        .unwrap();
        let other = (dir.file_system)
            .open_cache_file(&dir.path().join("other"), false)
            .unwrap();
        let read_only = dir.file_system.open_existing(&cache_path, false).unwrap();

        let welcome = answer_to(&address, |socket| {
            Hello::new(PROTOCOL_VERSION, writable())
                .send(socket)
                .unwrap();
        });
        let version = PROTOCOL_VERSION;
        let region = false;
        assert_eq!(welcome, Some(OwnerFrame::Welcome { version, region }));
        let refused = [
            Hello::new(PROTOCOL_VERSION, other),
            Hello::new(PROTOCOL_VERSION, read_only),
        ];
        for hello in refused {
            assert_eq!(
                answer_to(&address, |socket| hello.send(socket).unwrap()),
                None
            );
        }
        // A frame with no descriptor, and a length no hello has.
        let bare = ClientFrame::Hello { version, region }.encode();
        let bare = answer_to(&address, |socket| socket.send(&bare).unwrap());
        assert_eq!(bare, None);
        let garbage = answer_to(&address, |socket| socket.send(&[0xff; 18]).unwrap());
        assert_eq!(garbage, None);
    });
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn the_socket_directory_must_be_private_and_cannot_be_a_symlink() {
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().join("private");
    OwnerAddress::ensure_private_dir(&dir).unwrap();
    OwnerAddress::ensure_private_dir(&dir).unwrap();
    assert_eq!(
        fs::metadata(&dir).unwrap().permissions().mode() & 0o777,
        0o700
    );

    let refused = |path: &std::path::Path| {
        let error = OwnerAddress::ensure_private_dir(path).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
    };
    let file = temp.path().join("file");
    fs::write(&file, b"occupied").unwrap();
    refused(&file);
    assert_eq!(fs::read(&file).unwrap(), b"occupied");

    let link = temp.path().join("link");
    symlink(&dir, &link).unwrap();
    refused(&link);
    refused(&link.join(""));
    for mode in [0o710, 0o701, 0o777] {
        fs::set_permissions(&dir, fs::Permissions::from_mode(mode)).unwrap();
        refused(&dir);
    }
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn a_client_connects_only_to_an_owner_of_its_user() {
    let dir = TestDirectory::new();
    let inner = Arc::new(InMemory::new());
    let _owner = shared(&inner, &dir).build().unwrap();
    let cache_file = (dir.file_system)
        .open_existing(&dir.path().join("cache"), false)
        .unwrap();
    let address = OwnerAddress::of(
        cache_file.identity().unwrap(),
        #[cfg(feature = "shuttle")]
        &dir.transport,
    )
    .unwrap();

    assert!(address.connect(geteuid()).is_ok());
    let another = Uid::from_raw(geteuid().as_raw() + 1);
    let refused = address.connect(another).unwrap_err();
    assert!(matches!(refused, crate::Error::Busy), "{refused}");
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn a_hellos_descriptors_close_on_exec() {
    let (client, owner) = UnixStream::pair().unwrap();
    let (client, owner) = (
        FrameSocket::new(client).unwrap(),
        FrameSocket::new(owner).unwrap(),
    );
    let region = ClientRegion::make().unwrap();
    let memory = region.descriptor().try_clone_to_owned().unwrap();
    let file = OpenFile::from(tempfile::tempfile().unwrap());
    Hello::new(PROTOCOL_VERSION, file)
        .with_region(memory)
        .send(&client)
        .unwrap();

    let hello = Hello::receive(&owner).unwrap();
    let memory = hello.into_region().expect("the region came");
    let flags = rustix::io::fcntl_getfd(&memory).unwrap();
    assert!(flags.contains(rustix::io::FdFlags::CLOEXEC), "{flags:?}");
}

#[cfg(feature = "shuttle")]
#[test]
fn the_owner_tells_a_client_of_another_version_its_own() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let _owner = shared(&inner, &dir).build().unwrap();
        let cache_file = (dir.file_system)
            .open_existing(&dir.path().join("cache"), true)
            .unwrap();
        let address = OwnerAddress::of(
            cache_file.identity().unwrap(),
            #[cfg(feature = "shuttle")]
            &dir.transport,
        )
        .unwrap();
        let socket = FrameSocket::new(address.connect(geteuid()).unwrap()).unwrap();

        Hello::new(PROTOCOL_VERSION + 1, cache_file)
            .send(&socket)
            .unwrap();
        let mut frames = FrameReceiver::new(socket.try_clone().unwrap());
        let welcome = OwnerFrame::decode(frames.receive(64).unwrap().expect("an answer")).unwrap();
        let (version, region) = (PROTOCOL_VERSION, false);
        assert_eq!(welcome, OwnerFrame::Welcome { version, region });
        let closed = frames.receive(64);
        assert!(
            matches!(closed, Ok(None)),
            "the owner closes the connection: {closed:?}"
        );
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_cache_whose_owner_speaks_another_version_is_busy_at_once() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let cache_file = (dir.file_system)
            .open_cache_file(&dir.path().join("cache"), false)
            .unwrap();
        cache_file.try_lock().unwrap();
        let address = OwnerAddress::of(
            cache_file.identity().unwrap(),
            #[cfg(feature = "shuttle")]
            &dir.transport,
        )
        .unwrap();
        let listener = address.listen().unwrap();
        let other_owner = thread::spawn(move || {
            let (connection, _) = listener.accept().unwrap();
            let socket = FrameSocket::new(connection).unwrap();
            Hello::receive(&socket).unwrap();
            let (version, region) = (PROTOCOL_VERSION + 1, false);
            socket
                .send(&OwnerFrame::Welcome { version, region }.encode())
                .unwrap();
        });

        let refused = shared(&inner, &dir).build().unwrap_err();
        assert!(matches!(refused, crate::Error::Busy), "{refused}");
        other_owner.join().unwrap();
        address.remove();
    });
}

/// A region that could shrink (a file) is welcomed without it; a hello that claims a region
/// and sends none is closed.
#[cfg(not(feature = "shuttle"))]
#[test]
fn the_owner_maps_a_clients_region_that_cannot_shrink() {
    let dir = TestDirectory::new();
    let inner = Arc::new(InMemory::new());
    let _owner = shared(&inner, &dir).build().unwrap();
    let cache_path = dir.path().join("cache");
    let writable = || dir.file_system.open_existing(&cache_path, true).unwrap();
    let address = OwnerAddress::of(
        writable().identity().unwrap(),
        #[cfg(feature = "shuttle")]
        &dir.transport,
    )
    .unwrap();
    let version = PROTOCOL_VERSION;

    let region = ClientRegion::make().unwrap();
    let memory = region.descriptor().try_clone_to_owned().unwrap();
    let welcome = answer_to(&address, |socket| {
        let hello = Hello::new(version, writable()).with_region(memory);
        hello.send(socket).unwrap();
    });
    let region = true;
    assert_eq!(welcome, Some(OwnerFrame::Welcome { version, region }));

    let file = tempfile::tempfile().unwrap();
    file.set_len(1 << 20).unwrap();
    let welcome = answer_to(&address, |socket| {
        let hello = Hello::new(version, writable()).with_region(file.into());
        hello.send(socket).unwrap();
    });
    let region = false;
    assert_eq!(welcome, Some(OwnerFrame::Welcome { version, region }));

    let claimed = answer_to(&address, |socket| {
        let frame = ClientFrame::Hello {
            version,
            region: true,
        };
        Hello::new(version, writable())
            .send_as(socket, &frame.encode())
            .unwrap();
    });
    assert_eq!(claimed, None);
}

#[cfg(feature = "shuttle")]
#[test]
fn a_silent_hello_expires_only_when_the_test_advances_time() {
    TestSchedule::check(|| {
        let transport = protocol::Transport::default();
        let file = FileIdentity::new(1, 1);
        let address = OwnerAddress::of(file, &transport).unwrap();
        let listener = address.listen().unwrap();
        let client = address.connect(geteuid()).unwrap();
        let (socket, _) = listener.accept().unwrap();
        socket.set_read_timeout(Some(Hello::WAIT)).unwrap();
        let (done, result) = mpsc::channel();
        let serving = thread::spawn(move || {
            done.send(Hello::receive(&socket).is_err()).unwrap();
        });
        wait_until(|| transport.clock().timers_waiting() == 1);
        assert!(result.try_recv().is_err());
        transport.advance_clock(Hello::WAIT - Duration::from_nanos(1));
        assert!(result.try_recv().is_err());
        transport.advance_clock(Duration::from_nanos(1));
        assert!(result.recv().unwrap());
        serving.join().unwrap();
        drop(client);
        address.remove();
    });
}
