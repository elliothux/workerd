use super::*;

#[cfg(unix)]
#[test]
fn own_fd_from_raw_rejects_negative_fds() {
    // -1 is OwnedFd's niche: turning it into an OwnedFd would be library UB, so the
    // conversion point must refuse it, as an error (the crate's no-panic policy).
    // Safety: rejected before constructing anything.
    assert!(unsafe { own_fd_from_raw(-1) }.is_err());
}

#[cfg(unix)]
#[test]
fn prepare_socket_rejects_negative_handles() {
    // Safety: rejected before constructing anything.
    assert!(unsafe { prepare_socket(-1, TAKE_OWNERSHIP) }.is_err());
}

#[cfg(unix)]
#[test]
fn prepare_socket_rejects_handles_that_do_not_fit_an_fd() {
    // Safety: rejected before constructing anything.
    assert!(unsafe { prepare_socket(i64::from(i32::MAX) + 1, TAKE_OWNERSHIP) }.is_err());
}

/// The happy path of the conversion point: an fd released by std becomes a socket2 socket
/// that owns it (closes it on drop) and is fully usable.
#[cfg(unix)]
#[test]
fn prepare_socket_takes_ownership_of_a_live_socket() {
    use std::os::fd::AsRawFd;
    use std::os::fd::IntoRawFd;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let raw = listener.into_raw_fd();
    // Safety: `into_raw_fd` transferred ownership of an open socket to us.
    let socket = unsafe { prepare_socket(i64::from(raw), TAKE_OWNERSHIP) }.unwrap();
    assert_eq!(socket.as_raw_fd(), raw);
    assert_eq!(
        socket.local_addr().unwrap().as_socket().unwrap().port(),
        port
    );
    // `socket` is the sole owner: dropping it closes the fd (socket2::Socket's drop glue).
}

/// `uninit_slice` must not touch the pointer for a zero-length request (KJ callers may pass
/// a null or dangling pointer with `maxBytes == 0`), and must cover exactly `len` bytes
/// otherwise.
#[test]
fn uninit_slice_respects_length() {
    // Safety: a null pointer with len 0 is never dereferenced by contract.
    let empty = unsafe { uninit_slice(std::ptr::null_mut(), 0) };
    assert!(empty.is_empty());
    let mut storage = [MaybeUninit::<u8>::uninit(); 8];
    // Safety: `storage` is live and exclusively ours for the slice's lifetime.
    let view = unsafe { uninit_slice(storage.as_mut_ptr().cast::<u8>(), 5) };
    assert_eq!(view.len(), 5);
    view[0].write(7);
    // Safety: element 0 was just initialized above.
    assert_eq!(unsafe { storage[0].assume_init() }, 7);
}

/// KJ's flag semantics: without `TAKE_OWNERSHIP` the caller's fd is untouched except for
/// `O_NONBLOCK` (shared through the dup) and Rust works on a `CLOEXEC` duplicate; with it
/// the fd itself is owned and gains `CLOEXEC`.
#[cfg(unix)]
#[test]
fn prepare_fd_applies_kj_flags() {
    use std::os::fd::AsRawFd;
    use std::os::fd::IntoRawFd;
    fn fd_flags(fd: i32) -> (i32, i32) {
        // Safety: F_GETFD/F_GETFL only read flags of a live descriptor.
        unsafe {
            (
                libc::fcntl(fd, libc::F_GETFD),
                libc::fcntl(fd, libc::F_GETFL),
            )
        }
    }
    let (a, _b) = std::os::unix::net::UnixStream::pair().unwrap();
    let raw = a.as_raw_fd();
    // Borrowed: a distinct, CLOEXEC dup; the original is now non-blocking too (shared
    // open file description) but still open.
    // Safety: `a` keeps `raw` open for the call.
    let dup = unsafe { prepare_fd(raw, 0) }.unwrap();
    assert_ne!(dup.as_raw_fd(), raw);
    assert_ne!(fd_flags(dup.as_raw_fd()).0 & libc::FD_CLOEXEC, 0);
    assert_ne!(fd_flags(dup.as_raw_fd()).1 & libc::O_NONBLOCK, 0);
    assert_ne!(
        fd_flags(raw).1 & libc::O_NONBLOCK,
        0,
        "O_NONBLOCK is per open file"
    );
    drop(dup);
    assert!(fd_flags(raw).0 >= 0, "the caller's fd is still open");

    // Owned, nothing declared: same fd, CLOEXEC added.
    let (c, d) = std::os::unix::net::UnixStream::pair().unwrap();
    let raw_c = c.into_raw_fd();
    // Safety: `into_raw_fd` transferred ownership.
    let owned = unsafe { prepare_fd(raw_c, TAKE_OWNERSHIP) }.unwrap();
    assert_eq!(owned.as_raw_fd(), raw_c);
    assert_ne!(fd_flags(raw_c).0 & libc::FD_CLOEXEC, 0);
    assert_ne!(fd_flags(raw_c).1 & libc::O_NONBLOCK, 0);
    drop(owned);
    // Observed through the peer, not by probing the released number (another thread could
    // reuse it): the pair's other end reads EOF once the owned end is closed.
    assert_eq!(
        std::io::Read::read(&mut &d, &mut [0u8; 1]).unwrap(),
        0,
        "owned: closed on drop"
    );
}

#[cfg(windows)]
#[test]
fn wrap_pipe_handle_rejects_invalid_and_non_pipe_handles() {
    use std::os::windows::io::IntoRawHandle;
    // Safety: rejected before constructing an OwnedHandle.
    assert!(unsafe { wrap_pipe_handle(0) }.is_err());
    assert!(unsafe { wrap_pipe_handle(u64::MAX) }.is_err());

    let path = std::env::temp_dir().join(format!("oc-not-a-pipe-{}", std::process::id()));
    let file = std::fs::File::create(&path).unwrap();
    let raw = file.into_raw_handle() as usize as u64;
    // Safety: `into_raw_handle` transferred ownership; `wrap_pipe_handle` closes it on error.
    let err = unsafe { wrap_pipe_handle(raw) };
    let _ = std::fs::remove_file(&path);
    assert!(err.is_err());
}

#[cfg(windows)]
#[test]
fn connect_broker_pipe_validates_slug_and_roundtrips_byte_and_message_modes() {
    use std::os::windows::fs::OpenOptionsExt;
    use std::os::windows::io::IntoRawHandle;

    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    use tokio::net::windows::named_pipe::PipeMode;
    use tokio::net::windows::named_pipe::ServerOptions;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let long_slug = "a".repeat(129);
    for bad in [
        "",
        "../foo",
        "foo/bar",
        "foo\\bar",
        "-leading",
        "a.b",
        "a b",
        "a\0b",
        long_slug.as_str(),
    ] {
        assert!(
            rt.block_on(connect_broker_pipe(bad)).is_err(),
            "slug {bad:?} should be rejected"
        );
    }

    // 1. Message-mode broker pipe: immediate back-to-back write_all + shutdown_write emits
    // zero-length EOF marker without sleeping, repeated shutdown_write is idempotent, and writes
    // after shutdown_write fail.
    let broker_slug = format!("test-msg-{}", std::process::id());
    let broker_addr = format!(r"\\.\pipe\open-compute-broker-{broker_slug}");
    let _ = std::thread::spawn(move || {
        let mut runtime = kj_rs_tokio::Runtime::new().unwrap();
        runtime.block_on(async move {
            let mut server = ServerOptions::new()
                .first_pipe_instance(true)
                .pipe_mode(PipeMode::Message)
                .create(&broker_addr)
                .unwrap();
            let client = connect_broker_pipe(&broker_slug).await.unwrap();
            server.connect().await.unwrap();
            let server_task = tokio::spawn(async move {
                let mut buf = [0u8; 8];
                let n1 = server.read(&mut buf).await.unwrap();
                assert_eq!(&buf[..n1], b"ping");
                let n2 = server.read(&mut buf).await.unwrap();
                assert_eq!(n2, 0, "zero-length message observed as 0-byte read");
                server.write_all(b"pong").await.unwrap();
            });
            client.write_all(b"ping").await.unwrap();
            crate::stream::stream_shutdown_write(&client).unwrap();
            crate::stream::stream_shutdown_write(&client).unwrap();
            assert!(client.write_all(b"after").await.is_err());
            let mut reply = [MaybeUninit::<u8>::uninit(); 4];
            let n = client.try_read_min(&mut reply, 4).await.unwrap();
            assert_eq!(n, 4);
            // Safety: 4 bytes initialized by try_read_min.
            let bytes = unsafe { std::slice::from_raw_parts(reply.as_ptr().cast::<u8>(), 4) };
            assert_eq!(bytes, b"pong");
            server_task.await.unwrap();
        })
    })
    .join()
    .unwrap();

    // 1b. Message-mode broker pipe >4 KiB write roundtrip arrives intact (4 KiB chunking avoids
    // mio-1.2.2 ERROR_MORE_DATA truncation) with immediate shutdown_write.
    let big_slug = format!("test-msg-big-{}", std::process::id());
    let big_addr = format!(r"\\.\pipe\open-compute-broker-{big_slug}");
    let _ = std::thread::spawn(move || {
        let mut runtime = kj_rs_tokio::Runtime::new().unwrap();
        runtime.block_on(async move {
            let mut server = ServerOptions::new()
                .first_pipe_instance(true)
                .pipe_mode(PipeMode::Message)
                .create(&big_addr)
                .unwrap();
            let client = connect_broker_pipe(&big_slug).await.unwrap();
            server.connect().await.unwrap();
            let payload: Vec<u8> = (0..16 * 1024).map(|i| (i % 251) as u8).collect();
            let expected = payload.clone();
            let server_task = tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let mut received = Vec::new();
                loop {
                    let n = server.read(&mut buf).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    received.extend_from_slice(&buf[..n]);
                }
                assert_eq!(received, expected, "16 KiB message-pipe payload intact");
                server.write_all(b"done").await.unwrap();
            });
            client.write_all(&payload).await.unwrap();
            crate::stream::stream_shutdown_write(&client).unwrap();
            let mut reply = [MaybeUninit::<u8>::uninit(); 4];
            let n = client.try_read_min(&mut reply, 4).await.unwrap();
            assert_eq!(n, 4);
            // Safety: 4 bytes initialized by try_read_min.
            let bytes = unsafe { std::slice::from_raw_parts(reply.as_ptr().cast::<u8>(), 4) };
            assert_eq!(bytes, b"done");
            server_task.await.unwrap();
        })
    })
    .join()
    .unwrap();

    // 2. Byte-mode wrapped pipe handle: roundtrip works, shutdown_write fails explicitly.
    let byte_addr = format!(r"\\.\pipe\open-compute-byte-test-{}", std::process::id());
    let _ = std::thread::spawn(move || {
        let mut runtime = kj_rs_tokio::Runtime::new().unwrap();
        runtime.block_on(async move {
            let mut server = ServerOptions::new()
                .first_pipe_instance(true)
                .pipe_mode(PipeMode::Byte)
                .create(&byte_addr)
                .unwrap();
            let raw_client = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .custom_flags(windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OVERLAPPED)
                .open(&byte_addr)
                .unwrap()
                .into_raw_handle() as usize as u64;
            let client = unsafe { wrap_pipe_handle(raw_client) }.unwrap();
            server.connect().await.unwrap();
            let server_task = tokio::spawn(async move {
                let mut buf = [0u8; 2];
                server.read_exact(&mut buf).await.unwrap();
                assert_eq!(&buf, b"hi");
                server.write_all(b"ok").await.unwrap();
            });
            client.write_all(b"hi").await.unwrap();
            let shutdown_err = crate::stream::stream_shutdown_write(&client);
            assert!(
                shutdown_err.is_err(),
                "byte-mode pipe must reject shutdownWrite"
            );
            let mut reply = [MaybeUninit::<u8>::uninit(); 2];
            let n = client.try_read_min(&mut reply, 2).await.unwrap();
            assert_eq!(n, 2);
            // Safety: 2 bytes initialized by try_read_min.
            let bytes = unsafe { std::slice::from_raw_parts(reply.as_ptr().cast::<u8>(), 2) };
            assert_eq!(bytes, b"ok");
            server_task.await.unwrap();
        })
    })
    .join()
    .unwrap();
}
