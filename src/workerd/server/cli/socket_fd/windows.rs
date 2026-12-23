//! `--socket-fd` on Windows: there is no re-exec to keep the socket for, so the server simply
//! takes it.

use std::io;

use crate::socket_fd::Error;

pub struct InheritedSocket(u32);

impl InheritedSocket {
    /// Checks that `fd` is a socket that is listening (where the provider can tell).
    pub fn take(fd: u32) -> Result<Self, Error> {
        if is_listener(fd)? == Some(false) {
            return Err(Error::NotListening);
        }
        Ok(Self(fd))
    }

    pub fn duplicate_for_server(&self) -> io::Result<socket2::Socket> {
        use std::os::windows::io::FromRawSocket;
        use std::os::windows::io::IntoRawSocket;
        use std::os::windows::io::OwnedSocket;

        // SAFETY: the handle was checked to be a socket; it is released again below, so this
        // process keeps it as inherited.
        let owned = unsafe { OwnedSocket::from_raw_socket(self.0.into()) };
        let duplicate = owned.try_clone();
        let _ = owned.into_raw_socket();
        Ok(socket2::Socket::from(duplicate?))
    }
}

/// `--control-fd`: a duplicate of the C runtime descriptor's handle (a parent passes extra
/// descriptors through the C runtime's handle table, as Node.js does), as a file the server writes
/// its events to. The inherited descriptor stays open, as on Unix.
pub fn control_file(fd: u32) -> io::Result<std::fs::File> {
    use std::os::windows::io::BorrowedHandle;
    use std::os::windows::io::RawHandle;

    let not_open = || io::Error::new(io::ErrorKind::InvalidInput, "File descriptor is not open.");
    let raw = i32::try_from(fd).map_err(|_| not_open())?;
    // SAFETY: the C runtime checks the descriptor itself, returning -1 for one that is not open,
    // or -2 for a standard stream with no handle.
    let handle = unsafe { libc::get_osfhandle(raw) };
    if handle == -1 || handle == -2 {
        return Err(not_open());
    }
    // SAFETY: borrowed for the duplication only; the C runtime keeps owning the handle.
    let inherited = unsafe { BorrowedHandle::borrow_raw(handle as RawHandle) };
    inherited.try_clone_to_owned().map(std::fs::File::from)
}

/// Validates an inherited Win32 `HANDLE` integer without closing it on failure, returning the
/// owned handle on success. Rejects `0`, `INVALID_HANDLE_VALUE`, handles that do not fit in
/// `usize`, and `FILE_TYPE_UNKNOWN`. If `require_pipe` is true, also requires `FILE_TYPE_PIPE`.
fn take_inherited_handle(
    handle: u64,
    require_pipe: bool,
) -> io::Result<std::os::windows::io::OwnedHandle> {
    use std::os::windows::io::FromRawHandle;
    use std::os::windows::io::OwnedHandle;
    use std::os::windows::io::RawHandle;

    use windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE;
    use windows_sys::Win32::Storage::FileSystem::FILE_TYPE_PIPE;
    use windows_sys::Win32::Storage::FileSystem::FILE_TYPE_UNKNOWN;
    use windows_sys::Win32::Storage::FileSystem::GetFileType;

    let invalid = |msg: &'static str| io::Error::new(io::ErrorKind::InvalidInput, msg);
    if handle == 0 || handle == u64::MAX {
        return Err(invalid("Handle must not be 0 or INVALID_HANDLE_VALUE."));
    }
    let raw_usize = usize::try_from(handle).map_err(|_| invalid("Handle value out of range."))?;
    let raw = raw_usize as RawHandle;
    if raw == INVALID_HANDLE_VALUE {
        return Err(invalid("Handle must not be INVALID_HANDLE_VALUE."));
    }
    // SAFETY: `GetFileType` queries the handle without taking ownership or modifying state.
    let file_type = unsafe { GetFileType(raw) };
    if file_type == FILE_TYPE_UNKNOWN {
        return Err(invalid("Handle is invalid or has an unknown file type."));
    }
    if require_pipe && file_type != FILE_TYPE_PIPE {
        return Err(invalid("Handle is not a pipe."));
    }
    // SAFETY: the handle was validated above and was inherited from the parent for this server to
    // own; nothing else in this process owns or closes it.
    Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
}

/// `--control-handle`: an inherited Win32 `HANDLE` the server writes its JSON events to.
pub fn control_handle(handle: u64) -> io::Result<std::fs::File> {
    take_inherited_handle(handle, false).map(std::fs::File::from)
}

/// `--drain-handle`: the read end of an inherited pipe whose EOF triggers a graceful drain.
pub fn drain_handle(handle: u64) -> io::Result<std::fs::File> {
    take_inherited_handle(handle, true).map(std::fs::File::from)
}

/// `--host-extension-handle`: an inherited overlapped bidirectional pipe `HANDLE` for the host
/// extension broker.
pub fn host_extension_handle(handle: u64) -> io::Result<std::os::windows::io::OwnedHandle> {
    take_inherited_handle(handle, true)
}

/// Whether the socket is listening, or `None` where the provider cannot say (the server finds out
/// at the first `accept()`). `Error::NotSocket` if `fd` is not a socket, closed handles included.
#[expect(clippy::expect_used, reason = "the size of an i32 fits an i32")]
fn is_listener(fd: u32) -> Result<Option<bool>, Error> {
    use windows_sys::Win32::Networking::WinSock as winsock;

    let mut acceptcon: i32 = 0;
    let mut optlen = i32::try_from(size_of::<i32>()).expect("the size of an i32 fits an i32");
    // SAFETY: winsock validates the handle itself and reports a bad one through the return value;
    // the pointers name `acceptcon` and `optlen`, which outlive the call.
    let result = unsafe {
        winsock::getsockopt(
            fd as winsock::SOCKET,
            winsock::SOL_SOCKET,
            winsock::SO_ACCEPTCONN,
            (&raw mut acceptcon).cast(),
            &raw mut optlen,
        )
    };
    if result == winsock::SOCKET_ERROR {
        // SAFETY: reads this thread's last winsock error, set by the call above.
        return match unsafe { winsock::WSAGetLastError() } {
            winsock::WSAENOTSOCK => Err(Error::NotSocket),
            winsock::WSAENOPROTOOPT => Ok(None),
            error => Err(Error::Os(io::Error::from_raw_os_error(error))),
        };
    }
    Ok(Some(acceptcon != 0))
}
