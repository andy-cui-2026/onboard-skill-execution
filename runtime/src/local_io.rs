// SPDX-FileCopyrightText: 2026 mimicverse.ai
// SPDX-License-Identifier: GPL-3.0-only

use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::time::{Duration, Instant};

use rustix::net::{AddressFamily, SocketAddrUnix, SocketFlags, SocketType, connect, socket_with};

pub(crate) fn connect_local(address: &SocketAddrUnix) -> io::Result<UnixStream> {
    let socket = UnixStream::from(socket_with(
        AddressFamily::UNIX,
        SocketType::STREAM,
        SocketFlags::CLOEXEC | SocketFlags::NONBLOCK,
        None,
    )?);
    connect(&socket, address)?;
    socket.set_nonblocking(false)?;
    Ok(socket)
}

pub(crate) fn connect_bounded(
    address: &SocketAddrUnix,
    timeout: Duration,
) -> io::Result<UnixStream> {
    let socket = connect_local(address)?;
    socket.set_read_timeout(Some(timeout))?;
    socket.set_write_timeout(Some(timeout))?;
    Ok(socket)
}

pub(crate) struct DeadlineStream {
    stream: UnixStream,
    deadline: Instant,
}

impl DeadlineStream {
    pub(crate) fn new(stream: UnixStream, timeout: Duration) -> Self {
        Self::until(stream, Instant::now() + timeout)
    }

    pub(crate) fn until(stream: UnixStream, deadline: Instant) -> Self {
        Self { stream, deadline }
    }

    pub(crate) fn socket(&self) -> &UnixStream {
        &self.stream
    }

    pub(crate) fn into_inner(self) -> UnixStream {
        self.stream
    }

    pub(crate) fn deadline(&self) -> Instant {
        self.deadline
    }

    pub(crate) fn remaining(&self) -> io::Result<Duration> {
        let time = self.deadline.saturating_duration_since(Instant::now());
        if time.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "local request I/O deadline reached",
            ));
        }
        Ok(time)
    }
}

impl Read for DeadlineStream {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.stream.set_read_timeout(Some(self.remaining()?))?;
        self.stream.read(buffer)
    }
}

impl Write for DeadlineStream {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.stream.set_write_timeout(Some(self.remaining()?))?;
        self.stream.write(buffer)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.stream.flush()
    }
}
