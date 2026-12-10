use std::{
    io,
    pin::Pin,
    task::{Context, Poll, ready},
};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

const MAX_HEAD: usize = 16 * 1024;
const MAX_HEADERS: usize = 64;

/// Check the first response head before Hyper can normalize framing headers.
/// Replay the validated bytes unchanged for Hyper's body decoder.
pub(super) struct CheckedHead<T> {
    io: T,
    read: ReadState,
}

enum ReadState {
    Head(Vec<u8>),
    Replay { bytes: Vec<u8>, offset: usize },
    Body,
}

impl<T> CheckedHead<T> {
    pub(super) fn new(io: T) -> Self {
        Self {
            io,
            read: ReadState::Head(Vec::new()),
        }
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for CheckedHead<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        output: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if output.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let this = self.get_mut();
        loop {
            match &mut this.read {
                ReadState::Head(bytes) => {
                    let mut scratch = [0; 4096];
                    let capacity = scratch.len().min(MAX_HEAD - bytes.len());
                    let mut input = ReadBuf::new(&mut scratch[..capacity]);
                    ready!(Pin::new(&mut this.io).poll_read(context, &mut input))?;
                    if input.filled().is_empty() {
                        return Poll::Ready(Err(io::ErrorKind::UnexpectedEof.into()));
                    }
                    let scan_from = bytes.len().saturating_sub(3);
                    bytes.extend_from_slice(input.filled());
                    if let Some(end) = bytes[scan_from..]
                        .windows(4)
                        .position(|window| window == b"\r\n\r\n")
                    {
                        check_framing(&bytes[..scan_from + end + 4])?;
                        this.read = ReadState::Replay {
                            bytes: std::mem::take(bytes),
                            offset: 0,
                        };
                    } else if bytes.len() == MAX_HEAD {
                        return Poll::Ready(Err(invalid_head()));
                    }
                }
                ReadState::Replay { bytes, offset } => {
                    let count = output.remaining().min(bytes.len() - *offset);
                    output.put_slice(&bytes[*offset..*offset + count]);
                    *offset += count;
                    if *offset == bytes.len() {
                        this.read = ReadState::Body;
                    }
                    return Poll::Ready(Ok(()));
                }
                ReadState::Body => return Pin::new(&mut this.io).poll_read(context, output),
            }
        }
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for CheckedHead<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().io).poll_write(context, bytes)
    }

    fn poll_flush(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().io).poll_flush(context)
    }

    fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().io).poll_shutdown(context)
    }
}

fn check_framing(head: &[u8]) -> io::Result<()> {
    let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let mut response = httparse::Response::new(&mut headers);
    if response.parse(head).map_err(|_| invalid_head())? != httparse::Status::Complete(head.len())
        || !response
            .code
            .is_some_and(|code| (200..=599).contains(&code))
    {
        return Err(invalid_head());
    }

    let mut framing = None;
    for header in response.headers {
        let is_length = header.name.eq_ignore_ascii_case("content-length");
        if !is_length && !header.name.eq_ignore_ascii_case("transfer-encoding") {
            continue;
        }
        if framing.is_some() {
            return Err(invalid_head());
        }
        framing = Some(if is_length {
            !header.value.is_empty() && header.value.iter().all(u8::is_ascii_digit)
        } else {
            response.version == Some(1) && header.value.eq_ignore_ascii_case(b"chunked")
        });
    }
    if framing != Some(true) {
        return Err(invalid_head());
    }
    Ok(())
}

fn invalid_head() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid ClickHouse HTTP framing",
    )
}
