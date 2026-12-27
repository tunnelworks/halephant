use std::io::ErrorKind;
use std::mem::MaybeUninit;

use socket2::SockRef;
use tokio::net::TcpStream;
use tokio_util::codec::Framed;

/// Whether the open connection holds no unread byte.
pub(super) fn is_silent<C>(framed: &Framed<TcpStream, C>) -> bool {
    // The socket itself answers, because the readiness that the runtime knows lags behind it.
    let peek = SockRef::from(framed.get_ref()).peek(&mut [MaybeUninit::uninit()]);
    framed.read_buffer().is_empty() && peek.is_err_and(|e| e.kind() == ErrorKind::WouldBlock)
}

#[cfg(test)]
mod tests {
    use futures_util::StreamExt;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio_util::codec::BytesCodec;

    use super::*;

    #[tokio::test]
    async fn a_byte_and_the_end_of_the_stream_break_the_silence() -> std::io::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let mut server = TcpStream::connect(listener.local_addr()?).await?;
        let (stream, _) = listener.accept().await?;
        let mut framed = Framed::new(stream, BytesCodec::new());
        assert!(is_silent(&framed));

        server.write_all(b"E").await?;
        framed.get_ref().peek(&mut [0]).await?;
        assert!(!is_silent(&framed));

        framed.next().await.transpose()?;
        assert!(is_silent(&framed));

        drop(server);
        assert!(framed.next().await.is_none());
        assert!(!is_silent(&framed));
        Ok(())
    }
}
