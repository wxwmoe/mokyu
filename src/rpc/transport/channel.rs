use super::{
    connection::{Connection, Stream},
    message,
};
use crate::rpc::wire::{NodeMethod, PendingData, PendingRead};
use prost::Message;
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt},
    sync::mpsc,
    task::JoinHandle,
};
use tonic::Status;

pub(crate) struct Receiver<T> {
    queue: mpsc::Receiver<Result<T, Status>>,
    reader: JoinHandle<()>,
    writer: Option<JoinHandle<()>>,
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        self.reader.abort();
        if let Some(writer) = &self.writer {
            writer.abort();
        }
    }
}

impl<T> Receiver<T> {
    pub(crate) async fn message(&mut self) -> Result<Option<T>, Status> {
        self.queue.recv().await.transpose()
    }
}

pub(crate) fn receive<T>(
    mut reader: impl AsyncRead + Unpin + Send + 'static,
    limit: usize,
) -> Receiver<T>
where
    T: Message + Default + Send + 'static,
{
    let (tx, queue) = mpsc::channel(1);
    let reader = tokio::spawn(async move {
        loop {
            let slot = match tx.reserve().await {
                Ok(slot) => slot,
                Err(_) => return,
            };
            match message::receive(&mut reader, limit).await {
                Ok(Some(value)) => slot.send(Ok(value)),
                Ok(None) => return,
                Err(error) => {
                    slot.send(Err(error));
                    return;
                }
            }
        }
    });
    Receiver {
        queue,
        reader,
        writer: None,
    }
}

pub(crate) async fn send<T>(
    mut writer: impl AsyncWrite + Unpin,
    mut queue: mpsc::Receiver<T>,
    limit: usize,
) -> anyhow::Result<()>
where
    T: Message,
{
    while let Some(value) = queue.recv().await {
        message::send_message(&mut writer, &value, limit).await?;
    }
    message::finish(&mut writer).await
}

pub(crate) async fn open<I, O>(
    conn: &Connection,
    method: NodeMethod,
    read_limit: usize,
    write_limit: usize,
) -> Result<(mpsc::Sender<I>, Receiver<O>), Status>
where
    I: Message + Send + 'static,
    O: Message + Default + Send + 'static,
{
    let mut stream: Stream = conn.open().await?;
    stream.write_u16(method as u16).await.map_err(message::io)?;
    let (read, write) = tokio::io::split(stream);
    let (out, rx) = mpsc::channel(1);
    let mut incoming = receive(read, read_limit);
    incoming.writer = Some(tokio::spawn(async move {
        let _ = send(write, rx, write_limit).await;
    }));
    Ok((out, incoming))
}

pub(crate) async fn pending_read(
    conn: &Connection,
    request: &PendingRead,
    read_limit: usize,
    write_limit: usize,
    acceptance: std::time::Duration,
) -> anyhow::Result<Receiver<PendingData>> {
    let stream = tokio::time::timeout(acceptance, async {
        let mut stream = conn.open_pending(request.prefetch).await?;
        stream
            .write_u16(NodeMethod::NodeTransportReadPending as u16)
            .await?;
        message::send_message(&mut stream, request, write_limit).await?;
        // The application END completes the request. Keep the transport open so
        // dropping the response resets a writer blocked on its receive window.
        message::end(&mut stream).await?;
        stream.flush().await?;
        message::accepted(&mut stream).await?;
        Ok::<_, anyhow::Error>(stream)
    })
    .await
    .map_err(|_| Status::deadline_exceeded("node admission timed out"))??;
    Ok(receive(stream, read_limit))
}

pub(crate) async fn exchange<I, O>(
    conn: &Connection,
    method: NodeMethod,
    source: impl futures_util::Stream<Item = I> + Send + 'static,
    read_limit: usize,
    write_limit: usize,
    acceptance: std::time::Duration,
) -> Result<Receiver<O>, Status>
where
    I: Message + Send + 'static,
    O: Message + Default + Send + 'static,
{
    use futures_util::StreamExt;
    exchange_marked(
        conn,
        method,
        source.map(|item| (item, None)),
        read_limit,
        write_limit,
        acceptance,
    )
    .await
}

pub(crate) async fn exchange_marked<I, O>(
    conn: &Connection,
    method: NodeMethod,
    source: impl futures_util::Stream<Item = (I, Option<super::records::Mark>)> + Send + 'static,
    read_limit: usize,
    write_limit: usize,
    acceptance: std::time::Duration,
) -> Result<Receiver<O>, Status>
where
    I: Message + Send + 'static,
    O: Message + Default + Send + 'static,
{
    use futures_util::StreamExt;
    let mut stream = conn.open().await?;
    stream.write_u16(method as u16).await.map_err(message::io)?;
    let cursor = stream.cursor.clone();
    let (mut reader, mut writer) = tokio::io::split(stream);
    // Dropping the call also drops the producer when admission fails or times out.
    let writing = tokio::spawn(async move {
        let mut source = std::pin::pin!(source);
        while let Some((input, mark)) = source.next().await {
            if let (Some(cursor), Some(mark)) = (&cursor, mark) {
                cursor.mark(mark, 5 + input.encoded_len());
            }
            if message::send_message(&mut writer, &input, write_limit)
                .await
                .is_err()
            {
                return;
            }
        }
        let _ = message::finish(&mut writer).await;
    });
    let mut guard = Abort(Some(writing));
    tokio::time::timeout(acceptance, message::accepted(&mut reader))
        .await
        .map_err(|_| Status::deadline_exceeded("node admission timed out"))??;
    let mut output = receive(reader, read_limit);
    output.writer = guard.0.take();
    Ok(output)
}
struct Abort(Option<JoinHandle<()>>);
impl Drop for Abort {
    fn drop(&mut self) {
        if let Some(task) = self.0.take() {
            task.abort();
        }
    }
}
