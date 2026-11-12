use super::{
    connection::{Connection, Stream},
    message,
};
use crate::rpc::wire::NodeMethod;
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
