use anyhow::{Result, ensure};
use prost::Message;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tonic::{Code, Status};

const MESSAGE: u8 = 1;
const END: u8 = 2;
const STATUS: u8 = 3;
const ACCEPTED: u8 = 4;
const ERROR_LIMIT: usize = 4096;

pub(crate) async fn send_message<W, T>(writer: &mut W, msg: &T, limit: usize) -> Result<()>
where
    W: AsyncWrite + Unpin,
    T: Message,
{
    let len = msg.encoded_len();
    ensure!(len <= limit, "node message exceeds output budget");
    writer.write_u8(MESSAGE).await?;
    writer.write_u32(u32::try_from(len)?).await?;
    writer.write_all(&msg.encode_to_vec()).await?;
    Ok(())
}

pub(crate) async fn end(writer: &mut (impl AsyncWrite + Unpin)) -> Result<()> {
    writer.write_u8(END).await?;
    Ok(())
}

pub(crate) async fn finish(writer: &mut (impl AsyncWrite + Unpin)) -> Result<()> {
    end(writer).await?;
    writer.shutdown().await?;
    Ok(())
}

pub(crate) async fn status(writer: &mut (impl AsyncWrite + Unpin), error: &Status) -> Result<()> {
    let mut end = error.message().len().min(ERROR_LIMIT - 256);
    while !error.message().is_char_boundary(end) {
        end -= 1;
    }
    let service_code = error
        .metadata()
        .get("mokyu-s3-code")
        .and_then(|v| v.to_str().ok())
        .filter(|v| v.len() <= 128)
        .map(str::to_owned);
    let failure = crate::rpc::wire::NodeFailure {
        code: error.code() as u32,
        message: error.message()[..end].to_owned(),
        service_code,
        retry_reason: error
            .metadata()
            .get("mokyu-retryable")
            .and_then(|v| v.to_str().ok())
            .filter(|v| v.len() <= 64)
            .map(str::to_owned),
        retry_after_seconds: error
            .metadata()
            .get("retry-after")
            .and_then(|v| v.to_str().ok()?.parse().ok()),
    };
    writer.write_u8(STATUS).await?;
    writer
        .write_u16(u16::try_from(failure.encoded_len())?)
        .await?;
    writer.write_all(&failure.encode_to_vec()).await?;
    writer.shutdown().await?;
    Ok(())
}

pub(crate) async fn receive<R, T>(reader: &mut R, limit: usize) -> Result<Option<T>, Status>
where
    R: AsyncRead + Unpin,
    T: Message + Default,
{
    let kind = reader.read_u8().await.map_err(io)?;
    match kind {
        END => Ok(None),
        MESSAGE => {
            let len = reader.read_u32().await.map_err(io)? as usize;
            if len > limit {
                return Err(Status::resource_exhausted(
                    "node message exceeds input budget",
                ));
            }
            let mut bytes = vec![0; len];
            reader.read_exact(&mut bytes).await.map_err(io)?;
            T::decode(bytes.as_slice())
                .map(Some)
                .map_err(|_| Status::invalid_argument("invalid protobuf message"))
        }
        STATUS => Err(read_status(reader).await?),
        _ => Err(Status::data_loss("unknown node message kind")),
    }
}

pub(crate) fn io(_: std::io::Error) -> Status {
    Status::unavailable("node stream interrupted")
}

pub(crate) async fn accept(writer: &mut (impl AsyncWrite + Unpin)) -> Result<(), Status> {
    writer.write_u8(ACCEPTED).await.map_err(io)?;
    writer.flush().await.map_err(io)
}
pub(crate) async fn accepted(reader: &mut (impl AsyncRead + Unpin)) -> Result<(), Status> {
    match reader.read_u8().await.map_err(io)? {
        ACCEPTED => Ok(()),
        STATUS => Err(read_status(reader).await?),
        _ => Err(Status::data_loss("missing node stream acceptance")),
    }
}
async fn read_status(reader: &mut (impl AsyncRead + Unpin)) -> Result<Status, Status> {
    let len = usize::from(reader.read_u16().await.map_err(io)?);
    if len > ERROR_LIMIT {
        return Err(Status::data_loss("invalid node error"));
    }
    let mut bytes = vec![0; len];
    reader.read_exact(&mut bytes).await.map_err(io)?;
    let failure = crate::rpc::wire::NodeFailure::decode(bytes.as_slice())
        .map_err(|_| Status::data_loss("invalid node error"))?;
    if !(1..=16).contains(&failure.code) {
        return Err(Status::data_loss("invalid node error code"));
    }
    let mut error = Status::new(Code::from_i32(failure.code as i32), failure.message);
    if let Some(code) = failure.service_code {
        if code.len() > 128 {
            return Err(Status::data_loss("invalid service error code"));
        }
        error.metadata_mut().insert(
            "mokyu-s3-code",
            code.parse()
                .map_err(|_| Status::data_loss("invalid service error code"))?,
        );
    }
    if let Some(reason) = failure.retry_reason {
        if reason.len() > 64 {
            return Err(Status::data_loss("invalid node retry reason"));
        }
        error.metadata_mut().insert(
            "mokyu-retryable",
            reason
                .parse()
                .map_err(|_| Status::data_loss("invalid node retry reason"))?,
        );
    }
    if let Some(after) = failure.retry_after_seconds {
        error
            .metadata_mut()
            .insert("retry-after", after.to_string().parse().unwrap());
    }
    Ok(error)
}
