//! Go `GOCACHEPROG` JSON-lines wire protocol framing.

use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(crate) struct Request {
    #[serde(rename = "ID")]
    pub(crate) id: i64,
    pub(crate) command: String,
    #[serde(rename = "ActionID", default, deserialize_with = "deserialize_bytes")]
    pub(crate) action_id: Vec<u8>,
    #[serde(rename = "OutputID", default, deserialize_with = "deserialize_bytes")]
    pub(crate) output_id: Vec<u8>,
    #[serde(default)]
    pub(crate) body_size: u64,
}

#[derive(Debug, Default, Serialize)]
#[serde(rename_all = "PascalCase")]
pub(crate) struct Response {
    #[serde(rename = "ID")]
    pub(crate) id: i64,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub(crate) err: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) known_commands: Vec<String>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub(crate) miss: bool,
    #[serde(
        rename = "OutputID",
        skip_serializing_if = "Vec::is_empty",
        serialize_with = "serialize_bytes"
    )]
    pub(crate) output_id: Vec<u8>,
    #[serde(skip_serializing_if = "is_zero")]
    pub(crate) size: u64,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub(crate) disk_path: String,
}

pub(crate) enum ProtocolMessage {
    Request {
        request: Request,
        encoded_body: Vec<u8>,
    },
    Invalid(String),
}

pub(crate) struct ProtocolReader<R> {
    reader: R,
    line: Vec<u8>,
    pending_put: Option<Request>,
}

impl<R> ProtocolReader<R>
where
    R: AsyncBufRead + Unpin,
{
    pub(crate) fn new(reader: R) -> Self {
        Self {
            reader,
            line: Vec::new(),
            pending_put: None,
        }
    }

    pub(crate) async fn next_message(&mut self) -> anyhow::Result<Option<ProtocolMessage>> {
        loop {
            if self.pending_put.is_some() {
                anyhow::ensure!(
                    read_protocol_line(&mut self.reader, &mut self.line).await?,
                    "cacheprog put body is missing"
                );
                let request = self.pending_put.take().expect("pending put was checked");
                return Ok(Some(ProtocolMessage::Request {
                    request,
                    encoded_body: std::mem::take(&mut self.line),
                }));
            }

            if !read_protocol_line(&mut self.reader, &mut self.line).await? {
                return Ok(None);
            }
            let request: Request = match serde_json::from_slice(&self.line) {
                Ok(request) => request,
                Err(error) => {
                    self.line.clear();
                    return Ok(Some(ProtocolMessage::Invalid(error.to_string())));
                }
            };
            self.line.clear();
            if request.command == "put" && request.body_size > 0 {
                self.pending_put = Some(request);
                continue;
            }
            return Ok(Some(ProtocolMessage::Request {
                request,
                encoded_body: Vec::new(),
            }));
        }
    }
}

pub(crate) async fn read_protocol_line(
    reader: &mut (impl AsyncBufRead + Unpin),
    line: &mut Vec<u8>,
) -> anyhow::Result<bool> {
    loop {
        // `run_with_io` may cancel this future when an in-flight response completes.
        // `read_until` preserves bytes appended before cancellation, so resume by
        // appending to `line` rather than clearing the partial protocol message.
        let existing = line.len();
        let read = reader.read_until(b'\n', line).await?;
        if read == 0 && existing == 0 {
            return Ok(false);
        }
        if !line.iter().all(u8::is_ascii_whitespace) {
            return Ok(true);
        }
        line.clear();
    }
}

pub(crate) async fn write_response(
    writer: &mut (impl AsyncWrite + Unpin),
    response: &Response,
) -> anyhow::Result<()> {
    writer.write_all(&serde_json::to_vec(response)?).await?;
    writer.write_all(b"\n").await?;
    writer.flush().await?;
    Ok(())
}

fn deserialize_bytes<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<u8>, D::Error> {
    let value = String::deserialize(deserializer)?;
    STANDARD.decode(value).map_err(serde::de::Error::custom)
}

fn serialize_bytes<S: serde::Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&STANDARD.encode(bytes))
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}
