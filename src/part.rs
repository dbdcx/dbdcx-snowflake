//! Reads a part of a result while it arrives: its batches are decoded from the pieces of the response, so a download
//! needs memory for a batch and not for the part.

use std::io::Write;

use dbdcx::Error;
use dbdcx::arrow_array::RecordBatch;
use dbdcx::arrow_buffer::Buffer;
use dbdcx::arrow_ipc::reader::StreamDecoder;
use dbdcx::arrow_schema::ArrowError;
use dbdcx::runtime::http::ResponseStream;
use flate2::write::GzDecoder;

/// Compressed bytes that are decompressed at once. They become at most about 1000 times as many.
const COMPRESSED_BYTES: usize = 1024;
/// The first byte of a gzip file. An Arrow stream begins with 0xff
const GZIP: u8 = 0x1f;

pub struct PartReader {
    /// Bytes of the Arrow stream that are not decoded yet
    stream: Buffer,
    decoder: StreamDecoder,
    download: Option<Download>,
}

struct Download {
    response: ResponseStream,
    /// The last piece of the response and how much of it is used
    piece: Vec<u8>,
    used: usize,
    encoding: Encoding,
}

enum Encoding {
    /// Nothing arrived yet
    Unknown,
    Plain,
    Gzip(Box<GzDecoder<Vec<u8>>>),
}

fn invalid(error: impl Into<ArrowError>) -> Error {
    Error::new(format!("a part is not an Arrow stream: {}", error.into()))
}

impl PartReader {
    /// Reads the batches of an Arrow stream, which begins with `stream` and goes on with the response.
    pub fn new(stream: Buffer, response: Option<ResponseStream>) -> Self {
        Self {
            stream,
            decoder: StreamDecoder::new(),
            download: response.map(|response| Download {
                response,
                piece: vec![],
                used: 0,
                encoding: Encoding::Unknown,
            }),
        }
    }

    /// The next batch; None at the end of the part.
    pub async fn next_batch(&mut self) -> Result<Option<RecordBatch>, Error> {
        loop {
            while !self.stream.is_empty() {
                if let Some(batch) = self.decoder.decode(&mut self.stream).map_err(invalid)? {
                    return Ok(Some(batch));
                }
            }
            let next = match &mut self.download {
                Some(download) => download.next().await?,
                None => None,
            };
            let Some(bytes) = next else {
                self.decoder.finish().map_err(invalid)?;
                return Ok(None);
            };
            self.stream = bytes.into();
        }
    }
}

impl Download {
    /// The next bytes of the Arrow stream, possibly none; None at its end.
    async fn next(&mut self) -> Result<Option<Vec<u8>>, Error> {
        if self.used == self.piece.len() {
            let Some(piece) = self.response.next().await? else {
                // The decoder keeps some bytes until its end
                let Encoding::Gzip(mut decoder) = std::mem::replace(&mut self.encoding, Encoding::Plain) else {
                    return Ok(None);
                };
                decoder.try_finish().map_err(invalid)?;
                return Ok(Some(std::mem::take(decoder.get_mut())));
            };
            (self.piece, self.used) = (piece, 0);
        }
        // Whether the host decoded the response depends on the host, browsers always do
        if let (Encoding::Unknown, Some(first)) = (&self.encoding, self.piece.first()) {
            self.encoding = match *first {
                GZIP => Encoding::Gzip(Box::new(GzDecoder::new(Vec::new()))),
                _ => Encoding::Plain,
            };
        }
        let Encoding::Gzip(decoder) = &mut self.encoding else {
            self.used = 0;
            return Ok(Some(std::mem::take(&mut self.piece)));
        };
        let end = self.piece.len().min(self.used + COMPRESSED_BYTES);
        decoder.write_all(&self.piece[self.used..end]).map_err(invalid)?;
        self.used = end;
        Ok(Some(std::mem::take(decoder.get_mut())))
    }
}
