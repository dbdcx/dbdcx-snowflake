//! The protocol of the Snowflake drivers: a login returns a session, queries of the session return their result as Arrow.
//!
//! Snowflake does not document it. This client follows https://github.com/snowflakedb/gosnowflake, version 2.4.0
//! (`auth.go`, `restful.go`, `chunk_downloader.go`).

use std::collections::BTreeMap;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use dbdcx::Error;
use dbdcx::arrow_buffer::Buffer;
use dbdcx::functions::{HostContext, Metadata};
use dbdcx::runtime::http::{Request, Response};
use dbdcx::runtime::logging::Level;
use serde::{Deserialize, Serialize};
use serde_json::json;
use serde_json::value::RawValue;
use uuid::Uuid;

use crate::log;
use crate::part::PartReader;
use crate::types::Column;

/// The driver that the login names. Snowflake chooses the format of results by it, and only known drivers get Arrow.
/// `APPLICATION` and the user agent say what this client is.
const CLIENT: (&str, &str) = ("Go", "2.4.0");
const APPLICATION: &str = "dbdcx_snowflake";
pub(crate) const USER_AGENT: &str = "dbdcx-snowflake/0.1.0";
/// The most MB of a chunk before its compression, the smallest value that Snowflake allows (default 160). Hosts may
/// limit the size of responses.
const CHUNK_MB: u32 = 16;
/// The bytes of an unexpected response that the log gets
const LOGGED_BODY: usize = 1024;
/// The query still runs, ask `getResultUrl`
const IN_PROGRESS: [&str; 2] = ["333333", "333334"];
const STATEMENT_TYPE_SELECT: i64 = 0x1000;

/// The account, the login and the context of sessions, from the arguments of the call.
pub struct Connection {
    pub(crate) url: String,
    user: String,
    /// A programmatic access token of the user
    pub(crate) token: String,
    /// The parameters of the login with the warehouse, database, schema and role
    pub(crate) context: Vec<(&'static str, String)>,
}

/// The token of a session, good for about an hour.
#[derive(Deserialize)]
struct Session {
    token: String,
}

/// What every response contains. The data depends on the outcome.
#[derive(Deserialize)]
struct Envelope<'a> {
    #[serde(borrow)]
    data: Option<&'a RawValue>,
    code: Option<String>,
    message: Option<String>,
    #[serde(default)]
    success: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct InProgress {
    get_result_url: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct QueryRequest<'a> {
    sql_text: &'a str,
    async_exec: bool,
    sequence_id: u64,
    is_internal: bool,
    describe_only: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct QueryData {
    rowtype: Vec<Column>,
    statement_type_id: Option<i64>,
    query_result_format: Option<String>,
    total: Option<u64>,
    rowset_base64: Option<String>,
    chunks: Option<Vec<Chunk>>,
    chunk_headers: Option<BTreeMap<String, String>>,
    qrmk: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Chunk {
    url: String,
    row_count: u64,
}

/// The result of a query: its first rows, and the rest in chunks on the storage of the cloud.
pub struct QueryResult {
    pub columns: Vec<Column>,
    /// The rows of every part
    pub part_rows: Vec<u64>,
    /// Part 0, an Arrow stream
    first: Buffer,
    /// The parts after it
    chunks: Vec<Chunk>,
    chunk_headers: Vec<(String, String)>,
}

impl Connection {
    /// From the arguments after the SQL: account_url, user and token, then warehouse, database, schema and role.
    pub fn new(metadata: &Metadata) -> Result<Self, Error> {
        let count = metadata.root().arguments().map_or(0, |arguments| arguments.len());
        if count > 8 {
            return Err(Error::new(
                "query has the arguments sql, account_url, user, token, warehouse, database, schema and role",
            ));
        }
        // None for an argument that the call left out, NULL or empty
        let argument = |position: usize| match position < count {
            true => Ok(metadata
                .optional_string_argument(position)?
                .filter(|value| !value.is_empty())),
            false => Ok::<_, Error>(None),
        };
        let url = argument(1)?.ok_or("query needs account_url, e.g. https://myorg-myaccount.snowflakecomputing.com")?;
        let user = argument(2)?.ok_or("query needs user")?;
        let token = argument(3)?.ok_or("query needs token, a programmatic access token of the user")?;
        let mut context = Vec::new();
        for (position, parameter) in (4..).zip(["warehouse", "databaseName", "schemaName", "roleName"]) {
            context.extend(argument(position)?.map(|value| (parameter, value)));
        }
        Ok(Self {
            url: url.trim_end_matches('/').to_owned(),
            user,
            token,
            context,
        })
    }

    /// Describe a query with the connector protocol or a zero-row SQL API statement.
    pub async fn describe<const JSONV2: bool>(&self, sql: &str, cx: &HostContext) -> Result<Vec<Column>, Error> {
        if JSONV2 {
            return self.describe_json(sql, cx).await;
        }
        let data = self.execute(sql, true, cx).await?;
        if data.statement_type_id != Some(STATEMENT_TYPE_SELECT) {
            return Err(Error::new("only SELECT statements can be queried"));
        }
        Ok(data.rowtype)
    }

    /// Runs a query to its end.
    pub async fn query(&self, sql: &str, cx: &HostContext) -> Result<QueryResult, Error> {
        let data = self.execute(sql, false, cx).await?;
        if data.query_result_format.as_deref() != Some("arrow") {
            return Err(Error::new("Snowflake did not return the result as Arrow"));
        }
        let first = BASE64_STANDARD
            .decode(data.rowset_base64.unwrap_or_default())
            .map_err(|e| Error::new(format!("the first rows are not Base64: {e}")))?;
        let chunks = data.chunks.unwrap_or_default();
        let chunk_rows = chunks.iter().map(|chunk| chunk.row_count);
        let first_rows = data
            .total
            .and_then(|total| total.checked_sub(chunk_rows.clone().sum()))
            .ok_or("the chunks have more rows than the result")?;
        let mut chunk_headers: Vec<_> = data.chunk_headers.unwrap_or_default().into_iter().collect();
        if let (true, Some(key)) = (chunk_headers.is_empty(), data.qrmk) {
            let header = |name: &str, value: String| (format!("x-amz-server-side-encryption-customer-{name}"), value);
            chunk_headers = vec![header("algorithm", "AES256".into()), header("key", key)];
        }
        Ok(QueryResult {
            columns: data.rowtype,
            part_rows: std::iter::once(first_rows).chain(chunk_rows).collect(),
            first: first.into(),
            chunks,
            chunk_headers,
        })
    }

    /// Runs a statement, or only describes it, in a session of its own.
    async fn execute(&self, sql: &str, describe_only: bool, cx: &HostContext) -> Result<QueryData, Error> {
        let session = self.login(cx).await?;
        let data = self.execute_in(&session, sql, describe_only, cx).await;
        // Chunks are downloaded without the session. If closing fails, Snowflake ends the session later
        match cx
            .http(self.post("/session", &[("delete", "true")], Some(&session)))
            .await
        {
            Ok(response) if response.status == 200 => {}
            Ok(response) => log(Level::Warning, "session-not-closed", json!({"status": response.status})),
            Err(error) => log(Level::Warning, "session-not-closed", json!({"error": error.0})),
        }
        data
    }

    async fn login(&self, cx: &HostContext) -> Result<Session, Error> {
        let context: Vec<_> = self
            .context
            .iter()
            .map(|(name, value)| (*name, value.as_str()))
            .collect();
        let mut request = self.post("/session/v1/login-request", &context, None);
        let host = self.url.split_once("://").map_or(self.url.as_str(), |(_, host)| host);
        let (client, version) = CLIENT;
        let body = json!({"data": {
            "CLIENT_APP_ID": client,
            "CLIENT_APP_VERSION": version,
            "CLIENT_ENVIRONMENT": {"APPLICATION": APPLICATION},
            "ACCOUNT_NAME": host.split(['.', ':', '/']).next(),
            "AUTHENTICATOR": "PROGRAMMATIC_ACCESS_TOKEN",
            "LOGIN_NAME": self.user,
            "TOKEN": self.token,
            "SESSION_PARAMETERS": {"CLIENT_RESULT_CHUNK_SIZE": CHUNK_MB},
        }});
        request.body = body.to_string().into_bytes();
        let response = cx.http(request).await?;
        data(&response, &envelope(&response)?)
    }

    async fn execute_in(
        &self,
        session: &Session,
        sql: &str,
        describe_only: bool,
        cx: &HostContext,
    ) -> Result<QueryData, Error> {
        let body = QueryRequest {
            sql_text: sql,
            async_exec: false,
            sequence_id: 1,
            is_internal: false,
            describe_only,
        };
        let mut request = self.post("/queries/v1/query-request", &[], Some(session));
        request.body = serde_json::to_vec(&body).map_err(|e| Error::new(e.to_string()))?;
        loop {
            let response = cx.http(request).await?;
            let envelope = envelope(&response)?;
            if !envelope.code.as_deref().is_some_and(|code| IN_PROGRESS.contains(&code)) {
                return data(&response, &envelope);
            }
            // Snowflake holds the request until the query is done or some time passed, so the driver does not wait
            // between requests either
            log(Level::Trace, "query-in-progress", json!({"code": envelope.code}));
            let in_progress: InProgress = parse(envelope.data)?;
            request = self.request(
                "GET",
                format!("{}{}", self.url, in_progress.get_result_url),
                Some(session),
            );
        }
    }

    fn post(&self, path: &str, parameters: &[(&str, &str)], session: Option<&Session>) -> Request {
        let mut url = format!(
            "{}{path}?requestId={}&request_guid={}",
            self.url,
            Uuid::new_v4(),
            Uuid::new_v4()
        );
        for (name, value) in parameters {
            url.push_str(&format!("&{name}={}", percent_encode(value)));
        }
        self.request("POST", url, session)
    }

    fn request(&self, method: &str, url: String, session: Option<&Session>) -> Request {
        let mut request = Request::get(url);
        request.method = method.into();
        request.headers = vec![
            ("Accept".into(), "application/snowflake".into()),
            ("Content-Type".into(), "application/json".into()),
            ("User-Agent".into(), USER_AGENT.into()),
        ];
        if let Some(Session { token }) = session {
            let authorization = format!("Snowflake Token=\"{token}\"");
            request.headers.push(("Authorization".into(), authorization));
        }
        request
    }
}

/// Where the rows of a part are. It goes to the worker that reads them.
#[derive(Deserialize, Serialize)]
pub enum Source {
    /// An Arrow stream from the response of the query
    Inline(Vec<u8>),
    /// A signed URL on the storage of the cloud
    Url(String),
}

/// A part of a result: its number, where it is, and its rows.
pub type Part = (u32, Source, u64);
/// The headers that the URLs of a result need.
pub type ChunkHeaders = Vec<(String, String)>;

impl QueryResult {
    /// The parts that have rows, and the headers for their URLs.
    pub fn into_parts(self) -> (Vec<Part>, ChunkHeaders) {
        let first = Source::Inline(self.first.to_vec());
        let chunks = self.chunks.into_iter().map(|chunk| Source::Url(chunk.url));
        let sources = (0..).zip(std::iter::once(first).chain(chunks));
        let parts = sources.zip(self.part_rows);
        let parts = parts.filter(|(_, rows)| *rows > 0);
        (
            parts.map(|((part, source), rows)| (part, source, rows)).collect(),
            self.chunk_headers,
        )
    }
}

/// A part whose rows are here, or whose download began: the id of its request, which a worker takes over.
#[derive(Deserialize, Serialize)]
pub enum Begun {
    Inline(Vec<u8>),
    Download(u32),
}

impl Source {
    /// Starts the download of a part if it is not here, and returns when its response begins. The rest of it arrives
    /// while a worker reads it.
    pub async fn begin(self, part: u32, headers: &ChunkHeaders, cx: &HostContext) -> Result<Begun, Error> {
        let url = match self {
            Self::Inline(stream) => return Ok(Begun::Inline(stream)),
            Self::Url(url) => url,
        };
        // The URL is signed: no credentials of the session, only the headers that came with it
        let mut request = Request::get(url);
        request.headers.clone_from(headers);
        request.headers.push(("Accept-Encoding".into(), "gzip".into()));
        let response = cx.http_stream(request).await?;
        if response.status != 200 {
            let status = response.status;
            return Err(Error::new(format!("downloading part {part} failed with HTTP {status}")));
        }
        Ok(Begun::Download(response.hand_over()))
    }
}

impl Begun {
    /// Reads the part, also while it arrives.
    pub async fn open(self, cx: &HostContext) -> Result<PartReader, Error> {
        Ok(match self {
            Self::Inline(stream) => PartReader::new(stream.into(), None),
            Self::Download(request) => PartReader::new(Buffer::default(), Some(cx.adopt_response(request).await?)),
        })
    }
}

fn percent_encode(value: &str) -> String {
    let encode = |byte: u8| match byte {
        b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => char::from(byte).to_string(),
        _ => format!("%{byte:02X}"),
    };
    value.bytes().map(encode).collect()
}

fn envelope(response: &Response) -> Result<Envelope<'_>, Error> {
    serde_json::from_slice(&response.body).map_err(|_| {
        // The body is for those who run the host, e.g. the page of a proxy, not for users
        let body = &response.body[..response.body.len().min(LOGGED_BODY)];
        let body = String::from_utf8_lossy(body);
        log(
            Level::Error,
            "unexpected-response",
            json!({"status": response.status, "body": body}),
        );
        Error::new(format!(
            "unexpected response of Snowflake with HTTP {}",
            response.status
        ))
    })
}

/// The data of a successful response, or the error that Snowflake describes in it.
fn data<'a, T: Deserialize<'a>>(response: &Response, envelope: &Envelope<'a>) -> Result<T, Error> {
    if response.status == 200 && envelope.success {
        return parse(envelope.data);
    }
    let code = envelope.code.as_deref().unwrap_or("without a code");
    let message = envelope.message.as_deref().unwrap_or("no message");
    Err(Error::new(format!("Snowflake error {code}: {message}")))
}

fn parse<'a, T: Deserialize<'a>>(data: Option<&'a RawValue>) -> Result<T, Error> {
    let data = data.ok_or("a response of Snowflake has no data")?;
    serde_json::from_str(data.get()).map_err(|e| Error::new(format!("unexpected response of Snowflake: {e}")))
}
