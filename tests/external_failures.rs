//! External-table import/export failure paths against the mock backend.
//!
//! The appliance drives these transfers with `l` (import), `u`/`U` (export)
//! messages in the middle of a statement. Failures on the client side (denied
//! or missing files, a reader that errors mid-stream) must be reported to the
//! server as a transfer error and leave the session synchronized; malformed
//! requests (hostile lengths) must fail with a protocol error and retire the
//! session. Nothing may be written outside the permitted directory.

mod support;

use nz_rust::{ExternalFilePolicy, NzConnection, NzConnectionConfig, NzError};
use std::io::Read;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use support::*;
use tokio::io::{AsyncRead, ReadBuf};

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// What the client sent for one transfer.
#[derive(Debug, Default, Clone, PartialEq)]
struct Transfer {
    /// Import: data chunks. Export: unused.
    chunks: Vec<Vec<u8>>,
    /// Import: final status word (3 = done, 2 = error). Export: the start
    /// status (0 = accepted, 1 = refused).
    status: Option<i32>,
}

type Log = Arc<Mutex<Vec<Transfer>>>;

fn temp_path(tag: &str) -> std::path::PathBuf {
    let sequence = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "nz_rust_ext_{tag}_{}_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        sequence
    ))
}

fn escape_sql_literal(value: &str) -> String {
    value.replace('\'', "''")
}

fn import_sql(name: &str) -> String {
    format!(
        "INSERT INTO TARGET SELECT * FROM EXTERNAL '{}' USING (REMOTESOURCE 'rust')",
        escape_sql_literal(name)
    )
}

fn export_sql(path: &str, extra: &str) -> String {
    let extra = if extra.is_empty() {
        String::new()
    } else {
        format!(" {extra}")
    };
    format!(
        "CREATE EXTERNAL TABLE '{}' USING (REMOTESOURCE 'rust'{extra}) AS SELECT 1",
        escape_sql_literal(path)
    )
}

fn extract_external_literal(sql: &str, prefix: &str) -> Option<String> {
    let rest = sql.strip_prefix(prefix)?;
    let mut out = String::new();
    let mut chars = rest.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\'' {
            if chars.peek() == Some(&'\'') {
                out.push('\'');
                chars.next();
            } else {
                return Some(out);
            }
        } else {
            out.push(ch);
        }
    }
    None
}

fn read_i32(session: &mut Session) -> i32 {
    let mut word = [0u8; 4];
    session.stream.read_exact(&mut word).unwrap();
    i32::from_be_bytes(word)
}

fn try_read_i32(session: &mut Session) -> Option<i32> {
    let mut word = [0u8; 4];
    if session.stream.read_exact(&mut word).is_err() {
        return None;
    }
    Some(i32::from_be_bytes(word))
}

fn error_response() -> Vec<u8> {
    let mut wire = error("58030", "external table transfer failed");
    wire.extend(ready());
    wire
}

fn import_request(name: &[u8], buffer_size: i32, session: &mut Session) -> Option<Transfer> {
    let mut frame = vec![b'l'];
    frame.extend_from_slice(&[0; 8]);
    frame.extend_from_slice(name);
    if name.len() <= 4096 {
        frame.push(0);
        frame.extend_from_slice(&1i32.to_be_bytes());
    }
    session.send(&frame).unwrap();
    if name.len() > 4096 {
        return None;
    }
    let version = try_read_i32(session)?;
    assert_eq!(version, 1, "client protocol version");
    session.send(&0i32.to_be_bytes()).unwrap();
    session.send(&buffer_size.to_be_bytes()).unwrap();
    if !(0..=10_000_000).contains(&buffer_size) {
        return None;
    }
    let mut transfer = Transfer::default();
    loop {
        let status = try_read_i32(session)?;
        match status {
            1 => {
                let size = read_i32(session) as usize;
                let mut chunk = vec![0; size];
                session.stream.read_exact(&mut chunk).unwrap();
                transfer.chunks.push(chunk);
            }
            2 | 3 => {
                transfer.status = Some(status);
                return Some(transfer);
            }
            other => panic!("unexpected import status {other}"),
        }
    }
}

fn export_start(path: &str, session: &mut Session) -> Transfer {
    let mut start = vec![b'u'];
    start.extend_from_slice(&[0; 4 + 10 + 16]);
    start.extend_from_slice(&((path.len() + 1) as i32).to_be_bytes());
    start.extend_from_slice(path.as_bytes());
    start.push(0);
    session.send(&start).unwrap();
    Transfer {
        chunks: Vec::new(),
        status: try_read_i32(session),
    }
}

fn export_data(chunks: &[&[u8]], tail: i32) -> Vec<u8> {
    let mut data = vec![b'U'];
    data.extend_from_slice(&[0; 8]);
    for chunk in chunks {
        data.extend_from_slice(&1i32.to_be_bytes());
        data.extend_from_slice(&(chunk.len() as i32).to_be_bytes());
        data.extend_from_slice(chunk);
    }
    data.extend_from_slice(&tail.to_be_bytes());
    data
}

fn start_server(log: Log) -> MockServer {
    MockServer::start(HandshakeScript::default(), move |session| {
        while let Some(sql) = session.read_query() {
            let response = if let Some(name) =
                extract_external_literal(&sql, "INSERT INTO TARGET SELECT * FROM EXTERNAL '")
            {
                if name == "empty-target" {
                    let mut frame = vec![b'l'];
                    frame.extend_from_slice(&[0; 9]);
                    session.send(&frame).unwrap();
                    return;
                }
                if name == "longname-target" {
                    let _ = import_request(&vec![b'a'; 5_000], 8192, session);
                    return;
                }
                if let Some(size) = name.strip_prefix("buffer://") {
                    let _ = import_request(name.as_bytes(), size.parse().unwrap(), session);
                    return;
                }
                match import_request(name.as_bytes(), 8192, session) {
                    Some(transfer) => {
                        let failed = transfer.status == Some(2);
                        log.lock().unwrap().push(transfer);
                        if failed {
                            error_response()
                        } else {
                            simple_command("INSERT 0 3")
                        }
                    }
                    None => return,
                }
            } else if let Some(path) = extract_external_literal(&sql, "CREATE EXTERNAL TABLE '") {
                if sql.contains("BADCHUNK") {
                    let transfer = export_start(&path, session);
                    log.lock().unwrap().push(transfer);
                    session.send(&export_data(&[], 0)[..9]).unwrap();
                    session.send(&1i32.to_be_bytes()).unwrap();
                    session.send(&2_000_000_000i32.to_be_bytes()).unwrap();
                    return;
                }
                if sql.contains("ABORT_AFTER_CHUNK") {
                    let transfer = export_start(&path, session);
                    log.lock().unwrap().push(transfer);
                    // Server-side abort: chunk, then status 2 with message and object.
                    let mut data = export_data(&[b"partial\n"], 2);
                    data.extend_from_slice(&5u16.to_be_bytes());
                    data.extend_from_slice(b"abort");
                    data.extend_from_slice(&6u16.to_be_bytes());
                    data.extend_from_slice(b"TARGET");
                    session.send(&data).unwrap();
                    error_response()
                } else {
                    let transfer = export_start(&path, session);
                    let accepted = transfer.status == Some(0);
                    log.lock().unwrap().push(transfer);
                    if accepted {
                        if !sql.contains("NEVER_FILL") {
                            session
                                .send(&export_data(&[b"1|alpha\n", b"2|beta\n"], 3))
                                .unwrap();
                        }
                        simple_command("CREATE EXTERNAL TABLE")
                    } else {
                        error_response()
                    }
                }
            } else {
                select_one()
            };
            if session.send(&response).is_err() {
                return;
            }
        }
    })
}

fn config(server: &MockServer, policy: ExternalFilePolicy) -> NzConnectionConfig {
    NzConnectionConfig {
        external_files: policy,
        command_timeout: 20,
        ..server.config()
    }
}

async fn assert_reusable(client: &nz_rust::Client, server: &MockServer) {
    let rows = tokio::time::timeout(Duration::from_secs(10), client.query("SELECT ok", &[]))
        .await
        .expect("session hung after failed transfer")
        .expect("session unusable after failed transfer");
    assert_eq!(rows.len(), 1);
    assert!(!client.is_closed());
    assert_eq!(server.accepted(), 1, "session was replaced");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refused_imports_report_a_transfer_error_and_keep_the_session() {
    let missing = temp_path("missing");
    let outside = tempdir();
    let log: Log = Arc::default();
    let server = start_server(log.clone());
    for (label, policy, name) in [
        (
            "disabled policy",
            ExternalFilePolicy::Disabled,
            "/etc/hostname".to_string(),
        ),
        (
            "missing file",
            ExternalFilePolicy::Unrestricted,
            missing.to_string_lossy().into_owned(),
        ),
        (
            "directory traversal",
            ExternalFilePolicy::Directory(outside.join("allowed")),
            outside.join("secret.txt").to_string_lossy().into_owned(),
        ),
    ] {
        let client = nz_rust::Client::connect(&config(&server, policy))
            .await
            .unwrap();
        let before = log.lock().unwrap().len();
        let result = client.query(&import_sql(&name), &[]).await;
        assert!(
            matches!(result, Err(NzError::Database(_))),
            "{label}: {result:?}"
        );
        let transfers = log.lock().unwrap().clone();
        assert_eq!(
            transfers[before],
            Transfer {
                chunks: vec![],
                status: Some(2)
            },
            "{label}: client must report a transfer error and send no data"
        );
        assert!(!client.is_closed(), "{label}");
        let rows = client.query("SELECT ok", &[]).await.unwrap();
        assert_eq!(rows.len(), 1, "{label}");
        client.close().await.unwrap();
    }
    server.assert_no_handler_panics();
}

/// An `AsyncRead` that yields `data`, then fails.
struct FailingReader {
    data: Vec<u8>,
    sent: bool,
}

impl AsyncRead for FailingReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.sent {
            return Poll::Ready(Err(std::io::Error::other("disk on fire")));
        }
        self.sent = true;
        buf.put_slice(&self.data);
        Poll::Ready(Ok(()))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn import_reader_failing_mid_stream_aborts_the_transfer_cleanly() {
    let log: Log = Arc::default();
    let server = start_server(log.clone());
    let client = nz_rust::Client::connect(&config(&server, ExternalFilePolicy::Disabled))
        .await
        .unwrap();
    let result = client
        .query_with_import_reader(
            &import_sql("virtual-id"),
            &[],
            "virtual-id",
            FailingReader {
                data: b"1|alpha\n2|beta\n".to_vec(),
                sent: false,
            },
        )
        .await;
    assert!(matches!(result, Err(NzError::Database(_))), "{result:?}");
    let transfers = log.lock().unwrap().clone();
    assert_eq!(transfers.len(), 1);
    assert_eq!(transfers[0].chunks.concat(), b"1|alpha\n2|beta\n");
    assert_eq!(
        transfers[0].status,
        Some(2),
        "reader error must abort the import"
    );
    assert_reusable(&client, &server).await;

    // A reader that succeeds completes with status 3 and the full payload.
    let result = client
        .query_with_import_reader(
            &import_sql("virtual-ok"),
            &[],
            "virtual-ok",
            std::io::Cursor::new(b"3|gamma\n".to_vec()),
        )
        .await
        .unwrap();
    assert_eq!(result.rows_affected, 3);
    let transfers = log.lock().unwrap().clone();
    assert_eq!(transfers[1].chunks.concat(), b"3|gamma\n");
    assert_eq!(transfers[1].status, Some(3));
    client.close().await.unwrap();
    server.assert_no_handler_panics();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn malformed_import_requests_fail_with_protocol_errors_and_retire_the_session() {
    let log: Log = Arc::default();
    let server = start_server(log);
    for (label, sql) in [
        ("negative buffer size", import_sql("buffer://-1")),
        (
            "buffer size above the protocol limit",
            import_sql(&format!(
                "buffer://{}",
                nz_rust::error::MAX_PROTOCOL_PAYLOAD + 1
            )),
        ),
        (
            "buffer size i32::MAX",
            import_sql(&format!("buffer://{}", i32::MAX)),
        ),
        (
            "unterminated 5000 byte filename",
            import_sql("longname-target"),
        ),
        ("empty filename", import_sql("empty-target")),
    ] {
        let client = nz_rust::Client::connect(&config(&server, ExternalFilePolicy::Disabled))
            .await
            .unwrap();
        let result = tokio::time::timeout(Duration::from_secs(15), client.query(&sql, &[]))
            .await
            .unwrap_or_else(|_| panic!("{label}: client hung"));
        assert!(
            matches!(result, Err(NzError::Protocol(_))),
            "{label}: {result:?}"
        );
        assert!(
            wait_until(Duration::from_secs(5), || client.is_closed()),
            "{label}: session must be retired"
        );
    }
    server.assert_no_handler_panics();
}

fn tempdir() -> std::path::PathBuf {
    let dir = temp_path("dir");
    std::fs::create_dir_all(dir.join("allowed")).unwrap();
    dir
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refused_exports_create_no_files_and_keep_the_session() {
    let root = tempdir();
    let log: Log = Arc::default();
    let server = start_server(log.clone());
    let traversal = root.join("allowed/../escaped.txt");
    let missing_dir = root.join("no_such_dir/out.txt");
    let denied = root.join("allowed/denied.txt");
    for (label, policy, path) in [
        (
            "disabled policy",
            ExternalFilePolicy::Disabled,
            denied.clone(),
        ),
        (
            "directory traversal",
            ExternalFilePolicy::Directory(root.join("allowed")),
            traversal.clone(),
        ),
        (
            "missing directory",
            ExternalFilePolicy::Unrestricted,
            missing_dir.clone(),
        ),
    ] {
        let client = nz_rust::Client::connect(&config(&server, policy))
            .await
            .unwrap();
        let before = log.lock().unwrap().len();
        let result = client
            .query(&export_sql(&path.to_string_lossy(), ""), &[])
            .await;
        assert!(
            matches!(result, Err(NzError::Database(_))),
            "{label}: {result:?}"
        );
        assert_eq!(
            log.lock().unwrap()[before].status,
            Some(1),
            "{label}: client must refuse the export"
        );
        assert_reusable_after(&client, label).await;
        client.close().await.unwrap();
    }
    assert!(!denied.exists());
    assert!(!root.join("escaped.txt").exists());
    assert!(!missing_dir.exists());
    std::fs::remove_dir_all(&root).unwrap();
    server.assert_no_handler_panics();
}

async fn assert_reusable_after(client: &nz_rust::Client, label: &str) {
    assert!(!client.is_closed(), "{label}");
    assert_eq!(
        client.query("SELECT ok", &[]).await.unwrap().len(),
        1,
        "{label}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn export_succeeds_inside_the_permitted_directory_and_survives_server_aborts() {
    let root = tempdir();
    let log: Log = Arc::default();
    let server = start_server(log.clone());
    let allowed = root.join("allowed");
    let client = nz_rust::Client::connect(&config(
        &server,
        ExternalFilePolicy::Directory(allowed.clone()),
    ))
    .await
    .unwrap();

    let out = allowed.join("ok.txt");
    client
        .query(&export_sql(&out.to_string_lossy(), ""), &[])
        .await
        .unwrap();
    assert_eq!(std::fs::read(&out).unwrap(), b"1|alpha\n2|beta\n");

    // The server aborts the export after one chunk (status 2 + message).
    let aborted = allowed.join("aborted.txt");
    let result = client
        .query(
            &export_sql(&aborted.to_string_lossy(), "ABORT_AFTER_CHUNK"),
            &[],
        )
        .await;
    assert!(matches!(result, Err(NzError::Database(_))), "{result:?}");
    assert!(
        !aborted.exists(),
        "an aborted unload must remove its created file"
    );
    assert_reusable_after(&client, "server abort").await;
    assert_eq!(server.accepted(), 1);
    client.close().await.unwrap();
    std::fs::remove_dir_all(&root).unwrap();
    server.assert_no_handler_panics();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn export_chunk_with_hostile_length_is_a_protocol_error() {
    let root = tempdir();
    let log: Log = Arc::default();
    let server = start_server(log);
    let client = nz_rust::Client::connect(&config(&server, ExternalFilePolicy::Unrestricted))
        .await
        .unwrap();
    let out = root.join("allowed/bad.txt");
    let result = tokio::time::timeout(
        Duration::from_secs(15),
        client.query(&export_sql(&out.to_string_lossy(), "BADCHUNK"), &[]),
    )
    .await
    .expect("client hung on a 2 GB export chunk");
    assert!(matches!(result, Err(NzError::Protocol(_))), "{result:?}");
    assert!(wait_until(Duration::from_secs(5), || client.is_closed()));
    assert!(
        !out.exists(),
        "a failed unload must remove its created file"
    );
    std::fs::remove_dir_all(&root).unwrap();
    server.assert_no_handler_panics();
}

fn log_frame(directory: &str, name: &str, log_type: i32, payload: &[u8]) -> Vec<u8> {
    let mut frame = vec![b'e'];
    frame.extend_from_slice(&[0; 4]); // shared backend header
    let mut dir_bytes = directory.as_bytes().to_vec();
    dir_bytes.push(0);
    frame.extend_from_slice(&(dir_bytes.len() as i32).to_be_bytes());
    frame.extend_from_slice(&dir_bytes);
    frame.extend_from_slice(name.as_bytes());
    frame.push(0);
    frame.extend_from_slice(&log_type.to_be_bytes());
    frame.extend_from_slice(&(payload.len() as i32).to_be_bytes());
    frame.extend_from_slice(payload);
    frame.extend_from_slice(&0i32.to_be_bytes());
    frame
}

fn unload_start_frame(path: &str) -> Vec<u8> {
    let mut frame = vec![b'u'];
    frame.extend_from_slice(&[0; 4 + 10 + 16]);
    frame.extend_from_slice(&((path.len() + 1) as i32).to_be_bytes());
    frame.extend_from_slice(path.as_bytes());
    frame.push(0);
    frame
}

fn import_frame_without_handshake(path: &str) -> Vec<u8> {
    let mut frame = vec![b'l'];
    frame.extend_from_slice(&[0; 8]);
    frame.extend_from_slice(path.as_bytes());
    frame.push(0);
    frame
}

fn read_until_eof(session: &mut Session) -> Vec<u8> {
    let _ = session
        .stream
        .set_read_timeout(Some(Duration::from_secs(3)));
    let mut received = Vec::new();
    let mut buffer = [0u8; 256];
    loop {
        match session.stream.read(&mut buffer) {
            Ok(0) => break,
            Ok(count) => received.extend_from_slice(&buffer[..count]),
            Err(_) => break,
        }
    }
    received
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_gate_refuses_unrequested_and_wrong_direction_transfers() {
    let root = tempdir();
    let file = root.join("allowed/same.dat");
    std::fs::write(&file, b"LOCAL-SECRET").unwrap();
    let file_text = file.to_string_lossy().into_owned();
    let log_request = log_frame("C:\\server\\logs", "job", 1, b"LOG");
    let cases = [
        (
            "ordinary SELECT",
            "SELECT 1".to_string(),
            import_frame_without_handshake(&file_text),
            "load source",
        ),
        (
            "ordinary SELECT log",
            "SELECT 1".to_string(),
            log_request,
            "did not name an EXTERNAL",
        ),
        (
            "unload statement asked to load",
            export_sql(&file_text, ""),
            import_frame_without_handshake(&file_text),
            "as a load source",
        ),
        (
            "load statement asked to unload",
            import_sql(&file_text),
            unload_start_frame(&file_text),
            "as an unload target",
        ),
    ];
    for (label, sql, request, expected) in cases {
        let sent_by_client = Arc::new(Mutex::new(Vec::new()));
        let record = sent_by_client.clone();
        let request_for_server = request.clone();
        let sql_for_server = sql.clone();
        let server = MockServer::start(HandshakeScript::default(), move |session| {
            while let Some(query) = session.read_query() {
                if query == sql_for_server {
                    session.send(&request_for_server).unwrap();
                    let received = read_until_eof(session);
                    record.lock().unwrap().extend(received);
                } else {
                    session.send(&select_one()).unwrap();
                }
            }
        });
        let client = nz_rust::Client::connect(&config(&server, ExternalFilePolicy::Unrestricted))
            .await
            .unwrap();
        let result = client.query(&sql, &[]).await;
        let error = match result {
            Err(error) => error,
            Ok(_) => panic!("{label}: transfer was not refused"),
        };
        assert!(matches!(error, NzError::Protocol(_)), "{label}: {error:?}");
        assert!(error.to_string().contains(expected), "{label}: {error}");
        assert!(
            wait_until(Duration::from_secs(5), || client.is_closed()),
            "{label}"
        );
        assert!(
            sent_by_client.lock().unwrap().is_empty(),
            "{label}: refusal must not write a reply or file data"
        );
        assert_eq!(std::fs::read(&file).unwrap(), b"LOCAL-SECRET", "{label}");
        server.assert_no_handler_panics();
    }
    // The sync transport applies the same direction gate.
    let sql = export_sql(&file_text, "");
    let request_for_server = import_frame_without_handshake(&file_text);
    let server = MockServer::start(HandshakeScript::default(), move |session| {
        while let Some(query) = session.read_query() {
            if query == sql {
                session.send(&request_for_server).unwrap();
                let _ = read_until_eof(session);
            } else {
                session.send(&select_one()).unwrap();
            }
        }
    });
    let mut conn =
        NzConnection::connect(&config(&server, ExternalFilePolicy::Unrestricted)).unwrap();
    let error = conn.query(&export_sql(&file_text, ""), &[]).unwrap_err();
    assert!(matches!(error, NzError::Protocol(_)), "{error:?}");
    assert!(error.to_string().contains("as a load source"));
    assert!(conn.is_closed());
    assert_eq!(std::fs::read(&file).unwrap(), b"LOCAL-SECRET");
    server.assert_no_handler_panics();
    std::fs::remove_dir_all(&root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_load_and_unload_requests_are_refused() {
    let root = tempdir();
    let allowed = root.join("allowed");
    let file = allowed.join("source.dat");
    std::fs::write(&file, b"LOAD-DATA").unwrap();
    let file_text = file.to_string_lossy().into_owned();
    let sql = import_sql(&file_text);
    let log: Log = Arc::default();
    let log_for_server = log.clone();
    let file_for_server = file_text.clone();
    let sql_for_server = sql.clone();
    let server = MockServer::start(HandshakeScript::default(), move |session| {
        while let Some(query) = session.read_query() {
            if query == sql_for_server {
                if let Some(first) = import_request(file_for_server.as_bytes(), 8192, session) {
                    log_for_server.lock().unwrap().push(first);
                }
                session
                    .send(&import_frame_without_handshake(&file_for_server))
                    .unwrap();
                let _ = read_until_eof(session);
                return;
            }
            session.send(&select_one()).unwrap();
        }
    });
    let client = nz_rust::Client::connect(&config(
        &server,
        ExternalFilePolicy::Directory(allowed.clone()),
    ))
    .await
    .unwrap();
    let error = client.query(&sql, &[]).await.unwrap_err();
    assert!(matches!(error, NzError::Protocol(_)), "{error:?}");
    assert!(error
        .to_string()
        .contains("already transferred the load source"));
    assert!(wait_until(Duration::from_secs(5), || client.is_closed()));
    let transfers = log.lock().unwrap().clone();
    assert_eq!(transfers.len(), 1);
    assert_eq!(transfers[0].chunks.concat(), b"LOAD-DATA");
    assert_eq!(transfers[0].status, Some(3));
    server.assert_no_handler_panics();
    std::fs::remove_dir_all(&root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unload_opened_but_never_filled_cleans_up_and_keeps_session() {
    let root = tempdir();
    let allowed = root.join("allowed");
    let out = allowed.join("never-filled.txt");
    let log: Log = Arc::default();
    let server = start_server(log);
    let client = nz_rust::Client::connect(&config(
        &server,
        ExternalFilePolicy::Directory(allowed.clone()),
    ))
    .await
    .unwrap();
    client
        .query(&export_sql(&out.to_string_lossy(), "NEVER_FILL"), &[])
        .await
        .unwrap();
    assert!(!out.exists());
    // The handle is closed: creating and removing the same path works now.
    std::fs::write(&out, b"probe").unwrap();
    std::fs::remove_file(&out).unwrap();
    assert_eq!(client.query("SELECT ok", &[]).await.unwrap().len(), 1);
    client.close().await.unwrap();
    std::fs::remove_dir_all(&root).unwrap();
    server.assert_no_handler_panics();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn logged_files_use_declared_logdir_and_are_limited() {
    let root = tempdir();
    let allowed = root.join("allowed");
    let server_dir = tempdir();
    let source = allowed.join("source.dat");
    let server_dir_text = server_dir.to_string_lossy().into_owned();
    let source_text = source.to_string_lossy().replace('\'', "''");
    let server_dir_sql = server_dir_text.replace('\'', "''");
    let ok_sql = format!(
        "INSERT INTO TARGET SELECT * FROM EXTERNAL '{source_text}' \
         USING (REMOTESOURCE 'rust' LOGDIR '{server_dir_sql}' LOG_OK)"
    );
    let repeat_sql = format!(
        "INSERT INTO TARGET SELECT * FROM EXTERNAL '{source_text}' \
         USING (REMOTESOURCE 'rust' LOGDIR '{server_dir_sql}' LOG_REPEAT)"
    );
    let server = {
        let server_dir_text = server_dir_text.clone();
        let ok_sql = ok_sql.clone();
        let repeat_sql = repeat_sql.clone();
        MockServer::start(HandshakeScript::default(), move |session| {
            while let Some(query) = session.read_query() {
                if query == ok_sql {
                    let mut wire = log_frame(&server_dir_text, "job", 1, b"LOG");
                    wire.extend_from_slice(&simple_command("INSERT 0 1"));
                    session.send(&wire).unwrap();
                } else if query == repeat_sql {
                    session
                        .send(&log_frame(&server_dir_text, "job", 1, b"one"))
                        .unwrap();
                    session
                        .send(&log_frame(&server_dir_text, "job", 1, b"two"))
                        .unwrap();
                    return;
                } else {
                    session.send(&select_one()).unwrap();
                }
            }
        })
    };
    let client = nz_rust::Client::connect(&config(
        &server,
        ExternalFilePolicy::Directory(allowed.clone()),
    ))
    .await
    .unwrap();
    client.query(&ok_sql, &[]).await.unwrap();
    assert_eq!(std::fs::read(allowed.join("job.nzlog")).unwrap(), b"LOG");
    assert!(!server_dir.join("job.nzlog").exists());
    assert_eq!(client.query("SELECT ok", &[]).await.unwrap().len(), 1);

    std::fs::remove_file(allowed.join("job.nzlog")).unwrap();
    let error = client.query(&repeat_sql, &[]).await.unwrap_err();
    assert!(matches!(error, NzError::Protocol(_)), "{error:?}");
    assert!(error.to_string().contains("repeated the log file transfer"));
    assert!(wait_until(Duration::from_secs(5), || client.is_closed()));
    assert_eq!(std::fs::read(allowed.join("job.nzlog")).unwrap(), b"one");
    assert!(!allowed.join("job.nzlog.2").exists());
    server.assert_no_handler_panics();
    std::fs::remove_dir_all(&root).unwrap();
    std::fs::remove_dir_all(&server_dir).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn log_transfer_without_declared_logdir_is_drained_and_ignored() {
    let root = tempdir();
    let allowed = root.join("allowed");
    let server_dir = tempdir();
    let source = allowed.join("source.dat");
    let sql = format!(
        "INSERT INTO TARGET SELECT * FROM EXTERNAL '{}' USING (REMOTESOURCE 'rust')",
        source.to_string_lossy().replace('\'', "''")
    );
    let server = {
        let server_dir_text = server_dir.to_string_lossy().into_owned();
        let sql = sql.clone();
        MockServer::start(HandshakeScript::default(), move |session| {
            while let Some(query) = session.read_query() {
                if query == sql {
                    let mut wire = log_frame(&server_dir_text, "job", 1, b"LOG");
                    wire.extend_from_slice(&simple_command("INSERT 0 1"));
                    session.send(&wire).unwrap();
                } else {
                    session.send(&select_one()).unwrap();
                }
            }
        })
    };
    let client = nz_rust::Client::connect(&config(
        &server,
        ExternalFilePolicy::Directory(allowed.clone()),
    ))
    .await
    .unwrap();
    client.query(&sql, &[]).await.unwrap();
    assert!(std::fs::read_dir(&allowed).unwrap().next().is_none());
    assert!(!server_dir.join("job.nzlog").exists());
    assert_reusable(&client, &server).await;
    client.close().await.unwrap();
    std::fs::remove_dir_all(&root).unwrap();
    std::fs::remove_dir_all(&server_dir).unwrap();
    server.assert_no_handler_panics();
}

#[test]
fn log_transfer_without_declared_logdir_is_drained_and_ignored_sync() {
    let root = tempdir();
    let allowed = root.join("allowed");
    let server_dir = tempdir();
    let source = allowed.join("source.dat");
    let sql = format!(
        "INSERT INTO TARGET SELECT * FROM EXTERNAL '{}' USING (REMOTESOURCE 'rust')",
        source.to_string_lossy().replace('\'', "''")
    );
    let server = {
        let server_dir_text = server_dir.to_string_lossy().into_owned();
        let sql = sql.clone();
        MockServer::start(HandshakeScript::default(), move |session| {
            while let Some(query) = session.read_query() {
                if query == sql {
                    let mut wire = log_frame(&server_dir_text, "job", 1, b"LOG");
                    wire.extend_from_slice(&simple_command("INSERT 0 1"));
                    session.send(&wire).unwrap();
                } else {
                    session.send(&select_one()).unwrap();
                }
            }
        })
    };
    let mut conn = NzConnection::connect(&config(
        &server,
        ExternalFilePolicy::Directory(allowed.clone()),
    ))
    .unwrap();
    conn.query(&sql, &[]).unwrap();
    assert!(std::fs::read_dir(&allowed).unwrap().next().is_none());
    assert!(!server_dir.join("job.nzlog").exists());
    assert_eq!(
        conn.query("SELECT ok", &[]).unwrap().result_sets[0]
            .rows
            .len(),
        1
    );
    conn.close();
    std::fs::remove_dir_all(&root).unwrap();
    std::fs::remove_dir_all(&server_dir).unwrap();
    server.assert_no_handler_panics();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn declared_log_transfer_with_mismatched_logdir_is_refused() {
    let root = tempdir();
    let allowed = root.join("allowed");
    let declared_dir = tempdir();
    let other_dir = tempdir();
    let source = allowed.join("source.dat");
    let sql = format!(
        "INSERT INTO TARGET SELECT * FROM EXTERNAL '{}' \
         USING (REMOTESOURCE 'rust' LOGDIR '{}')",
        source.to_string_lossy().replace('\'', "''"),
        declared_dir.to_string_lossy().replace('\'', "''")
    );
    let server = {
        let other_dir_text = other_dir.to_string_lossy().into_owned();
        let sql = sql.clone();
        MockServer::start(HandshakeScript::default(), move |session| {
            while let Some(query) = session.read_query() {
                if query == sql {
                    session
                        .send(&log_frame(&other_dir_text, "job", 1, b"LOG"))
                        .unwrap();
                    return;
                }
                session.send(&select_one()).unwrap();
            }
        })
    };
    let client = nz_rust::Client::connect(&config(
        &server,
        ExternalFilePolicy::Directory(allowed.clone()),
    ))
    .await
    .unwrap();
    let error = client.query(&sql, &[]).await.unwrap_err();
    assert!(matches!(error, NzError::Protocol(_)), "{error:?}");
    assert!(error.to_string().contains("did not declare in LOGDIR"));
    assert!(wait_until(Duration::from_secs(5), || client.is_closed()));
    assert!(std::fs::read_dir(&allowed).unwrap().next().is_none());
    assert!(!other_dir.join("job.nzlog").exists());
    std::fs::remove_dir_all(&root).unwrap();
    std::fs::remove_dir_all(&declared_dir).unwrap();
    std::fs::remove_dir_all(&other_dir).unwrap();
    server.assert_no_handler_panics();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn log_files_are_suffixed_and_limited_to_three_per_statement() {
    let root = tempdir();
    let allowed = root.join("allowed");
    let server_dir = tempdir();
    let source = allowed.join("source.dat");
    std::fs::write(allowed.join("job.nzlog"), b"original").unwrap();
    let sql = format!(
        "INSERT INTO TARGET SELECT * FROM EXTERNAL '{}' \
         USING (REMOTESOURCE 'rust' LOGDIR '{}')",
        source.to_string_lossy().replace('\'', "''"),
        server_dir.to_string_lossy().replace('\'', "''")
    );
    let server = {
        let server_dir_text = server_dir.to_string_lossy().into_owned();
        let sql = sql.clone();
        MockServer::start(HandshakeScript::default(), move |session| {
            while let Some(query) = session.read_query() {
                if query == sql {
                    let mut wire = log_frame(&server_dir_text, "job", 1, b"new");
                    wire.extend_from_slice(&log_frame(&server_dir_text, "two", 2, b"two"));
                    wire.extend_from_slice(&log_frame(&server_dir_text, "three", 3, b"three"));
                    wire.extend_from_slice(&log_frame(&server_dir_text, "four", 1, b"four"));
                    session.send(&wire).unwrap();
                    return;
                }
                session.send(&select_one()).unwrap();
            }
        })
    };
    let client = nz_rust::Client::connect(&config(
        &server,
        ExternalFilePolicy::Directory(allowed.clone()),
    ))
    .await
    .unwrap();
    let error = client.query(&sql, &[]).await.unwrap_err();
    assert!(matches!(error, NzError::Protocol(_)), "{error:?}");
    assert!(error.to_string().contains("maximum of 3"));
    assert!(wait_until(Duration::from_secs(5), || client.is_closed()));
    assert_eq!(
        std::fs::read(allowed.join("job.nzlog")).unwrap(),
        b"original"
    );
    assert_eq!(std::fs::read(allowed.join("job.nzlog.2")).unwrap(), b"new");
    assert_eq!(std::fs::read(allowed.join("two.nzbad")).unwrap(), b"two");
    assert_eq!(
        std::fs::read(allowed.join("three.nzstats")).unwrap(),
        b"three"
    );
    assert!(!allowed.join("four.nzlog").exists());
    std::fs::remove_dir_all(&root).unwrap();
    std::fs::remove_dir_all(&server_dir).unwrap();
    server.assert_no_handler_panics();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_unload_requests_are_refused_and_cleaned_up() {
    let root = tempdir();
    let allowed = root.join("allowed");
    let file = allowed.join("target.dat");
    let sql = export_sql(&file.to_string_lossy(), "");
    for scenario in ["open-twice", "complete-then-repeat"] {
        let response = {
            let mut wire = unload_start_frame(&file.to_string_lossy());
            if scenario == "complete-then-repeat" {
                wire.extend_from_slice(&export_data(&[b"data"], 3));
            }
            wire.extend_from_slice(&unload_start_frame(&file.to_string_lossy()));
            wire
        };
        let sql_for_server = sql.clone();
        let server = MockServer::start(HandshakeScript::default(), move |session| {
            while let Some(query) = session.read_query() {
                if query == sql_for_server {
                    session.send(&response).unwrap();
                    return;
                }
                session.send(&select_one()).unwrap();
            }
        });
        let client = nz_rust::Client::connect(&config(
            &server,
            ExternalFilePolicy::Directory(allowed.clone()),
        ))
        .await
        .unwrap();
        let error = client.query(&sql, &[]).await.unwrap_err();
        assert!(
            matches!(error, NzError::Protocol(_)),
            "{scenario}: {error:?}"
        );
        assert!(error.to_string().contains("already"), "{scenario}: {error}");
        assert!(wait_until(Duration::from_secs(5), || client.is_closed()));
        if scenario == "open-twice" {
            assert!(!file.exists(), "{scenario}");
        } else {
            assert_eq!(std::fs::read(&file).unwrap(), b"data", "{scenario}");
            std::fs::remove_file(&file).unwrap();
        }
        server.assert_no_handler_panics();
    }
    std::fs::remove_dir_all(&root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unload_cancel_frame_cleans_pending_file() {
    let root = tempdir();
    let allowed = root.join("allowed");
    let file = allowed.join("cancel.dat");
    let sql = export_sql(&file.to_string_lossy(), "");
    let server = {
        let sql = sql.clone();
        let path = file.to_string_lossy().into_owned();
        MockServer::start(HandshakeScript::default(), move |session| {
            while let Some(query) = session.read_query() {
                if query == sql {
                    // Consume the client's 4-byte accept status for the open.
                    let _ = export_start(&path, session);
                    let mut wire = vec![b'x'];
                    wire.extend_from_slice(&[0; 4]);
                    wire.extend_from_slice(&simple_command("CREATE EXTERNAL TABLE"));
                    session.send(&wire).unwrap();
                } else {
                    session.send(&select_one()).unwrap();
                }
            }
        })
    };
    let client = nz_rust::Client::connect(&config(
        &server,
        ExternalFilePolicy::Directory(allowed.clone()),
    ))
    .await
    .unwrap();
    client.query(&sql, &[]).await.unwrap();
    assert!(!file.exists());
    assert_reusable(&client, &server).await;
    client.close().await.unwrap();
    std::fs::remove_dir_all(&root).unwrap();
    server.assert_no_handler_panics();
}

#[cfg(feature = "compat")]
mod legacy {
    use super::*;

    #[test]
    fn legacy_never_filled_unload_cleans_up_and_releases_handle() {
        let root = tempdir();
        let allowed = root.join("allowed");
        let out = allowed.join("never-filled.txt");
        let log: Log = Arc::default();
        let server = start_server(log);
        let mut conn = NzConnection::connect(&config(
            &server,
            ExternalFilePolicy::Directory(allowed.clone()),
        ))
        .unwrap();
        conn.query(&export_sql(&out.to_string_lossy(), "NEVER_FILL"), &[])
            .unwrap();
        assert!(!out.exists());
        std::fs::write(&out, b"probe").unwrap();
        std::fs::remove_file(&out).unwrap();
        assert_eq!(
            conn.query("SELECT ok", &[]).unwrap().result_sets[0]
                .rows
                .len(),
            1
        );
        conn.close();
        std::fs::remove_dir_all(&root).unwrap();
        server.assert_no_handler_panics();
    }

    #[test]
    fn legacy_log_transfer_uses_allowed_directory() {
        let root = tempdir();
        let allowed = root.join("allowed");
        let server_dir = tempdir();
        let source = allowed.join("source.dat");
        let sql = format!(
            "INSERT INTO TARGET SELECT * FROM EXTERNAL '{}' USING (REMOTESOURCE 'rust' LOGDIR '{}')",
            source.to_string_lossy().replace('\'', "''"),
            server_dir.to_string_lossy().replace('\'', "''")
        );
        let server_dir_for_server = server_dir.clone();
        let frame_sql = sql.clone();
        let server = MockServer::start(HandshakeScript::default(), move |session| {
            while let Some(query) = session.read_query() {
                if query == frame_sql {
                    let mut wire =
                        log_frame(&server_dir_for_server.to_string_lossy(), "job", 1, b"LOG");
                    wire.extend_from_slice(&simple_command("INSERT 0 1"));
                    session.send(&wire).unwrap();
                } else {
                    session.send(&select_one()).unwrap();
                }
            }
        });
        let mut conn = NzConnection::connect(&config(
            &server,
            ExternalFilePolicy::Directory(allowed.clone()),
        ))
        .unwrap();
        conn.query(&sql, &[]).unwrap();
        assert_eq!(std::fs::read(allowed.join("job.nzlog")).unwrap(), b"LOG");
        assert!(!server_dir.join("job.nzlog").exists());
        conn.close();
        std::fs::remove_dir_all(&root).unwrap();
        std::fs::remove_dir_all(&server_dir).unwrap();
        server.assert_no_handler_panics();
    }

    #[test]
    fn legacy_refused_import_and_export_keep_the_session() {
        let log: Log = Arc::default();
        let server = start_server(log.clone());
        let root = tempdir();
        let refused = root.join("allowed/refused.txt");
        let mut conn =
            nz_rust::NzConnection::connect(&config(&server, ExternalFilePolicy::Disabled)).unwrap();
        for sql in [
            import_sql("/etc/hostname"),
            export_sql(&refused.to_string_lossy(), ""),
        ] {
            let result = conn.query(&sql, &[]);
            assert!(
                matches!(result, Err(NzError::Database(_))),
                "{sql}: {result:?}"
            );
            assert!(!conn.is_closed());
        }
        let transfers = log.lock().unwrap().clone();
        assert_eq!(transfers[0].status, Some(2));
        assert_eq!(transfers[1].status, Some(1));
        assert_eq!(
            conn.query("SELECT ok", &[]).unwrap().result_sets[0]
                .rows
                .len(),
            1
        );
        assert!(!refused.exists());
        assert_eq!(server.accepted(), 1);
        conn.close();
        std::fs::remove_dir_all(&root).unwrap();
        server.assert_no_handler_panics();
    }

    #[test]
    fn legacy_malformed_import_requests_retire_the_session() {
        let log: Log = Arc::default();
        let server = start_server(log);
        for sql in [
            import_sql("buffer://-1"),
            import_sql(&format!("buffer://{}", i32::MAX)),
            import_sql("longname-target"),
            import_sql("empty-target"),
        ] {
            let mut conn =
                nz_rust::NzConnection::connect(&config(&server, ExternalFilePolicy::Disabled))
                    .unwrap();
            let result = conn.query(&sql, &[]);
            assert!(
                matches!(result, Err(NzError::Protocol(_))),
                "{sql}: {result:?}"
            );
            assert!(conn.is_closed(), "{sql}");
        }
        server.assert_no_handler_panics();
    }
}
