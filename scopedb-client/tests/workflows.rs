// Copyright 2024 ScopeDB, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use scopedb_client::AppendDeliveryOutcome;
use scopedb_client::AppendFailurePolicy;
use scopedb_client::AppendOutcome;
use scopedb_client::AppendWriter;
use scopedb_client::CatalogColumnIndex;
use scopedb_client::CatalogMutationOutcome;
use scopedb_client::CatalogOptions;
use scopedb_client::CatalogSearchAnalyzer;
use scopedb_client::Error;
use scopedb_client::ErrorKind;
use scopedb_client::ErrorOperation;
use scopedb_client::StatementCancelStatus;
use scopedb_client::StatementStatus;
use scopedb_client::TableStats;
use scopedb_client::Value;
use scopedb_client::WriteErrorReason;
use serde_json::json;
use tokio::sync::Notify;
use tokio::sync::watch;

use crate::support::Reply;
use crate::support::Server;
use crate::support::finished;
use crate::support::statement;

mod support;

const STATEMENT_ID: &str = "019b8341-f87c-7e47-a163-cbe62220cb71";
const EXPECTED_CLIENT: &str = concat!("scopedb-client/", env!("CARGO_PKG_VERSION"));

#[tokio::test]
async fn selected_table_is_shared_by_all_write_modes() {
    let mut server = Server::start(|request| async move { Some(Reply::committed(&request)) }).await;
    let table = server
        .client()
        .table("events/2026")
        .with_database("analytics")
        .with_schema("logs");
    table.append(r#"{"id":1}"#).await.unwrap();
    let report = table
        .append_writer()
        .build()
        .unwrap()
        .write(&[json!({"id": 2})])
        .await
        .unwrap();
    assert_eq!(report.committed_rows(), 1);
    let stream = table.append_stream().build().unwrap();
    stream.send(&json!({"id": 3})).await.unwrap();
    assert_eq!(stream.shutdown().await.unwrap().committed_rows, 1);
    let requests = server.received();
    assert_eq!(requests.len(), 3);
    for request in &requests {
        assert_eq!(
            request.target,
            "/proxy/v1/catalog/databases/analytics/schemas/logs/tables/events%2F2026/ingest"
        );
        assert_eq!(request.headers["authorization"], "Bearer test-key");
        assert_eq!(request.headers["x-scopedb-client"], EXPECTED_CLIENT);
        assert_eq!(request.headers["content-encoding"], "zstd");
    }
}

#[tokio::test]
async fn append_accepts_success_before_and_after_the_protocol_upgrade() {
    for body in [
        json!({"status": "committed", "num_rows_inserted": 1}),
        json!({"num_rows_inserted": 1}),
    ] {
        let mut server = Server::start(move |_| {
            let body = body.clone();
            async move { Some(Reply::json(200, body)) }
        })
        .await;
        let result = server
            .client()
            .table("events")
            .append(r#"{"id":1}"#)
            .await
            .unwrap();
        assert_eq!(result.status, AppendOutcome::Succeeded);
        assert_eq!(result.num_rows_inserted, 1);
        assert_eq!(server.received().len(), 1);
    }
}

#[tokio::test]
async fn append_retries_only_valid_admission_refusals() {
    for (status, body, retry, outcome) in [
        (
            429,
            json!({"error": {"code": "too_many_requests", "message": "busy"}}),
            true,
            AppendOutcome::Failed,
        ),
        (
            429,
            json!({"error": {"code": "future_refusal", "message": "busy"}}),
            true,
            AppendOutcome::Failed,
        ),
        (
            401,
            json!({"error": {"code": "unauthorized", "message": "missing key"}}),
            false,
            AppendOutcome::Failed,
        ),
        (
            403,
            json!({"error": {"code": "forbidden", "message": "access denied"}}),
            false,
            AppendOutcome::Failed,
        ),
        (
            429,
            json!({"code": "unavailable", "message": "busy", "details": {"status": "rejected"}}),
            false,
            AppendOutcome::Ambiguous,
        ),
        (
            503,
            json!({"code": "unavailable", "message": "busy", "details": {"status": "rejected"}}),
            false,
            AppendOutcome::Ambiguous,
        ),
        (
            500,
            json!({"error": {"code": "internal_server_error", "message": "commit response lost", "details": {"status": "rejected"}}}),
            false,
            AppendOutcome::Ambiguous,
        ),
        (
            429,
            json!({"error": {"message": "missing code"}}),
            false,
            AppendOutcome::Ambiguous,
        ),
        (
            429,
            json!({"error": {"code": "internal_server_error", "message": "inconsistent refusal"}}),
            false,
            AppendOutcome::Ambiguous,
        ),
        (
            400,
            json!({"error": {"code": "bad_request", "message": "invalid row"}}),
            false,
            AppendOutcome::Failed,
        ),
        (
            413,
            json!({"error": {
                "code": "payload_too_large",
                "message": "request body exceeds maximum allowed size",
                "details": {"status": "rejected", "dimension": "bytes"}
            }}),
            false,
            AppendOutcome::Failed,
        ),
        (
            408,
            json!({"error": {"code": "request_timeout", "message": "body read timed out"}}),
            false,
            AppendOutcome::Failed,
        ),
    ] {
        let attempts = Arc::new(AtomicUsize::new(0));
        let mut server = Server::start(move |request| {
            let first = attempts.fetch_add(1, Ordering::SeqCst) == 0;
            let body = body.clone();
            async move {
                Some(if first {
                    Reply::json(status, body).header("X-Request-Id", "ingest-attempt")
                } else {
                    Reply::committed(&request)
                })
            }
        })
        .await;
        let result = server
            .client()
            .table("events")
            .append_writer()
            .max_retries(1)
            .initial_backoff(Duration::ZERO)
            .build()
            .unwrap()
            .write(&[json!({"id": 1})])
            .await;
        if retry {
            let report = result.unwrap();
            assert_eq!(report.committed_rows(), 1);
            assert_eq!(report.batches()[0].retries(), 1);
        } else {
            let error = result.unwrap_err();
            assert_eq!(error.append_details().unwrap().status, outcome);
            assert_eq!(error.request_id(), Some("ingest-attempt"));
            assert!(!error.is_retryable());
            assert_eq!(
                error.append_write_report().unwrap().batches()[0].retries(),
                0
            );
        }
        assert_eq!(server.received().len(), 1 + usize::from(retry));
    }
}

#[tokio::test]
async fn invalid_append_successes_remain_ambiguous() {
    for body in [
        json!({"num_rows_inserted": 0}),
        json!({"num_rows_inserted": -1}),
        json!({"status": "unknown", "num_rows_inserted": 1}),
        json!({"status": "future_state", "num_rows_inserted": 1}),
        json!({"status": null, "num_rows_inserted": 1}),
        json!({"error": {"code": "bad_request", "message": "not a success"}}),
    ] {
        let mut server = Server::start(move |_| {
            let body = body.clone();
            async move { Some(Reply::json(200, body)) }
        })
        .await;
        let error = server
            .client()
            .table("events")
            .append(r#"{"id":1}"#)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidResponse);
        assert_eq!(
            error.append_details().unwrap().status,
            AppendOutcome::Ambiguous
        );
        assert!(!error.is_retryable());
        assert_eq!(server.received().len(), 1);
    }
}

#[tokio::test]
async fn zero_execution_deadline_fails_before_submission() {
    let mut server = Server::start(|_| async { panic!("zero deadline must not be sent") }).await;
    let error = server
        .client()
        .statement("SELECT 1")
        .with_max_elapsed(Duration::ZERO)
        .submit()
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    assert_eq!(error.operation(), ErrorOperation::SubmitStatement);
    assert_eq!(error.statement_id(), None);
    assert!(server.received().is_empty());
}

#[tokio::test]
async fn submitted_query_returns_typed_rows() {
    let mut server = Server::start(|request| async move {
        if request.method == "POST" {
            let body = request.json();
            assert_eq!(body["format"], "json");
            assert_eq!(body["timeout_seconds"], 30.0);
            assert!(body.get("max_elapsed_seconds").is_none());
            assert!(body.get("max_estimated_seconds").is_none());
            assert!(request.json().get("statement_id").is_none());
            Some(Reply::json(202, statement(json!(STATEMENT_ID), "pending")))
        } else {
            Some(Reply::json(200, finished(json!(STATEMENT_ID))))
        }
    })
    .await;
    let rows = server
        .client()
        .statement("SELECT id, label FROM events")
        .with_max_elapsed(Duration::from_secs(30))
        .execute()
        .await
        .unwrap()
        .into_objects()
        .unwrap();
    assert_eq!(rows[0]["id"], Value::UInt(9_007_199_254_740_993));
    assert_eq!(rows[1]["label"], Value::Null);
    let requests = server.received();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].target, "/proxy/v1/statements");
    assert_eq!(
        requests[1].target,
        format!("/proxy/v1/statements/{STATEMENT_ID}")
    );
    for request in requests {
        assert_eq!(request.headers["x-scopedb-client"], EXPECTED_CLIENT);
    }
}

#[tokio::test]
async fn statement_submission_retries_only_valid_admission_refusals() {
    for (status, body, kind, retryable) in [
        (
            429,
            json!({"error": {"code": "too_many_requests", "message": "busy"}}),
            ErrorKind::RateLimited,
            true,
        ),
        (
            429,
            json!({"error": {"code": "future_refusal", "message": "busy"}}),
            ErrorKind::RateLimited,
            true,
        ),
        (
            429,
            json!({"error": {"code": "payload_too_large", "message": "wrong status"}}),
            ErrorKind::InvalidResponse,
            false,
        ),
        (
            401,
            json!({"error": {"code": "unauthorized", "message": "missing credentials"}}),
            ErrorKind::Unauthenticated,
            false,
        ),
        (
            403,
            json!({"error": {"code": "forbidden", "message": "access denied"}}),
            ErrorKind::PermissionDenied,
            false,
        ),
        (
            429,
            json!({"code": "too_many_requests", "message": "busy"}),
            ErrorKind::InvalidResponse,
            false,
        ),
        (
            429,
            json!({"error": {"code": "", "message": "busy"}}),
            ErrorKind::InvalidResponse,
            false,
        ),
        (
            429,
            json!({"error": {"message": "missing code"}}),
            ErrorKind::InvalidResponse,
            false,
        ),
        (
            429,
            json!({"error": {"code": "internal_server_error", "message": "inconsistent"}}),
            ErrorKind::InvalidResponse,
            false,
        ),
        (
            429,
            json!({"detail": "proxy rate limit"}),
            ErrorKind::InvalidResponse,
            false,
        ),
        (
            503,
            json!({"error": {"code": "service_unavailable", "message": "draining"}}),
            ErrorKind::Unavailable,
            false,
        ),
        (
            503,
            json!({"code": "unavailable", "message": "draining"}),
            ErrorKind::InvalidResponse,
            false,
        ),
        (
            400,
            json!({"error": {"code": "bad_request", "message": "bad sql"}}),
            ErrorKind::InvalidInput,
            false,
        ),
        (
            408,
            json!({"error": {"code": "request_timeout", "message": "slow body"}}),
            ErrorKind::Timeout,
            false,
        ),
    ] {
        let server = Server::start(move |_| {
            let body = body.clone();
            async move { Some(Reply::json(status, body)) }
        })
        .await;
        let client = server.client();
        for error in [
            client.statement("SELECT 1").submit().await.unwrap_err(),
            client.query("SELECT 1").await.unwrap_err(),
        ] {
            assert_eq!(error.kind(), kind, "{error}");
            assert_eq!(error.is_retryable(), retryable, "{error}");
            assert_eq!(error.statement_id(), None);
        }
    }
}

fn chunked_result(chunks: &[usize], num_rows: usize) -> serde_json::Value {
    let mut body = statement(json!(STATEMENT_ID), "finished");
    let chunks: Vec<_> = chunks
        .iter()
        .map(|n| json!({"num_rows": n, "uncompressed_bytes": 32}))
        .collect();
    body["result_set"] = json!({
        "delivery": "chunked", "format": "json", "chunks": chunks,
        "metadata": {"fields": [{"name": "label", "data_type": "string"}], "num_rows": num_rows},
    });
    body
}

async fn statement_replies(replies: Vec<Reply>) -> Server {
    let replies = Mutex::new(replies.into_iter());
    Server::start(move |_| {
        let reply = replies.lock().unwrap().next();
        async move { reply }
    })
    .await
}

fn assert_statement_requests(server: &mut Server, expected: &[(&str, &str)]) {
    let requests = server.received();
    assert_eq!(requests.len(), expected.len());
    for (request, (method, suffix)) in requests.iter().zip(expected) {
        let target = if *method == "POST" {
            "/proxy/v1/statements".to_owned()
        } else {
            format!("/proxy/v1/statements/{STATEMENT_ID}{suffix}")
        };
        assert_eq!(request.method, *method);
        assert_eq!(request.target, target);
    }
}

#[tokio::test]
async fn statement_inline_delivery_decodes_on_submit_and_poll() {
    for explicit in [false, true] {
        for immediate in [false, true] {
            let mut body = finished(json!(STATEMENT_ID));
            if explicit {
                body["result_set"]["delivery"] = json!("inline");
                body["result_set"]["chunks"] = json!(null);
            }
            let mut replies = Vec::new();
            if !immediate {
                replies.push(Reply::json(202, statement(json!(STATEMENT_ID), "pending")));
            }
            replies.push(Reply::json(200, body));
            let mut server = statement_replies(replies).await;
            let mut handle = server
                .client()
                .statement("SELECT id, label FROM events")
                .submit()
                .await
                .unwrap();
            assert_eq!(handle.snapshot().unwrap().is_finished(), immediate);
            assert_statement_requests(&mut server, &[("POST", "")]);
            let result = handle.wait().await.unwrap();
            assert_eq!(
                result.to_values().unwrap(),
                vec![
                    vec![
                        Value::UInt(9_007_199_254_740_993),
                        Value::String("first".into())
                    ],
                    vec![Value::UInt(2), Value::Null],
                ]
            );
            assert_statement_requests(&mut server, if immediate { &[] } else { &[("GET", "")] });
        }
    }
}

#[tokio::test]
async fn statement_chunked_delivery_fetches_in_order_and_caches_complete_results() {
    for immediate in [false, true] {
        for empty in [false, true] {
            let mut replies = Vec::new();
            if !immediate {
                replies.push(Reply::json(202, statement(json!(STATEMENT_ID), "running")));
            }
            if empty {
                let mut body = chunked_result(&[], 0);
                body["result_set"]["rows"] = json!(null);
                replies.push(Reply::json(200, body));
            } else {
                replies.push(Reply::json(200, chunked_result(&[2, 1], 3)));
                replies.push(Reply::json(200, json!({"rows": [["first"], [null]]})));
                replies.push(Reply::json(200, json!({"rows": [["last"]]})));
            }
            let mut server = statement_replies(replies).await;
            let mut handle = server
                .client()
                .statement("SELECT label FROM events")
                .submit()
                .await
                .unwrap();
            assert_statement_requests(&mut server, &[("POST", "")]);
            let mut expected_requests = Vec::new();
            if immediate {
                assert!(handle.snapshot().is_none());
                let cancelled = handle.cancel().await.unwrap();
                assert_eq!(cancelled.statement_id, handle.statement_id());
                assert_eq!(cancelled.status, StatementCancelStatus::Finished);
                assert_statement_requests(&mut server, &[]);
            } else {
                expected_requests.push(("GET", ""));
            }
            if !empty {
                expected_requests.extend([("GET", "/chunks/0"), ("GET", "/chunks/1")]);
            }
            assert!(handle.refresh().await.unwrap().is_finished());
            assert_statement_requests(&mut server, &expected_requests);
            assert!(handle.snapshot().unwrap().is_finished());
            let rows = handle.wait().await.unwrap().into_values().unwrap();
            if empty {
                assert!(rows.is_empty());
            } else {
                assert_eq!(
                    rows,
                    vec![
                        vec![Value::String("first".into())],
                        vec![Value::Null],
                        vec![Value::String("last".into())]
                    ]
                );
            }
            assert_statement_requests(&mut server, &[]);
        }
    }
}

#[tokio::test]
async fn statement_delivery_rejects_invalid_manifests() {
    for (delivery, format, rows, chunks, num_rows) in [
        ("chunked", "json", None, Some(vec![1]), 2),
        ("chunked", "json", None, Some(vec![usize::MAX, 1]), 0),
        ("chunked", "json", Some(json!([])), Some(vec![]), 0),
        ("chunked", "json", None, None, 0),
        ("inline", "json", Some(json!([])), Some(vec![]), 0),
        ("inline", "json", Some(json!(null)), None, 0),
        ("inline", "json", None, None, 0),
        ("external", "json", Some(json!([])), None, 0),
        ("chunked", "arrow", None, Some(vec![]), 0),
    ] {
        let mut body = chunked_result(chunks.as_deref().unwrap_or_default(), num_rows);
        let result = body["result_set"].as_object_mut().unwrap();
        result.insert("delivery".into(), json!(delivery));
        result.insert("format".into(), json!(format));
        if chunks.is_none() {
            result.remove("chunks");
        }
        if let Some(rows) = rows {
            result.insert("rows".into(), rows);
        }
        let server = statement_replies(vec![
            Reply::json(200, body).header("x-request-id", "manifest"),
        ])
        .await;
        let error = server
            .client()
            .statement("SELECT label FROM events")
            .submit()
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidResponse);
        assert_eq!(error.operation(), ErrorOperation::SubmitStatement);
        assert_eq!(error.request_id(), Some("manifest"));
    }
}

#[tokio::test]
async fn statement_poll_rejects_chunk_manifest_for_another_execution() {
    let foreign_id = json!("00000000-0000-0000-0000-000000000000");
    let mut manifest = chunked_result(&[1], 1);
    manifest["statement_id"] = foreign_id.clone();
    for response in [finished(foreign_id), manifest] {
        let mut server = statement_replies(vec![
            Reply::json(200, response).header("x-request-id", "mismatch"),
        ])
        .await;
        let mut handle = server.client().statement_handle(STATEMENT_ID);
        let error = handle.refresh().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidResponse);
        assert_eq!(error.operation(), ErrorOperation::RefreshStatement);
        assert_eq!(error.http_status().unwrap().as_u16(), 200);
        assert_eq!(error.request_id(), Some("mismatch"));
        assert_eq!(error.statement_id(), Some(STATEMENT_ID));
        assert_eq!(
            error.message(),
            "statement response ID does not match handle"
        );
        assert!(handle.snapshot().is_none());
        assert_statement_requests(&mut server, &[("GET", "")]);
    }
}

#[tokio::test]
async fn statement_chunk_shape_errors_preserve_the_immediate_manifest() {
    for rows in [json!([]), json!([["a", "b"]]), json!([[1]])] {
        let mut server = statement_replies(vec![
            Reply::json(200, chunked_result(&[1], 1)),
            Reply::json(200, json!({"rows": rows})).header("x-request-id", "chunk"),
            Reply::json(200, json!({"rows": [["valid"]]})),
        ])
        .await;
        let mut handle = server
            .client()
            .statement("SELECT label FROM events")
            .submit()
            .await
            .unwrap();
        let error = handle.refresh().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidResponse);
        assert_eq!(error.operation(), ErrorOperation::RefreshStatement);
        assert_eq!(error.request_id(), Some("chunk"));
        assert_eq!(error.statement_id(), Some(handle.statement_id()));
        assert!(handle.snapshot().is_none());
        assert_eq!(handle.wait().await.unwrap().num_rows(), 1);
        assert_statement_requests(
            &mut server,
            &[("POST", ""), ("GET", "/chunks/0"), ("GET", "/chunks/0")],
        );
    }
}

#[tokio::test]
async fn statement_chunk_failures_retry_reads_and_preserve_execution_identity() {
    for (http_status, code) in [(429, "too_many_requests"), (503, "service_unavailable")] {
        for execute in [false, true] {
            let manifest = chunked_result(&[1, 1], 2);
            let first = json!({"rows": [["first"]]});
            let mut replies = vec![
                Reply::json(200, manifest.clone()),
                Reply::json(200, first.clone()),
                Reply::json(
                    http_status,
                    json!({"error": {"code": code, "message": "busy"}}),
                ),
            ];
            if execute {
                replies.push(Reply::json(200, manifest));
            }
            replies.extend([
                Reply::json(200, first),
                Reply::json(200, json!({"rows": [["last"]]})),
            ]);
            let mut server = statement_replies(replies).await;
            let client = server.client();
            let query = client.statement("SELECT label FROM events");
            let mut handle = if execute {
                let error = query.execute().await.unwrap_err();
                assert_eq!(error.operation(), ErrorOperation::ExecuteStatement);
                assert!(!error.is_retryable());
                assert_eq!(error.statement_id(), Some(STATEMENT_ID));
                client.statement_handle(error.statement_id().unwrap())
            } else {
                let mut handle = query.submit().await.unwrap();
                let error = handle.wait().await.unwrap_err();
                assert_eq!(error.operation(), ErrorOperation::WaitStatement);
                assert!(error.is_retryable());
                assert_eq!(error.statement_id(), Some(STATEMENT_ID));
                assert!(handle.snapshot().is_none());
                handle
            };
            assert_statement_requests(
                &mut server,
                &[("POST", ""), ("GET", "/chunks/0"), ("GET", "/chunks/1")],
            );
            let rows = handle.wait().await.unwrap().into_values().unwrap();
            assert_eq!(
                rows,
                vec![
                    vec![Value::String("first".into())],
                    vec![Value::String("last".into())]
                ]
            );
            let mut expected = Vec::new();
            if execute {
                expected.push(("GET", ""));
            }
            expected.extend([("GET", "/chunks/0"), ("GET", "/chunks/1")]);
            assert_statement_requests(&mut server, &expected);
        }
    }
}

#[tokio::test]
async fn malformed_results_fail_at_public_conversion_boundaries() {
    for (rows, num_rows) in [
        (json!([["1"]]), 2),
        (json!([[]]), 1),
        (json!([["1", "extra"]]), 1),
    ] {
        let server = Server::start(move |_| {
            let rows = rows.clone();
            async move {
                let mut body = finished(json!(STATEMENT_ID));
                body["result_set"] = json!({"metadata": {"fields": [{"name": "id", "data_type": "int"}], "num_rows": num_rows}, "format": "json", "rows": rows});
                Some(Reply::json(200, body))
            }
        }).await;
        let result = server
            .client()
            .query("SELECT id FROM events")
            .await
            .unwrap();
        for error in [
            result.to_values().unwrap_err(),
            result.clone().into_values().unwrap_err(),
            result.to_objects().unwrap_err(),
            result.clone().into_objects().unwrap_err(),
            result.first().unwrap_err(),
        ] {
            assert_eq!(error.kind(), ErrorKind::InvalidResponse);
            assert_eq!(error.operation(), ErrorOperation::DecodeResult);
        }
    }
}

#[tokio::test]
async fn duplicate_column_names_preserve_positional_values_but_reject_objects() {
    let server = Server::start(|_| async move {
        let mut body = finished(json!(STATEMENT_ID));
        body["result_set"] = json!({"metadata": {"fields": [{"name": "id", "data_type": "int"}, {"name": "id", "data_type": "int"}], "num_rows": 1}, "format": "json", "rows": [["1", "2"]]});
        Some(Reply::json(200, body))
    }).await;
    let result = server
        .client()
        .query("SELECT 1 AS id, 2 AS id")
        .await
        .unwrap();
    let expected = vec![vec![Value::Int(1), Value::Int(2)]];
    assert_eq!(result.to_values().unwrap(), expected);
    assert_eq!(result.clone().into_values().unwrap(), expected);
    for error in [
        result.to_objects().unwrap_err(),
        result.clone().into_objects().unwrap_err(),
        result.first().unwrap_err(),
    ] {
        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert_eq!(error.operation(), ErrorOperation::DecodeResult);
    }
}

#[tokio::test]
async fn numeric_results_preserve_boundaries_and_reject_overflow() {
    for (data_type, text, expected) in [
        ("int", "-9223372036854775808", Some(Value::Int(i64::MIN))),
        ("int", "9223372036854775807", Some(Value::Int(i64::MAX))),
        ("uint", "18446744073709551615", Some(Value::UInt(u64::MAX))),
        ("float", "inf", Some(Value::Float(f64::INFINITY))),
        ("float", "-inf", Some(Value::Float(f64::NEG_INFINITY))),
        ("float", "NaN", Some(Value::Float(f64::NAN))),
        ("int", "9223372036854775808", None),
        ("uint", "18446744073709551616", None),
        ("float", "1e999", None),
    ] {
        let server = Server::start(move |_| async move {
            let mut body = finished(json!(STATEMENT_ID));
            body["result_set"] = json!({"metadata": {"fields": [{"name": "value", "data_type": data_type}], "num_rows": 1}, "format": "json", "rows": [[text]]});
            Some(Reply::json(200, body))
        }).await;
        let result = server
            .client()
            .query("SELECT value FROM events")
            .await
            .unwrap();
        for values in [result.to_values(), result.into_values()] {
            match &expected {
                Some(Value::Float(value)) if value.is_nan() => {
                    assert!(matches!(&values.unwrap()[0][0], Value::Float(value) if value.is_nan()))
                }
                Some(value) => assert_eq!(values.unwrap(), vec![vec![value.clone()]]),
                None => assert_eq!(values.unwrap_err().kind(), ErrorKind::InvalidResponse),
            }
        }
    }
}

#[tokio::test]
async fn query_recovery_reads_the_original_execution() {
    let reads = Arc::new(AtomicUsize::new(0));
    let mut server = Server::start(move |request| {
        let reads = reads.clone();
        async move {
            if request.method == "POST" {
                return Some(Reply::json(202, statement(json!(STATEMENT_ID), "running")));
            }
            if reads.fetch_add(1, Ordering::SeqCst) == 0 {
                return Some(
                    Reply::json(
                        429,
                        json!({"error": {"code": "too_many_requests", "message": "busy"}}),
                    )
                    .header("Retry-After", "1"),
                );
            }
            Some(Reply::json(200, finished(json!(STATEMENT_ID))))
        }
    })
    .await;
    let client = server.client();
    let error = client
        .query("SELECT id, label FROM events")
        .await
        .unwrap_err();
    assert_eq!(error.operation(), ErrorOperation::ExecuteStatement);
    assert!(!error.is_retryable());
    assert_eq!(error.retry_after(), Some(Duration::from_secs(1)));
    let id = error.statement_id().unwrap();
    assert_eq!(id, STATEMENT_ID);
    assert_eq!(
        client.statement_handle(id).wait().await.unwrap().num_rows(),
        2
    );
    let requests = server.received();
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.method == "POST")
            .count(),
        1
    );
    assert!(
        requests[1..]
            .iter()
            .all(|request| request.target.contains(id))
    );
}

#[tokio::test]
async fn statement_ids_are_opaque() {
    const STATEMENT_ID: &str = "statement-id-of-any-format";
    let server = Server::start(|request| async move {
        if request.method == "POST" {
            return Some(Reply::json(202, statement(json!(STATEMENT_ID), "running")));
        }
        assert!(request.target.contains(STATEMENT_ID));
        Some(Reply::json(200, finished(json!(STATEMENT_ID))))
    })
    .await;
    let mut handle = server
        .client()
        .statement("SELECT id FROM events")
        .submit()
        .await
        .unwrap();
    assert_eq!(handle.statement_id(), STATEMENT_ID);
    assert_eq!(
        handle.statement_id(),
        handle.snapshot().unwrap().statement_id()
    );
    assert_eq!(handle.wait().await.unwrap().num_rows(), 2);
}

#[tokio::test]
async fn submitted_execution_can_be_cancelled_and_observed_again() {
    let mut server = Server::start(|request| async move {
        if request.target.contains("/cancel") {
            assert_eq!(request.method, "POST");
            assert_eq!(
                request.target,
                format!("/proxy/v1/statements/{STATEMENT_ID}/cancel")
            );
            Some(Reply::json(
                200,
                json!({"statement_id": STATEMENT_ID, "status": "cancelled"}),
            ))
        } else if request.method == "GET" {
            assert_eq!(
                request.target,
                format!("/proxy/v1/statements/{STATEMENT_ID}")
            );
            Some(Reply::json(
                200,
                statement(json!(STATEMENT_ID), "cancelled"),
            ))
        } else {
            Some(Reply::json(202, statement(json!(STATEMENT_ID), "running")))
        }
    })
    .await;
    let mut handle = server
        .client()
        .statement("SELECT id FROM events")
        .submit()
        .await
        .unwrap();
    let result = handle.cancel().await.unwrap();
    assert_eq!(result.status, StatementCancelStatus::Cancelled);
    assert_eq!(result.statement_id, handle.statement_id());
    assert!(matches!(
        handle.snapshot(),
        Some(StatementStatus::Running(_))
    ));
    assert_eq!(handle.cancel().await.unwrap(), result);
    assert_eq!(
        handle.wait().await.unwrap_err().kind(),
        ErrorKind::Cancelled
    );
    assert_eq!(server.received().len(), 2);
    assert!(matches!(
        handle.refresh().await.unwrap(),
        StatementStatus::Cancelled(_)
    ));
    assert!(matches!(
        handle.snapshot(),
        Some(StatementStatus::Cancelled(_))
    ));
    assert_eq!(server.received().len(), 1);
}

#[tokio::test]
async fn slim_cancel_fetches_finished_results_or_failure_details_on_wait() {
    for (wire_status, expected) in [
        ("finished", StatementCancelStatus::Finished),
        ("failed", StatementCancelStatus::Failed),
    ] {
        let mut server = Server::start(move |request| async move {
            if request.method == "POST" {
                assert_eq!(
                    request.target,
                    format!("/proxy/v1/statements/{STATEMENT_ID}/cancel")
                );
                return Some(Reply::json(
                    200,
                    json!({"statement_id": STATEMENT_ID, "status": wire_status}),
                ));
            }
            assert_eq!(request.method, "GET");
            assert_eq!(
                request.target,
                format!("/proxy/v1/statements/{STATEMENT_ID}")
            );
            let full = if expected == StatementCancelStatus::Finished {
                finished(json!(STATEMENT_ID))
            } else {
                let mut full = statement(json!(STATEMENT_ID), "failed");
                full["error"] = json!({"code": "statement_timeout", "message": "query timed out"});
                full
            };
            Some(Reply::json(200, full))
        })
        .await;
        let mut handle = server.client().statement_handle(STATEMENT_ID);
        assert_eq!(handle.cancel().await.unwrap().status, expected);
        assert!(handle.snapshot().is_none());
        assert_eq!(server.received().len(), 1);
        let result = handle.wait().await;
        if expected == StatementCancelStatus::Finished {
            assert_eq!(result.unwrap().num_rows(), 2);
        } else {
            let error = result.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Timeout);
            assert_eq!(error.statement_details().unwrap().code, "statement_timeout");
        }
        assert_eq!(server.received().len(), 1);
    }
}

#[tokio::test]
async fn cancel_leaves_snapshot_unset_for_slim_responses() {
    let mut server = Server::start(|_| async {
        Some(Reply::json(
            200,
            json!({"statement_id": STATEMENT_ID, "status": "cancelled"}),
        ))
    })
    .await;
    let mut handle = server.client().statement_handle(STATEMENT_ID);
    let cancel = handle.cancel().await.unwrap();
    assert_eq!(cancel.status, StatementCancelStatus::Cancelled);
    assert!(handle.snapshot().is_none());
    assert_eq!(
        handle.wait().await.unwrap_err().kind(),
        ErrorKind::Cancelled
    );
    assert_eq!(handle.cancel().await.unwrap(), cancel);
    assert_eq!(server.received().len(), 1);
}

#[tokio::test]
async fn cancel_rejects_a_mismatched_statement_id() {
    let server = Server::start(|_| async {
        Some(Reply::json(
            200,
            json!({"statement_id": "00000000-0000-0000-0000-000000000000", "status": "cancelled"}),
        ))
    })
    .await;
    let error = server
        .client()
        .statement_handle(STATEMENT_ID)
        .cancel()
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidResponse);
    assert_eq!(error.operation(), ErrorOperation::CancelStatement);
    assert_eq!(error.statement_id(), Some(STATEMENT_ID));
}

#[tokio::test]
async fn lost_submission_response_leaves_statement_id_unset_and_non_retryable() {
    let mut server = Server::start(|_| async { None }).await;
    let client = server.client();
    let error = client.statement("SELECT 1").submit().await.unwrap_err();
    assert_eq!(error.statement_id(), None);
    assert!(!error.is_retryable());
    assert!(
        std::error::Error::source(&error)
            .unwrap()
            .is::<scopedb_client::reqwest::Error>()
    );
    let request = server.next().await;
    assert!(request.json().get("statement_id").is_none());
    assert!(server.received().is_empty());
}

#[tokio::test]
async fn table_stats_reads_selected_table() {
    let mut server = Server::start(|request| async move {
        let body = if request.target.ends_with("/empty/stats") {
            json!({"num_rows": null, "compressed_bytes": null, "uncompressed_bytes": null})
        } else {
            json!({"num_rows": 17, "compressed_bytes": 4096, "uncompressed_bytes": i64::MAX})
        };
        Some(Reply::json(200, body))
    })
    .await;
    let client = server.client();
    assert_eq!(
        client.table("empty").stats().await.unwrap(),
        TableStats::default()
    );
    let stats = client
        .table("events%2026")
        .with_database("archive/logs")
        .with_schema("public v2")
        .stats()
        .await
        .unwrap();
    assert_eq!(
        stats,
        TableStats {
            num_rows: 17,
            compressed_bytes: 4096,
            uncompressed_bytes: i64::MAX,
        }
    );
    for target in [
        "/proxy/v1/catalog/databases/scopedb/schemas/public/tables/empty/stats",
        "/proxy/v1/catalog/databases/archive%2Flogs/schemas/public%20v2/tables/events%252026/stats",
    ] {
        let request = server.next().await;
        assert_eq!(request.method, "GET");
        assert_eq!(request.target, target);
        assert_eq!(request.headers["authorization"], "Bearer test-key");
        assert_eq!(request.headers["x-scopedb-client"], EXPECTED_CLIENT);
    }
}

#[tokio::test]
async fn table_stats_rejects_invalid_responses() {
    for (status, body) in [
        (200, "{"),
        (200, "[1,2,3]"),
        (200, r#"{"num_rows":0,"compressed_bytes":0}"#),
        (
            200,
            r#"{"num_rows":-1,"compressed_bytes":0,"uncompressed_bytes":0}"#,
        ),
        (
            200,
            r#"{"num_rows":0,"compressed_bytes":"2","uncompressed_bytes":0}"#,
        ),
        (
            200,
            r#"{"num_rows":0,"compressed_bytes":0,"uncompressed_bytes":1.5}"#,
        ),
        (
            200,
            r#"{"num_rows":9223372036854775808,"compressed_bytes":0,"uncompressed_bytes":0}"#,
        ),
        (
            200,
            r#"{"num_rows":0,"compressed_bytes":0,"uncompressed_bytes":0,"num_rows":1}"#,
        ),
        (
            202,
            r#"{"num_rows":1,"compressed_bytes":2,"uncompressed_bytes":3}"#,
        ),
    ] {
        let server = Server::start(move |_| async move {
            Some(Reply::raw(status, body).header("x-request-id", "stats-read"))
        })
        .await;
        let error = server.client().table("events").stats().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidResponse, "{body}");
        assert_eq!(error.operation(), ErrorOperation::ReadCatalog);
        assert_eq!(error.http_status().unwrap().as_u16(), status);
        assert_eq!(error.request_id(), Some("stats-read"));
    }
}

#[tokio::test]
async fn table_stats_preserves_http_errors() {
    for (status, code, kind) in [
        (404, "not_found", ErrorKind::NotFound),
        (403, "forbidden", ErrorKind::PermissionDenied),
    ] {
        let server = Server::start(move |_| async move {
            Some(Reply::json(
                status,
                json!({"error": {"code": code, "message": "cannot read table"}}),
            ))
        })
        .await;
        let error = server.client().table("events").stats().await.unwrap_err();
        assert_eq!(error.kind(), kind);
        assert_eq!(error.operation(), ErrorOperation::ReadCatalog);
        assert_eq!(error.http_status().unwrap().as_u16(), status);
        assert_eq!(error.code(), Some(code));
    }
}

#[tokio::test]
async fn typed_catalog_search_indexes_round_trip_and_reject_unknown_analyzers() {
    let indexes = json!([
        {"type": "search"},
        {"type": "search", "analyzer": null},
        {"type": "search", "analyzer": {}},
        {"type": "search", "analyzer": {"patterns": ["[A-Za-z0-9_]+"]}},
        {"type": "search", "analyzer": {"patterns": []}}
    ]);
    let mut server = Server::start(move |request| {
        let indexes = indexes.clone();
        async move {
            let body = if request.method == "GET" {
                json!({"name": "events", "columns": [{"name": "message", "data_type": "string", "indexes": indexes}]})
            } else {
                json!({"before": null, "after": request.json(), "destructive": false})
            };
            Some(Reply::json(200, body).header("ETag", "v1"))
        }
    })
    .await;
    let resource = server.client().table("events").catalog();
    let definition = resource.get().await.unwrap().definition;
    let expected = [
        None,
        None,
        None,
        Some(vec!["[A-Za-z0-9_]+".to_string()]),
        Some(vec![]),
    ]
    .map(|patterns| CatalogColumnIndex {
        index_type: "search".to_string(),
        analyzer: patterns.map(|patterns| CatalogSearchAnalyzer { patterns }),
    });
    assert_eq!(definition.columns[0].indexes, expected);
    resource
        .apply(&definition, CatalogOptions::default())
        .await
        .unwrap();
    let requests = server.received();
    assert_eq!(requests[1].method, "PUT");
    assert_eq!(
        requests[1].json()["columns"][0]["indexes"],
        json!([
            {"type": "search"}, {"type": "search"}, {"type": "search"},
            {"type": "search", "analyzer": {"patterns": ["[A-Za-z0-9_]+"]}},
            {"type": "search", "analyzer": {"patterns": []}}
        ])
    );

    for analyzer in [
        json!("log"),
        json!("custom"),
        json!({"patterns": [], "extra": true}),
    ] {
        let server = Server::start(move |_| {
            let body = json!({
                "name": "events",
                "columns": [{"name": "message", "data_type": "string", "indexes": [{"type": "search", "analyzer": analyzer}]}]
            });
            async move { Some(Reply::json(200, body).header("ETag", "v1")) }
        })
        .await;
        let error = server
            .client()
            .table("events")
            .catalog()
            .get()
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidResponse);
    }
}

#[tokio::test]
async fn catalog_updates_preserve_complete_definitions_and_versions() {
    let current_version = Arc::new(AtomicUsize::new(41));
    let definition = json!({
        "name": "events",
        "columns": [{"name": "id", "data_type": "int"}],
        "future_option": true,
    });
    let mut server = Server::start(move |request| {
        let current_version = current_version.clone();
        let definition = definition.clone();
        async move {
            let version = format!("\"{}\"", current_version.load(Ordering::SeqCst));
            if request.method == "GET" {
                return Some(Reply::json(200, definition).header("ETag", version));
            }
            if request.headers.get("if-match") != Some(&version) {
                return Some(Reply::json(
                    412,
                    json!({"error": {
                        "code": "precondition_failed",
                        "message": "catalog changed",
                    }}),
                ));
            }
            let dry_run = request.target.contains("dry_run=true");
            let version = if dry_run {
                version
            } else {
                format!("\"{}\"", current_version.fetch_add(1, Ordering::SeqCst) + 1)
            };
            let after = if request.method == "DELETE" {
                serde_json::Value::Null
            } else {
                request.json()
            };
            Some(
                Reply::json(
                    200,
                    json!({
                        "before": definition,
                        "after": after,
                        "destructive": request.method == "DELETE",
                    }),
                )
                .header("ETag", version),
            )
        }
    })
    .await;
    let table = server.client().table("events");
    assert_eq!(
        table.catalog().get().await.unwrap_err().kind(),
        ErrorKind::InvalidResponse
    );
    let resource = table.catalog().raw();
    let mut snapshot = resource.get().await.unwrap();
    snapshot.definition["comment"] = json!("Application events");
    let preview = resource
        .apply(
            &snapshot.definition,
            CatalogOptions {
                dry_run: true,
                expected_version: Some(snapshot.version.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(preview.version, snapshot.version);
    let applied = resource
        .apply(
            &snapshot.definition,
            CatalogOptions {
                expected_version: Some(preview.version),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(applied.after.unwrap()["future_option"], true);
    let conflict = resource
        .delete(CatalogOptions {
            expected_version: Some(snapshot.version),
            allow_destructive: true,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(conflict.kind(), ErrorKind::ConditionNotMatch);
    assert_eq!(conflict.code(), Some("precondition_failed"));
    assert_eq!(conflict.operation(), ErrorOperation::DeleteCatalog);
    assert!(!conflict.is_retryable());
    assert_eq!(
        conflict.catalog_outcome(),
        Some(CatalogMutationOutcome::Rejected)
    );
    let deleted = resource
        .delete(CatalogOptions {
            expected_version: Some(applied.version),
            allow_destructive: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(deleted.after.is_none());
    let requests = server.received();
    assert_eq!(requests.len(), 6);
    for request in requests {
        assert_eq!(request.headers["x-scopedb-client"], EXPECTED_CLIENT);
    }
}

#[tokio::test]
async fn catalog_transport_failures_distinguish_reads_from_writes() {
    let mut server = Server::start(|_| async { None }).await;
    let table = server.client().table("events");
    let read = table.catalog().get().await.unwrap_err();
    assert!(read.is_retryable());
    let write = table
        .catalog()
        .delete(CatalogOptions::default())
        .await
        .unwrap_err();
    assert_eq!(
        write.catalog_outcome(),
        Some(CatalogMutationOutcome::Unknown)
    );
    assert!(!write.is_retryable());
    assert!(write.code().is_none());
    assert_eq!(server.received().len(), 2);
}

#[tokio::test]
async fn finite_write_reports_partial_delivery_and_original_row_indexes() {
    for policy in [AppendFailurePolicy::Stop, AppendFailurePolicy::Continue] {
        let mut server = Server::start(|request| async move {
            if request.body.starts_with(r#"{"id":2}"#) {
                Some(Reply::json(
                    400,
                    json!({"error": {"code": "bad_request", "message": "bad id"}}),
                ))
            } else {
                Some(Reply::committed(&request))
            }
        })
        .await;
        let writer = server
            .client()
            .table("events")
            .append_writer()
            .max_batch_rows(2)
            .max_concurrent_batches(1)
            .failure_policy(policy)
            .build()
            .unwrap();
        let rows: Vec<_> = (0..6).map(|id| json!({"id": id})).collect();
        let error = writer.write(&rows).await.unwrap_err();
        assert!(!error.is_retryable());
        let report = error.append_write_report().unwrap();
        assert_eq!(report.outcome(), AppendDeliveryOutcome::Partial);
        let batch = &report.batches()[1];
        let rejected = batch.result().as_ref().unwrap_err();
        assert_eq!(rejected.code(), Some("bad_request"));
        assert_eq!(
            rejected.append_details().unwrap().status,
            AppendOutcome::Failed
        );
        assert_eq!(batch.input_index(1), Some(3));
        if policy == AppendFailurePolicy::Stop {
            assert_eq!(report.committed_rows(), 2);
            assert_eq!(report.unsubmitted(), 4..6);
        } else {
            assert_eq!(report.committed_rows(), 4);
            assert!(report.unsubmitted().is_empty());
        }
        assert_eq!(server.received().len(), report.batches().len());
    }
}

#[tokio::test]
async fn finite_write_local_failure_keeps_buffered_input_unsubmitted() {
    let mut server = Server::start(|request| async move { Some(Reply::committed(&request)) }).await;
    let writer = server
        .client()
        .table("events")
        .append_writer()
        .max_batch_rows(2)
        .max_concurrent_batches(1)
        .build()
        .unwrap();
    async fn write(writer: &AppendWriter) -> Result<(), Error> {
        let _report = writer
            .write(&[
                json!({"id": 0}),
                json!({"id": 1}),
                json!({"id": 2}),
                json!([3]),
            ])
            .await?;
        Ok(())
    }
    let error = write(&writer).await.unwrap_err();
    assert_eq!(error.append_input_index(), Some(3));
    let report = error.append_write_report().unwrap();
    assert_eq!(report.committed_rows(), 2);
    assert_eq!(report.unsubmitted(), 2..4);
    assert_eq!(server.received().len(), 1);
}

#[tokio::test]
async fn replay_policy_preserves_earlier_ambiguous_outcomes() {
    for replay in [false, true] {
        let attempts = Arc::new(AtomicUsize::new(0));
        let mut server = Server::start(move |_| {
            let attempt = attempts.fetch_add(1, Ordering::SeqCst);
            async move {
                if attempt == 0 {
                    None
                } else {
                    Some(Reply::json(
                        400,
                        json!({"error": {"code": "bad_request", "message": "last rejection"}}),
                    ))
                }
            }
        })
        .await;
        let writer = server
            .client()
            .table("events")
            .append_writer()
            .max_retries(1)
            .initial_backoff(Duration::ZERO)
            .retry_ambiguous(replay)
            .build()
            .unwrap();
        let error = writer.write(&[json!({"id": 1})]).await.unwrap_err();
        let report = error.append_write_report().unwrap();
        assert_eq!(report.outcome(), AppendDeliveryOutcome::Ambiguous);
        assert_eq!(report.batches()[0].retries(), usize::from(replay));
        assert!(!error.is_retryable());
        if replay {
            assert_eq!(error.code(), Some("bad_request"));
        }
        assert_eq!(server.received().len(), 1 + usize::from(replay));
    }
}

#[tokio::test]
async fn bulk_admission_failure_leaves_its_prefix_owned_by_the_stream() {
    let server = Server::start(|request| async move { Some(Reply::committed(&request)) }).await;
    let stream = server
        .client()
        .table("events")
        .append_stream()
        .build()
        .unwrap();
    let error = stream
        .send_all([json!({"id": 1}), json!([2]), json!({"id": 3})])
        .await
        .unwrap_err();
    assert_eq!(error.append_admission().unwrap().accepted_rows, 1);
    stream.try_send(&json!({"id": 4})).unwrap();
    assert_eq!(stream.shutdown().await.unwrap().committed_rows, 2);
}

#[tokio::test]
async fn continue_stream_retries_transient_rejections_and_reports_losses() {
    let first = Arc::new(AtomicBool::new(true));
    let mut server = Server::start(move |request| {
        let first = first.clone();
        async move {
            if request.json()["id"] == 1 {
                Some(Reply::json(
                    400,
                    json!({"error": {"code": "bad_request", "message": "bad row"}}),
                ))
            } else if first.swap(false, Ordering::SeqCst) {
                Some(Reply::json(
                    429,
                    json!({"error": {"code": "too_many_requests", "message": "busy"}}),
                ))
            } else {
                Some(Reply::committed(&request))
            }
        }
    })
    .await;
    let stream = server
        .client()
        .table("events")
        .append_stream()
        .max_batch_rows(1)
        .max_concurrent_batches(1)
        .max_retries(1)
        .initial_backoff(Duration::ZERO)
        .failure_policy(AppendFailurePolicy::Continue)
        .build()
        .unwrap();
    stream
        .send_all((0..3).map(|id| json!({"id": id})))
        .await
        .unwrap();
    let report = stream.shutdown().await.unwrap();
    assert_eq!(report.outcome, AppendDeliveryOutcome::Partial);
    assert_eq!(report.committed_rows, 2);
    assert_eq!(report.failed_rows, 1);
    assert_eq!(report.retries, 1);
    assert_eq!(server.received().len(), 4);
}

#[tokio::test]
async fn stopped_stream_settles_concurrent_requests_for_all_waiters() {
    let (reject, rejected) = watch::channel(false);
    let (commit, committed) = watch::channel(false);
    let failure = Arc::new(Notify::new());
    let mut server = Server::start(move |request| {
        let mut rejected = rejected.clone();
        let mut committed = committed.clone();
        async move {
            if request.json()["id"] == 0 {
                rejected.wait_for(|ready| *ready).await.unwrap();
                Some(Reply::json(
                    400,
                    json!({"error": {"code": "bad_request", "message": "bad row"}}),
                ))
            } else {
                committed.wait_for(|ready| *ready).await.unwrap();
                Some(Reply::committed(&request))
            }
        }
    })
    .await;
    let stream = server
        .client()
        .table("events")
        .append_stream()
        .max_batch_rows(1)
        .max_concurrent_batches(2)
        .on_batch_failure({
            let failure = failure.clone();
            move |_| failure.notify_one()
        })
        .build()
        .unwrap();
    stream
        .send_all([json!({"id": 0}), json!({"id": 1})])
        .await
        .unwrap();
    let producer = stream.clone();
    let shutdown = tokio::spawn(async move { producer.shutdown().await });
    server.next().await;
    server.next().await;
    reject.send(true).unwrap();
    failure.notified().await;
    assert_eq!(
        stream.send(&json!({"id": 2})).await.unwrap_err().kind(),
        ErrorKind::Closed
    );
    commit.send(true).unwrap();
    let first = shutdown.await.unwrap().unwrap_err();
    let second = stream.flush().await.unwrap_err();
    let report = first.append_delivery_report().unwrap();
    assert_eq!(report.outcome, AppendDeliveryOutcome::Partial);
    assert_eq!(report.committed_rows, 1);
    assert_eq!(report.failed_rows, 1);
    assert_eq!(second.append_delivery_report().unwrap(), report);
}

#[tokio::test]
async fn cancellation_while_waiting_for_http_response_stops_finite_delivery() {
    let (release, blocked) = watch::channel(false);
    let mut server = Server::start(move |request| {
        let mut blocked = blocked.clone();
        async move {
            if request.json()["id"] == 0 {
                blocked.wait_for(|ready| *ready).await.unwrap();
                Some(Reply::json(
                    429,
                    json!({"error": {"code": "too_many_requests", "message": "busy"}}),
                ))
            } else {
                Some(Reply::committed(&request))
            }
        }
    })
    .await;
    let writer = server
        .client()
        .table("events")
        .append_writer()
        .max_batch_rows(1)
        .max_concurrent_batches(1)
        .initial_backoff(Duration::ZERO)
        .build()
        .unwrap();
    let task = tokio::spawn({
        let writer = writer.clone();
        async move { writer.write(&[json!({"id": 0}), json!({"id": 1})]).await }
    });
    assert_eq!(server.next().await.json()["id"], 0);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    release.send(true).unwrap();
    assert_eq!(
        writer
            .write(&[json!({"id": 9})])
            .await
            .unwrap()
            .committed_rows(),
        1
    );
    assert_eq!(server.next().await.json()["id"], 9);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), server.next())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn response_body_timeout_is_ambiguous_and_is_not_replayed() {
    let (release, blocked) = watch::channel(false);
    let mut server = Server::start(move |request| {
        let blocked = blocked.clone();
        async move { Some(Reply::committed(&request).hold_body(blocked)) }
    })
    .await;
    let writer = server
        .client()
        .table("events")
        .append_writer()
        .attempt_timeout(Duration::from_millis(100))
        .retry_ambiguous(true)
        .build()
        .unwrap();
    let error = writer.write(&[json!({"id": 1})]).await.unwrap_err();
    let detail = error.write_details().unwrap();
    assert_eq!(detail.reason, WriteErrorReason::Timeout);
    assert_eq!(detail.outcome, AppendOutcome::Ambiguous);
    assert_eq!(
        error.http_status(),
        Some(scopedb_client::reqwest::StatusCode::OK)
    );
    assert_eq!(
        error.append_write_report().unwrap().batches()[0].retries(),
        0
    );
    assert!(!error.is_retryable());
    release.send(true).unwrap();
    assert_eq!(server.received().len(), 1);
}

#[tokio::test]
async fn statement_timeout_and_annotations_parse_defensively() {
    let failed_reply = |error: serde_json::Value| {
        let mut body = statement(json!(STATEMENT_ID), "failed");
        body["error"] = error;
        Reply::json(200, body)
    };
    let responses = Arc::new(Mutex::new(std::collections::VecDeque::from([
        failed_reply(json!({
            "code": "statement_timeout",
            "message": "statement is estimated to exceed its timeout",
            "details": {
                "timeout_seconds": 30.0,
                "estimated_seconds": 120.5
            }
        })),
        failed_reply(json!({
            "code": "statement_timeout",
            "message": "statement timed out",
            "details": { "timeout_seconds": 10.0 }
        })),
        failed_reply(json!({
            "code": "bad_request",
            "message": "unknown column",
            "details": {
                "annotations": [
                    { "start": 7, "end": 11, "message": "not found" }
                ]
            }
        })),
        failed_reply(json!({
            "code": "statement_timeout",
            "message": "malformed timeout details",
            "details": { "timeout_seconds": -1.0 }
        })),
    ])));
    let server = Server::start(move |_| {
        let reply = responses.lock().unwrap().pop_front();
        async move { reply }
    })
    .await;

    let estimated = server.client().query("SELECT 1").await.unwrap_err();
    assert_eq!(estimated.kind(), ErrorKind::Timeout);
    assert_eq!(estimated.operation(), ErrorOperation::ExecuteStatement);
    assert!(estimated.to_string().contains("called: wait_statement"));
    let timeout = estimated.statement_timeout().unwrap();
    assert_eq!(timeout.timeout, Duration::from_secs(30));
    assert_eq!(timeout.estimated, Some(Duration::from_millis(120_500)));

    let elapsed = server.client().query("SELECT 1").await.unwrap_err();
    let timeout = elapsed.statement_timeout().unwrap();
    assert_eq!(timeout.timeout, Duration::from_secs(10));
    assert_eq!(timeout.estimated, None);

    let syntax = server.client().query("SELECT oops").await.unwrap_err();
    assert_eq!(syntax.kind(), ErrorKind::InvalidInput);
    let annotations = syntax.diagnostic_annotations().unwrap();
    assert_eq!(annotations.len(), 1);
    assert_eq!(annotations[0].start, 7);
    assert_eq!(annotations[0].end, 11);
    assert_eq!(annotations[0].message, "not found");

    let malformed = server.client().query("SELECT 1").await.unwrap_err();
    assert_eq!(malformed.kind(), ErrorKind::Timeout);
    assert!(malformed.statement_details().is_some());
    assert!(malformed.statement_timeout().is_none());
}

#[tokio::test]
async fn append_respects_retry_after_floor_above_max_backoff() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let server = Server::start(move |request| {
        let attempt = attempts.fetch_add(1, Ordering::Relaxed);
        async move {
            if attempt == 0 {
                Some(
                    Reply::json(
                        429,
                        json!({ "error": { "code": "too_many_requests", "message": "busy" } }),
                    )
                    .header("retry-after", "1"),
                )
            } else {
                Some(Reply::committed(&request))
            }
        }
    })
    .await;
    let writer = server
        .client()
        .table("events")
        .append_writer()
        .initial_backoff(Duration::from_millis(5))
        .max_backoff(Duration::from_millis(10))
        .max_retries(1)
        .build()
        .unwrap();
    let started = std::time::Instant::now();
    let report = writer.write(&[json!({"id": 1})]).await.unwrap();
    assert_eq!(report.committed_rows(), 1);
    assert!(
        started.elapsed() >= Duration::from_millis(900),
        "Retry-After floor must not be clamped down to max_backoff"
    );
}

#[tokio::test]
async fn statement_wait_skips_sleep_after_server_long_poll_and_floors_fast_replies() {
    let calls = Arc::new(AtomicUsize::new(0));
    let starts = Arc::new(Mutex::new(Vec::new()));
    let reply_gaps = Arc::new(Mutex::new(Vec::new()));
    let last_reply = Arc::new(Mutex::new(None::<std::time::Instant>));
    let server = Server::start({
        let calls = Arc::clone(&calls);
        let starts = Arc::clone(&starts);
        let reply_gaps = Arc::clone(&reply_gaps);
        let last_reply = Arc::clone(&last_reply);
        move |_| {
            let calls = Arc::clone(&calls);
            let starts = Arc::clone(&starts);
            let reply_gaps = Arc::clone(&reply_gaps);
            let last_reply = Arc::clone(&last_reply);
            async move {
                let arrived = std::time::Instant::now();
                starts.lock().unwrap().push(arrived);
                if let Some(prev) = *last_reply.lock().unwrap() {
                    reply_gaps
                        .lock()
                        .unwrap()
                        .push(arrived.saturating_duration_since(prev));
                }
                let attempt = calls.fetch_add(1, Ordering::Relaxed);
                let reply = match attempt {
                    0..=1 => Reply::json(200, statement(STATEMENT_ID.into(), "running")),
                    2..=4 => {
                        tokio::time::sleep(Duration::from_millis(120)).await;
                        Reply::json(200, statement(STATEMENT_ID.into(), "running"))
                    }
                    _ => Reply::json(200, finished(STATEMENT_ID.into())),
                };
                *last_reply.lock().unwrap() = Some(std::time::Instant::now());
                Some(reply)
            }
        }
    })
    .await;

    let mut handle = server.client().statement_handle(STATEMENT_ID);
    let result = handle.wait().await.unwrap();
    assert_eq!(result.num_rows(), 2);
    let starts = starts.lock().unwrap().clone();
    let start_intervals: Vec<Duration> = starts
        .windows(2)
        .map(|pair| pair[1].saturating_duration_since(pair[0]))
        .collect();
    let reply_gaps = reply_gaps.lock().unwrap().clone();
    assert_eq!(start_intervals.len(), 5);
    for (index, interval) in start_intervals[..2].iter().enumerate() {
        assert!(
            *interval >= Duration::from_millis(90),
            "expected 100ms minimum poll interval on fast reply {index}, got interval={interval:?}"
        );
    }
    let long_poll_gap_total: Duration = reply_gaps[2..5].iter().copied().sum();
    assert!(
        long_poll_gap_total < Duration::from_millis(200),
        "expected immediate repolls after server long-polls, got reply_gaps={reply_gaps:?}"
    );
}
