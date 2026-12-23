// Copyright 2023 Greptime Team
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

use std::fs;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use reqwest::Client;
use serde_json::{Value, json};

use crate::query_regression_runner::measure::native_nonempty_rows;
use crate::query_regression_runner::model::{PromStore, PromqlRollupCache, RemoteWrite};
use crate::query_regression_runner::plan::normalized_remote_write;
use crate::query_regression_runner::sql::{
    extract_count_value, http_post_sql, native_promql_hint, sql_ident, sql_string, value_f64,
    value_u64,
};
use crate::query_regression_runner::{
    PrepareRemoteArgs, RemoteTarget, RenderRemoteConfigArgs, Result,
};

pub(super) async fn run_render_remote_config(args: RenderRemoteConfigArgs) -> Result<()> {
    let (_, remote) = normalized_remote_write(&args.fixture_generator, &args.case)?;
    fs::write(
        args.output,
        frontend_prom_config(&remote.prom_store, args.target)?,
    )?;
    Ok(())
}

/// Renders the frontend configuration of one target.
///
/// `[prom_store]` is identical for both targets, because both ingest the same
/// case. The base render writes no `[promql_rollup_cache]` table at all, so it
/// keeps the frontend default (disabled) and a case that sets
/// `candidate_promql_rollup_cache` compares an uncached base against a cached
/// candidate.
fn frontend_prom_config(prom: &PromStore, target: RemoteTarget) -> Result<String> {
    let mut text = format!(
        "[prom_store]\nenable = true\nwith_metric_engine = true\npending_rows_flush_interval = {}\nmax_batch_rows = {}\nmax_concurrent_flushes = {}\nworker_channel_capacity = {}\nmax_inflight_requests = {}\n",
        serde_json::to_string(&prom.pending_rows_flush_interval)?,
        prom.max_batch_rows,
        prom.max_concurrent_flushes,
        prom.worker_channel_capacity,
        prom.max_inflight_requests,
    );
    if let (RemoteTarget::Candidate, Some(cache)) = (target, &prom.candidate_promql_rollup_cache) {
        text.push_str(&render_promql_rollup_cache(cache)?);
    }
    Ok(text)
}

/// Renders the `[promql_rollup_cache]` table with the units the frontend parses.
///
/// Only the bounds the case sets are written, so every other value stays the
/// frontend's own default. Naming the table is what enables the cache.
fn render_promql_rollup_cache(cache: &PromqlRollupCache) -> Result<String> {
    let mut text = String::from("\n[promql_rollup_cache]\nenable = true\n");
    for (key, value) in [
        ("max_bytes", &cache.max_bytes),
        ("tail", &cache.tail),
        ("ttl", &cache.ttl),
    ] {
        if let Some(value) = value {
            text.push_str(&format!("{key} = {}\n", serde_json::to_string(value)?));
        }
    }
    Ok(text)
}

pub(super) async fn run_prepare_remote(args: PrepareRemoteArgs) -> Result<()> {
    if !args.http_timeout.is_finite() || args.http_timeout < 0.0 {
        return Err("--http-timeout must be a non-negative finite number".into());
    }
    let (case_path, remote) = normalized_remote_write(&args.fixture_generator, &args.case)?;
    let client = Client::builder()
        .timeout(Duration::from_secs_f64(args.http_timeout))
        .build()?;
    let base = prepare_remote_target(
        "base",
        args.base_http_port,
        &args.fixture_generator,
        &remote,
        &remote.base_setup_sql,
        &client,
    )
    .await?;
    let candidate = prepare_remote_target(
        "candidate",
        args.candidate_http_port,
        &args.fixture_generator,
        &remote,
        &remote.candidate_setup_sql,
        &client,
    )
    .await?;
    let report = json!({
        "case_path": case_path,
        "scenario": "prom_remote_write_then_query",
        "base": base,
        "candidate": candidate,
        "status": "ok",
    });
    let text = format!("{}\n", serde_json::to_string_pretty(&report)?);
    if let Some(path) = args.output {
        fs::write(path, &text)?;
    }
    print!("{text}");
    Ok(())
}

async fn prepare_remote_target(
    name: &str,
    port: u16,
    generator: &Path,
    remote: &RemoteWrite,
    setup_sql: &[String],
    client: &Client,
) -> Result<Value> {
    let create_database = http_post_sql(
        client,
        port,
        &format!(
            "CREATE DATABASE IF NOT EXISTS {}",
            sql_ident(&remote.database)
        ),
        "public",
    )
    .await;
    if !create_database["ok"].as_bool().unwrap_or(false) {
        return Err(format!(
            "CREATE DATABASE {} failed for {name}: {create_database}",
            remote.database
        )
        .into());
    }
    let setup = run_setup_sql(client, port, &remote.database, name, setup_sql).await?;
    let (remote_write, flushes) = ingest_remote_write(generator, port, remote, client).await?;
    let expected_rows = remote
        .series_count
        .checked_mul(remote.samples_per_series)
        .ok_or("expected remote-write row count overflows u64")?;
    let visibility = poll_expected_count(
        client,
        port,
        &remote.metric,
        &remote.database,
        expected_rows,
        remote.visibility_timeout_seconds,
    )
    .await?;
    let mut report = json!({
        "name": name,
        "create_database": create_database,
        "setup_sql": setup,
        "remote_write": remote_write,
        "flushes": flushes,
        "visibility": visibility,
        "status": "ok",
    });
    if let Some(window) = remote.compact_window_seconds {
        report["compaction"] =
            super::storage::compact_after_write(client, port, remote, window.get()).await?;
        let visibility = poll_expected_count(
            client,
            port,
            &remote.metric,
            &remote.database,
            expected_rows,
            remote.visibility_timeout_seconds,
        )
        .await?;
        report["compaction"]["visibility"] = visibility;
    }
    Ok(report)
}

async fn run_setup_sql(
    client: &Client,
    port: u16,
    database: &str,
    target: &str,
    setup_sql: &[String],
) -> Result<Vec<Value>> {
    let mut results = Vec::with_capacity(setup_sql.len());
    for (index, statement) in setup_sql.iter().enumerate() {
        let result = http_post_sql(client, port, statement, database).await;
        if !result["ok"].as_bool().unwrap_or(false) {
            return Err(format!(
                "setup SQL statement {} failed for {target}: {result}",
                index + 1
            )
            .into());
        }
        results.push(result);
    }
    Ok(results)
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SampleChunk {
    index: u64,
    offset: u64,
    samples_per_series: u64,
    start_unix_millis: i64,
}

async fn ingest_remote_write(
    generator: &Path,
    port: u16,
    remote: &RemoteWrite,
    client: &Client,
) -> Result<(Value, Vec<Value>)> {
    let Some(chunks) = sample_chunks(remote)? else {
        let remote_write = run_remote_write(generator, port, remote, None)?;
        let flush = flush_remote_table(client, port, remote, "final", None).await?;
        return Ok((remote_write, vec![flush]));
    };
    let mut results = Vec::with_capacity(chunks.len());
    let mut flushes = Vec::new();
    let scheduled_flushes = scheduled_flushes(&chunks, remote.flush_every_sample_chunks);
    for chunk in &chunks {
        let mut result = run_remote_write(generator, port, remote, Some(chunk))?;
        result
            .as_object_mut()
            .ok_or("remote-write result must be an object")?
            .extend([
                ("sample_offset".to_string(), json!(chunk.offset)),
                (
                    "samples_per_series".to_string(),
                    json!(chunk.samples_per_series),
                ),
                ("chunk_index".to_string(), json!(chunk.index)),
            ]);
        results.push(result);
        if let Some((_, reason)) = scheduled_flushes
            .iter()
            .find(|(index, _)| *index == chunk.index)
        {
            flushes
                .push(flush_remote_table(client, port, remote, reason, Some(chunk.index)).await?);
        }
    }
    Ok((
        json!({
            "status": "ok",
            "mode": "sample-chunked",
            "sample_chunk_size": remote.sample_chunk_size,
            "flush_every_sample_chunks": remote.flush_every_sample_chunks,
            "chunks": results,
            "aggregate": summarize_remote_chunks(&results),
        }),
        flushes,
    ))
}

fn sample_chunks(remote: &RemoteWrite) -> Result<Option<Vec<SampleChunk>>> {
    let Some(chunk_samples) = remote.sample_chunk_size else {
        return Ok(None);
    };
    if chunk_samples == 0 {
        return Err("scenario.remote_write.sample_chunk_size must be positive".into());
    }
    if remote.flush_every_sample_chunks == 0 {
        return Err("scenario.remote_write.flush_every_sample_chunks must be positive".into());
    }
    let mut chunks = Vec::new();
    let mut offset = 0;
    while offset < remote.samples_per_series {
        let samples_per_series = chunk_samples.min(remote.samples_per_series - offset);
        chunks.push(SampleChunk {
            index: chunks.len() as u64 + 1,
            offset,
            samples_per_series,
            start_unix_millis: remote.start_unix_millis + offset as i64 * remote.step_millis,
        });
        offset += samples_per_series;
    }
    Ok(Some(chunks))
}

fn scheduled_flushes(chunks: &[SampleChunk], flush_every: u64) -> Vec<(u64, &'static str)> {
    let mut scheduled = chunks
        .iter()
        .filter(|chunk| chunk.index % flush_every == 0)
        .map(|chunk| (chunk.index, "periodic"))
        .collect::<Vec<_>>();
    if let Some(chunk) = chunks.last()
        && chunk.index % flush_every != 0
    {
        scheduled.push((chunk.index, "final"));
    }
    scheduled
}

fn summarize_remote_chunks(chunks: &[Value]) -> Value {
    let mut rows = 0;
    let mut samples_written = 0;
    let mut batches = 0;
    let mut elapsed_seconds = 0.0;
    for chunk in chunks {
        let summary = chunk.get("summary").unwrap_or(&Value::Null);
        let chunk_rows = value_u64(summary.get("rows")).unwrap_or(0);
        rows += chunk_rows;
        samples_written += value_u64(summary.get("samples_written")).unwrap_or(chunk_rows);
        batches += value_u64(summary.get("batches")).unwrap_or(0);
        elapsed_seconds += value_f64(summary.get("elapsed_seconds"))
            .or_else(|| value_f64(chunk.get("elapsed_seconds")))
            .unwrap_or(0.0);
    }
    json!({ "rows": rows, "samples_written": samples_written, "batches": batches, "elapsed_seconds": elapsed_seconds })
}

fn run_remote_write(
    generator: &Path,
    port: u16,
    remote: &RemoteWrite,
    chunk: Option<&SampleChunk>,
) -> Result<Value> {
    let command = remote_write_command(generator, port, remote, chunk);
    let started = Instant::now();
    let output = Command::new(generator).args(&command[1..]).output()?;
    let elapsed_seconds = started.elapsed().as_secs_f64();
    let stdout = String::from_utf8_lossy(&output.stdout).to_string();
    let stderr = String::from_utf8_lossy(&output.stderr).to_string();
    if !output.status.success() {
        return Err(format!(
            "remote-write generator failed: command={command:?}, returncode={:?}, elapsed_seconds={elapsed_seconds:.3}, stderr={:.2000}",
            output.status.code(), stderr
        )
        .into());
    }
    let mut result = json!({
        "status": "ok",
        "command": command,
        "returncode": output.status.code(),
        "elapsed_seconds": elapsed_seconds,
        "stdout": stdout,
        "stderr": stderr,
    });
    let concurrent = concurrent_read_query(remote, chunk).is_some();
    match serde_json::from_str::<Value>(result["stdout"].as_str().unwrap_or_default()) {
        Ok(mut summary) => {
            if concurrent {
                let reads = summary
                    .as_object_mut()
                    .and_then(|summary| summary.remove("concurrent_reads"));
                result["concurrent_reads"] = compact_concurrent_reads(reads)?;
                result["stdout"] = Value::String(serde_json::to_string(&summary)?);
            }
            result["summary"] = summary;
        }
        Err(_) if concurrent => {
            return Err("remote-write generator concurrent-read output was not JSON".into());
        }
        Err(_) => result["summary_parse_error"] = result["stdout"].clone(),
    }
    Ok(result)
}

fn compact_concurrent_reads(reads: Option<Value>) -> Result<Value> {
    let Some(Value::Array(reads)) = reads else {
        return Err("remote-write generator reported no concurrent_reads".into());
    };
    if reads.len() != 2 {
        return Err(format!("expected 2 concurrent reads, got {}", reads.len()).into());
    }
    let mut compact = Vec::with_capacity(reads.len());
    for (index, read) in reads.iter().enumerate() {
        let latency_ms = value_f64(read.get("latency_ms"))
            .filter(|value| value.is_finite() && *value >= 0.0)
            .ok_or_else(|| format!("concurrent read {index} has invalid latency_ms"))?;
        let overlap_ms = value_f64(read.get("overlap_ms"))
            .filter(|value| value.is_finite() && *value > 0.0)
            .ok_or_else(|| format!("concurrent read {index} has no positive overlap_ms"))?;
        let response = read
            .get("response")
            .filter(|response| !response.is_null())
            .ok_or_else(|| format!("concurrent read {index} has no response"))?;
        if let Some(error) = response.get("error").filter(|error| !error.is_null()) {
            return Err(format!("concurrent read {index} failed: {error}").into());
        }
        let total_rows = native_nonempty_rows(response)
            .map_err(|reason| format!("concurrent read {index}: {reason}"))?;
        compact.push(
            json!({"latency_ms": latency_ms, "overlap_ms": overlap_ms, "total_rows": total_rows}),
        );
    }
    Ok(Value::Array(compact))
}

fn concurrent_read_query<'a>(
    remote: &'a RemoteWrite,
    chunk: Option<&SampleChunk>,
) -> Option<&'a str> {
    remote
        .concurrent_read_query
        .as_deref()
        .filter(|_| chunk.is_some_and(|chunk| chunk.index > 1))
}

fn remote_write_command(
    generator: &Path,
    port: u16,
    remote: &RemoteWrite,
    chunk: Option<&SampleChunk>,
) -> Vec<String> {
    let (samples_per_series, start_unix_millis, sample_offset, total_samples_per_series) = chunk
        .map(|chunk| {
            (
                chunk.samples_per_series,
                chunk.start_unix_millis,
                Some(chunk.offset),
                Some(remote.samples_per_series),
            )
        })
        .unwrap_or((
            remote.samples_per_series,
            remote.start_unix_millis,
            None,
            None,
        ));
    let mut command = vec![
        generator.to_string_lossy().to_string(),
        "prom-remote-write".to_string(),
        "--endpoint".to_string(),
        format!("http://127.0.0.1:{port}/v1/prometheus/write"),
        "--database".to_string(),
        remote.database.clone(),
        "--metric".to_string(),
        remote.metric.clone(),
        "--physical-table".to_string(),
        remote.physical_table.clone(),
        "--series-count".to_string(),
        remote.series_count.to_string(),
        "--samples-per-series".to_string(),
        samples_per_series.to_string(),
        "--start-unix-millis".to_string(),
        start_unix_millis.to_string(),
        "--step-millis".to_string(),
        remote.step_millis.to_string(),
        "--chunk-series-count".to_string(),
        remote.chunk_series_count.to_string(),
        "--timeout-seconds".to_string(),
        remote.timeout_seconds.to_string(),
        "--value-pattern".to_string(),
        remote.value.pattern.clone(),
        "--value-base".to_string(),
        json_number(remote.value.base),
        "--value-step".to_string(),
        json_number(remote.value.step),
        "--value-cardinality".to_string(),
        remote.value.cardinality.to_string(),
        "--value-seed".to_string(),
        remote.value.seed.to_string(),
        "--value-run-length".to_string(),
        remote.value.run_length.to_string(),
        "--value-stall-every".to_string(),
        remote.value.stall_every.to_string(),
        "--value-stall-length".to_string(),
        remote.value.stall_length.to_string(),
        "--value-mixed-every".to_string(),
        remote.value.mixed_every.to_string(),
    ];
    if let Some(sample_offset) = sample_offset {
        command.extend([
            "--value-sample-offset".to_string(),
            sample_offset.to_string(),
        ]);
    }
    if let Some(total_samples_per_series) = total_samples_per_series {
        command.extend([
            "--value-total-samples-per-series".to_string(),
            total_samples_per_series.to_string(),
        ]);
    }
    if let Some(query) = concurrent_read_query(remote, chunk) {
        command.extend([
            "--concurrent-read-query".to_string(),
            query.to_string(),
            "--concurrent-read-url".to_string(),
            format!("http://127.0.0.1:{port}/v1/sql"),
            "--concurrent-read-hints".to_string(),
            native_promql_hint(),
        ]);
    }
    command
}

async fn flush_remote_table(
    client: &Client,
    port: u16,
    remote: &RemoteWrite,
    reason: &str,
    chunk_index: Option<u64>,
) -> Result<Value> {
    let mut result = http_post_sql(
        client,
        port,
        &format!("ADMIN FLUSH_TABLE({})", sql_string(&remote.physical_table)),
        &remote.database,
    )
    .await;
    if !result["ok"].as_bool().unwrap_or(false) {
        return Err(format!(
            "ADMIN FLUSH_TABLE {} failed: {result}",
            remote.physical_table
        )
        .into());
    }
    result
        .as_object_mut()
        .ok_or("flush result must be an object")?
        .extend([
            ("physical_table".to_string(), json!(remote.physical_table)),
            ("reason".to_string(), json!(reason)),
            ("chunk_index".to_string(), json!(chunk_index)),
        ]);
    Ok(result)
}

async fn poll_expected_count(
    client: &Client,
    port: u16,
    table_name: &str,
    database: &str,
    expected_rows: u64,
    visibility_timeout_seconds: u64,
) -> Result<Value> {
    let sql = format!("SELECT count(*) FROM {}", sql_ident(table_name));
    let deadline = Instant::now() + Duration::from_secs(visibility_timeout_seconds);
    let mut attempts = 0;
    loop {
        attempts += 1;
        let mut result = http_post_sql(client, port, &sql, database).await;
        let observed_rows = extract_count_value(&result);
        let row_count_ok =
            result["ok"].as_bool().unwrap_or(false) && observed_rows == Some(expected_rows);
        result
            .as_object_mut()
            .ok_or("count result must be an object")?
            .extend([
                ("expected_rows".to_string(), json!(expected_rows)),
                ("observed_rows".to_string(), json!(observed_rows)),
                ("attempts".to_string(), json!(attempts)),
                ("row_count_ok".to_string(), json!(row_count_ok)),
            ]);
        if row_count_ok {
            return Ok(result);
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "expected {expected_rows} rows but observed {observed_rows:?} after {attempts} attempts"
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

fn json_number(value: f64) -> String {
    serde_json::to_string(&value).unwrap_or_else(|_| value.to_string())
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    use super::*;
    use crate::query_regression_runner::model::{PromStore, RemoteValue};

    fn prom_store(candidate_promql_rollup_cache: Option<PromqlRollupCache>) -> PromStore {
        PromStore {
            pending_rows_flush_interval: "1s".to_string(),
            max_batch_rows: 100_000,
            max_concurrent_flushes: 256,
            worker_channel_capacity: 65_536,
            max_inflight_requests: 3_000,
            candidate_promql_rollup_cache,
        }
    }

    #[test]
    fn renders_prom_store_alone_when_no_rollup_cache_is_configured() {
        let config = frontend_prom_config(&prom_store(None), RemoteTarget::Base).unwrap();
        assert_eq!(
            "[prom_store]\nenable = true\nwith_metric_engine = true\n\
             pending_rows_flush_interval = \"1s\"\nmax_batch_rows = 100000\n\
             max_concurrent_flushes = 256\nworker_channel_capacity = 65536\n\
             max_inflight_requests = 3000\n",
            config
        );
        assert_eq!(
            config,
            frontend_prom_config(&prom_store(None), RemoteTarget::Candidate).unwrap()
        );
    }

    #[test]
    fn the_runner_reads_the_fixture_rollup_cache_json_without_defaults() {
        // The plan JSON the query_perf_fixture test pins, read as the runner does.
        let cache: PromqlRollupCache =
            serde_json::from_str(r#"{"max_bytes":"256MB","tail":"0s","ttl":"1h"}"#).unwrap();
        assert_eq!(Some("256MB"), cache.max_bytes.as_deref());
        assert_eq!(Some("0s"), cache.tail.as_deref());
        assert_eq!(Some("1h"), cache.ttl.as_deref());

        let cache: PromqlRollupCache =
            serde_json::from_str(r#"{"max_bytes":null,"tail":"0s","ttl":"1h"}"#).unwrap();
        assert_eq!(None, cache.max_bytes);
        assert_eq!(
            Some("0s"),
            cache.tail.as_deref(),
            "not the frontend default"
        );
        assert_eq!(Some("1h"), cache.ttl.as_deref());
    }

    #[test]
    fn the_candidate_render_writes_only_the_bounds_the_case_sets() {
        let store = prom_store(Some(
            serde_json::from_str(r#"{"max_bytes":null,"tail":"0s","ttl":"1h"}"#).unwrap(),
        ));
        let base = frontend_prom_config(&store, RemoteTarget::Base).unwrap();
        assert!(!base.contains("[promql_rollup_cache]"));

        let candidate = frontend_prom_config(&store, RemoteTarget::Candidate).unwrap();
        assert!(
            candidate
                .ends_with("\n[promql_rollup_cache]\nenable = true\ntail = \"0s\"\nttl = \"1h\"\n"),
            "{candidate}"
        );
    }

    async fn read_http_request(stream: &mut TcpStream) -> Vec<u8> {
        let mut request = Vec::new();
        let mut chunk = [0; 1024];
        loop {
            let read = stream.read(&mut chunk).await.unwrap();
            assert_ne!(
                read, 0,
                "HTTP client closed request before sending its body"
            );
            request.extend_from_slice(&chunk[..read]);
            let Some(header_end) = request.windows(4).position(|window| window == b"\r\n\r\n")
            else {
                continue;
            };
            let headers = std::str::from_utf8(&request[..header_end]).unwrap();
            let content_length = headers
                .lines()
                .find_map(|line| line.strip_prefix("content-length: "))
                .or_else(|| {
                    headers
                        .lines()
                        .find_map(|line| line.strip_prefix("Content-Length: "))
                })
                .unwrap()
                .parse::<usize>()
                .unwrap();
            if request.len() >= header_end + 4 + content_length {
                return request;
            }
        }
    }

    async fn spawn_sql_server(
        responses: Vec<String>,
    ) -> (u16, tokio::task::JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let mut requests = Vec::with_capacity(responses.len());
            for body in responses {
                let (mut stream, _) = listener.accept().await.unwrap();
                let request = read_http_request(&mut stream).await;
                requests.push(String::from_utf8(request).unwrap());
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                     Connection: close\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
            }
            requests
        });
        (port, server)
    }

    #[tokio::test]
    async fn setup_sql_runs_in_order_with_configured_database() {
        let (port, server) = spawn_sql_server(vec!["{\"code\":0}".to_string(); 2]).await;
        let client = Client::new();
        let setup = vec![
            "CREATE TABLE physical (ts TIMESTAMP TIME INDEX) ENGINE=metric".to_string(),
            "ALTER TABLE physical SET 'compaction.twcs.trigger_file_num'='100'".to_string(),
        ];

        let results = run_setup_sql(&client, port, "perf", "candidate", &setup)
            .await
            .unwrap();

        assert_eq!(results.len(), 2);
        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests[0].contains("db=perf"));
        assert!(requests[0].contains("sql=CREATE"));
        assert!(requests[1].contains("db=perf"));
        assert!(requests[1].contains("sql=ALTER"));
    }

    #[tokio::test]
    async fn setup_sql_stops_at_the_failing_statement() {
        let (port, server) =
            spawn_sql_server(vec!["{\"code\":0}".to_string(), "{\"code\":1}".to_string()]).await;
        let client = Client::new();
        let setup = vec![
            "CREATE TABLE physical (ts TIMESTAMP TIME INDEX) ENGINE=metric".to_string(),
            "invalid SQL".to_string(),
            "ALTER TABLE physical SET 'compaction.twcs.trigger_file_num'='100'".to_string(),
        ];

        let error = run_setup_sql(&client, port, "perf", "base", &setup)
            .await
            .unwrap_err();

        assert!(error.to_string().contains("statement 2 failed for base"));
        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests[1].contains("sql=invalid+SQL"));
    }

    fn remote_write() -> RemoteWrite {
        RemoteWrite {
            database: "public".to_string(),
            metric: "metric".to_string(),
            physical_table: "physical".to_string(),
            expected_sst_format: None,
            series_count: 2,
            samples_per_series: 5,
            start_unix_millis: 100,
            step_millis: 10,
            chunk_series_count: 1,
            timeout_seconds: 60,
            sample_chunk_size: Some(2),
            flush_every_sample_chunks: 2,
            visibility_timeout_seconds: 30,
            base_setup_sql: Vec::new(),
            candidate_setup_sql: Vec::new(),
            concurrent_read_query: None,
            compact_window_seconds: None,
            prom_store: PromStore {
                pending_rows_flush_interval: "1s".to_string(),
                max_batch_rows: 1,
                max_concurrent_flushes: 1,
                worker_channel_capacity: 1,
                max_inflight_requests: 1,
                candidate_promql_rollup_cache: None,
            },
            value: RemoteValue {
                pattern: "linear".to_string(),
                base: 0.0,
                step: 1.0,
                cardinality: 1,
                seed: 0,
                run_length: 1,
                stall_every: 0,
                stall_length: 0,
                mixed_every: 0,
            },
            storage: None,
            read_bench: None,
        }
    }

    #[test]
    fn schedules_remote_sample_chunks_and_flushes() {
        let remote = remote_write();
        let chunks = sample_chunks(&remote).unwrap().unwrap();
        assert_eq!(
            chunks,
            vec![
                SampleChunk {
                    index: 1,
                    offset: 0,
                    samples_per_series: 2,
                    start_unix_millis: 100,
                },
                SampleChunk {
                    index: 2,
                    offset: 2,
                    samples_per_series: 2,
                    start_unix_millis: 120,
                },
                SampleChunk {
                    index: 3,
                    offset: 4,
                    samples_per_series: 1,
                    start_unix_millis: 140,
                },
            ]
        );
        assert_eq!(
            scheduled_flushes(&chunks, remote.flush_every_sample_chunks),
            vec![(2, "periodic"), (3, "final")]
        );
    }

    #[test]
    fn concurrent_read_command_args_are_opt_in() {
        let mut remote = remote_write();
        let query = "TQL ANALYZE VERBOSE FORMAT JSON (0, 10, '5s') m";
        remote.concurrent_read_query = Some(query.to_string());
        let chunks = sample_chunks(&remote).unwrap().unwrap();
        let path = std::path::Path::new("fixture");
        let plain = remote_write_command(path, 4000, &remote, Some(&chunks[0]));
        assert!(!plain.iter().any(|arg| arg.starts_with("--concurrent-read")));
        let args = remote_write_command(path, 4000, &remote, Some(&chunks[1]));
        let value = |flag: &str| args[args.iter().position(|arg| arg == flag).unwrap() + 1].clone();
        assert_eq!(value("--concurrent-read-query"), query);
        assert_eq!(
            value("--concurrent-read-url"),
            "http://127.0.0.1:4000/v1/sql"
        );
        assert_eq!(value("--concurrent-read-hints"), native_promql_hint());
    }

    fn body(rows: &str) -> Value {
        plan_body("FusedSeriesExec", rows)
    }

    fn plan_body(plan: &str, rows: &str) -> Value {
        let plan = json!({"name": plan, "children": []});
        json!({"data": [
            {"stage": 0, "node": 0, "plan": plan.to_string()},
            {"plan": rows},
        ]})
    }

    fn read(latency_ms: f64, overlap_ms: f64, response: Value) -> Value {
        json!({"latency_ms": latency_ms, "overlap_ms": overlap_ms, "response": response})
    }

    #[test]
    fn concurrent_reads_compact_to_native_non_empty_results() {
        let compact = compact_concurrent_reads(Some(json!([
            read(5.0, 4.0, body("Total rows: 8192")),
            read(6.0, 3.0, body("Total rows: 128")),
        ])))
        .unwrap();
        assert_eq!(
            json!([
                {"latency_ms": 5.0, "overlap_ms": 4.0, "total_rows": 8192},
                {"latency_ms": 6.0, "overlap_ms": 3.0, "total_rows": 128},
            ]),
            compact
        );
        let native = || read(1.0, 1.0, body("Total rows: 4"));
        let with = |read: Value| Some(json!([read, native()]));
        let reject = |name: &str, reads: Option<Value>| {
            assert!(compact_concurrent_reads(reads).is_err(), "{name}");
        };
        reject("missing", None);
        reject("single", Some(json!([native()])));
        reject("no response", with(read(1.0, 1.0, Value::Null)));
        reject("bad latency", with(read(-1.0, 1.0, body("Total rows: 4"))));
        reject("no overlap", with(read(1.0, 0.0, body("Total rows: 4"))));
        reject(
            "response error",
            with(read(1.0, 1.0, json!({"error": "boom"}))),
        );
        reject(
            "legacy route",
            with(read(1.0, 1.0, plan_body("MergeScanExec", "Total rows: 4"))),
        );
        reject("zero rows", with(read(1.0, 1.0, body("Total rows: 0"))));
    }
}
