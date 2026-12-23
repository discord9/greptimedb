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

use std::ffi::OsStr;
use std::fs;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::time::Instant;

use serde_json::{Value, json};

use crate::query_regression_runner::Result;
use crate::query_regression_runner::model::{ExpectedSstFormat, StorageConfig};
use crate::query_regression_runner::sql::{value_f64, value_u64};

#[derive(Default)]
struct SstBytes {
    samples: u64,
    series: u64,
    parquet: u64,
    puffin: u64,
}

pub(super) fn inspect_sst_files(
    data_home: &Path,
    database: &str,
    expected: ExpectedSstFormat,
) -> Result<Value> {
    let root = sst_files_root(data_home, database)?;
    let bytes = count_sst_bytes(data_home, &root)?;
    let matched = match expected {
        ExpectedSstFormat::Narthex => bytes.samples > 0 && bytes.series > 0 && bytes.parquet == 0,
        ExpectedSstFormat::Flat => bytes.parquet > 0 && bytes.samples == 0 && bytes.series == 0,
    };
    let total_bytes = bytes.samples + bytes.series + bytes.parquet + bytes.puffin;
    let expected_format = serde_json::to_value(expected)?;
    let reason = if matched {
        None
    } else {
        Some(format!(
            "expected {} SSTs under {}, found samples={} series={} parquet={} puffin={} bytes",
            expected_format.as_str().unwrap_or_default(),
            root.display(),
            bytes.samples,
            bytes.series,
            bytes.parquet,
            bytes.puffin,
        ))
    };
    let mut report = json!({
        "status": if matched { "ok" } else { "failed" },
        "expected_format": expected_format,
        "samples_bytes": bytes.samples,
        "series_bytes": bytes.series,
        "parquet_bytes": bytes.parquet,
        "puffin_bytes": bytes.puffin,
        "total_bytes": total_bytes,
    });
    if let Some(reason) = reason {
        report["reason"] = json!(reason);
    }
    Ok(report)
}

fn sst_files_root(data_home: &Path, database: &str) -> Result<PathBuf> {
    let mut components = Path::new(database).components();
    let single_name = matches!(components.next(), Some(Component::Normal(_)))
        && components.next().is_none()
        && !database.contains('/')
        && !database.contains('\\')
        && !database.contains('\0');
    if !single_name {
        return Err(format!(
            "database {database:?} must be a single path component under data_home"
        )
        .into());
    }
    Ok(data_home.join("data").join("greptime").join(database))
}

fn count_sst_bytes(data_home: &Path, root: &Path) -> Result<SstBytes> {
    let metadata = match fs::symlink_metadata(root) {
        Ok(metadata) => metadata,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(SstBytes::default()),
        Err(err) => return Err(format!("failed to stat {}: {err}", root.display()).into()),
    };
    if metadata.file_type().is_symlink() {
        return Err(format!("SST directory {} must not be a symlink", root.display()).into());
    }
    if !metadata.is_dir() {
        return Ok(SstBytes::default());
    }
    let canonical_home = data_home
        .canonicalize()
        .map_err(|err| format!("failed to resolve data_home {}: {err}", data_home.display()))?;
    let canonical_root = root
        .canonicalize()
        .map_err(|err| format!("failed to resolve SST directory {}: {err}", root.display()))?;
    if !canonical_root.starts_with(&canonical_home) {
        return Err(format!(
            "SST directory {} escapes data_home {}",
            canonical_root.display(),
            canonical_home.display()
        )
        .into());
    }
    let mut totals = SstBytes::default();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        let entries =
            fs::read_dir(&dir).map_err(|err| format!("failed to read {}: {err}", dir.display()))?;
        for entry in entries {
            let entry = entry.map_err(|err| format!("failed to read {}: {err}", dir.display()))?;
            let file_type = entry.file_type()?;
            if file_type.is_dir() {
                if entry.file_name().as_os_str() != OsStr::new("metadata") {
                    pending.push(entry.path());
                }
                continue;
            }
            if !file_type.is_file() {
                continue;
            }
            let size = entry.metadata()?.len();
            match entry.path().extension().and_then(OsStr::to_str) {
                Some("samples") => totals.samples += size,
                Some("series") => totals.series += size,
                Some("parquet") => totals.parquet += size,
                Some("puffin") => totals.puffin += size,
                _ => {}
            }
        }
    }
    Ok(totals)
}

pub(super) fn run_storage_inspection(
    generator: &Path,
    data_home: &Path,
    destination: Option<&Path>,
    storage: &StorageConfig,
) -> Result<Value> {
    let mut command = vec![
        generator.to_string_lossy().to_string(),
        "inspect-footer".to_string(),
        "--column".to_string(),
        storage.column.clone(),
    ];
    let root = if let Some(destination) = destination {
        command.push("--destination".to_string());
        command.push(destination.to_string_lossy().to_string());
        data_home.to_path_buf()
    } else {
        let root = storage
            .root_suffix
            .as_deref()
            .map_or_else(|| data_home.to_path_buf(), |suffix| data_home.join(suffix));
        command.push("--root".to_string());
        command.push(root.to_string_lossy().to_string());
        root
    };
    if storage.include_metadata_files {
        command.push("--include-metadata-files".to_string());
    }
    let started = Instant::now();
    let output = Command::new(generator).args(&command[1..]).output()?;
    let elapsed_seconds = started.elapsed().as_secs_f64();
    let stdout = String::from_utf8_lossy(&output.stdout).to_string();
    let stderr = String::from_utf8_lossy(&output.stderr).to_string();
    if !output.status.success() {
        return Err(format!(
            "storage inspector failed: command={command:?}, returncode={:?}, elapsed_seconds={elapsed_seconds:.3}, stderr={:.2000}",
            output.status.code(), stderr
        )
        .into());
    }
    let mut result = json!({
        "status": "ok",
        "command": command,
        "root": root,
        "returncode": output.status.code(),
        "elapsed_seconds": elapsed_seconds,
        "stdout": stdout,
        "stderr": stderr,
    });
    match serde_json::from_str(result["stdout"].as_str().unwrap_or_default()) {
        Ok(summary) => result["summary"] = summary,
        Err(_) => {
            result["summary_parse_error"] = result["stdout"].clone();
            result["status"] = json!("failed");
        }
    }
    Ok(result)
}

fn storage_summary(inspection: &Value) -> Value {
    inspection
        .get("summary")
        .and_then(|summary| summary.get("summary"))
        .filter(|summary| summary.is_object())
        .cloned()
        .unwrap_or_else(|| json!({}))
}

pub(super) fn enforce_storage_thresholds(
    storage: &StorageConfig,
    base_inspection: &Value,
    candidate_inspection: &Value,
) -> Vec<Value> {
    let base = storage_summary(base_inspection);
    let candidate = storage_summary(candidate_inspection);
    let targets = [("base", &base), ("candidate", &candidate)];
    let mut results = Vec::new();
    for (threshold, field, limit) in [
        ("min_files", "file_count", storage.min_files),
        (
            "min_files_with_column",
            "files_with_column",
            storage.min_files_with_column,
        ),
    ] {
        for (target, summary) in &targets {
            let actual = summary.get(field).cloned().unwrap_or(Value::Null);
            let ok = value_u64(Some(&actual)).is_some_and(|actual| actual >= limit);
            results.push(json!({ "target": target, "threshold": threshold, "status": if ok { "passed" } else { "failed" }, "actual": actual, "limit": limit }));
        }
    }
    for (threshold, field, limit) in [
        (
            "max_total_file_size_bytes",
            "total_file_size",
            storage.max_total_file_size_bytes,
        ),
        (
            "max_column_compressed_size_bytes",
            "column_compressed_size",
            storage.max_column_compressed_size_bytes,
        ),
        (
            "max_column_uncompressed_size_bytes",
            "column_uncompressed_size",
            storage.max_column_uncompressed_size_bytes,
        ),
    ] {
        let Some(limit) = limit else { continue };
        for (target, summary) in &targets {
            let actual = summary.get(field).cloned().unwrap_or(Value::Null);
            let ok = value_f64(Some(&actual)).is_some_and(|actual| actual <= limit as f64);
            results.push(json!({ "target": target, "threshold": threshold, "status": if ok { "passed" } else { "failed" }, "actual": actual, "limit": limit }));
        }
    }
    for (target, summary) in &targets {
        let encodings = summary
            .get("unique_encodings")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        for encoding in &storage.require_encodings {
            results.push(json!({ "target": target, "threshold": "require_encodings", "encoding": encoding, "status": if encodings.iter().any(|value| value.as_str() == Some(encoding)) { "passed" } else { "failed" } }));
        }
        for encoding in &storage.forbid_encodings {
            results.push(json!({ "target": target, "threshold": "forbid_encodings", "encoding": encoding, "status": if encodings.iter().all(|value| value.as_str() != Some(encoding)) { "passed" } else { "failed" } }));
        }
    }
    for (threshold, field, limit) in [
        (
            "max_candidate_total_file_size_regression_pct",
            "total_file_size",
            storage.max_candidate_total_file_size_regression_pct,
        ),
        (
            "max_candidate_column_compressed_size_regression_pct",
            "column_compressed_size",
            storage.max_candidate_column_compressed_size_regression_pct,
        ),
        (
            "max_candidate_column_uncompressed_size_regression_pct",
            "column_uncompressed_size",
            storage.max_candidate_column_uncompressed_size_regression_pct,
        ),
    ] {
        let Some(limit) = limit else { continue };
        let base_value = base.get(field).cloned().unwrap_or(Value::Null);
        let candidate_value = candidate.get(field).cloned().unwrap_or(Value::Null);
        let (Some(base_number), Some(candidate_number)) = (
            value_f64(Some(&base_value)).filter(|value| *value != 0.0),
            value_f64(Some(&candidate_value)),
        ) else {
            results.push(json!({ "threshold": threshold, "status": "failed", "reason": "missing or zero base/candidate value", "base": base_value, "candidate": candidate_value }));
            continue;
        };
        let actual = (candidate_number - base_number) / base_number * 100.0;
        results.push(json!({ "threshold": threshold, "status": if actual <= limit { "passed" } else { "failed" }, "actual_pct": actual, "limit_pct": limit, "base": base_value, "candidate": candidate_value }));
    }
    results
}

#[cfg(test)]
mod tests {
    use super::super::is_storage_threshold_entry;
    use super::*;

    #[test]
    fn enforces_storage_thresholds_for_each_target_and_regression() {
        let storage: StorageConfig = serde_json::from_value(json!({
            "inspect": true,
            "column": "value",
            "root_suffix": null,
            "include_metadata_files": false,
            "min_files": 2,
            "min_files_with_column": 1,
            "require_encodings": ["PLAIN"],
            "forbid_encodings": ["DELTA"],
            "max_total_file_size_bytes": 105,
            "max_column_compressed_size_bytes": null,
            "max_column_uncompressed_size_bytes": null,
            "max_candidate_total_file_size_regression_pct": 5.0,
            "max_candidate_column_compressed_size_regression_pct": null,
            "max_candidate_column_uncompressed_size_regression_pct": null
        }))
        .unwrap();
        let base = json!({"summary": {"summary": {"file_count": 2, "files_with_column": 1, "total_file_size": 100, "unique_encodings": ["PLAIN"]}}});
        let candidate = json!({"summary": {"summary": {"file_count": 2, "files_with_column": 1, "total_file_size": 110, "unique_encodings": ["PLAIN"]}}});
        let results = enforce_storage_thresholds(&storage, &base, &candidate);
        assert!(
            results
                .iter()
                .any(|result| result["threshold"] == "max_total_file_size_bytes"
                    && result["target"] == "candidate"
                    && result["status"] == "failed")
        );
        assert!(results.iter().any(|result| result["threshold"]
            == "max_candidate_total_file_size_regression_pct"
            && result["actual_pct"] == 10.0
            && result["status"] == "failed"));
        assert!(results.iter().any(
            |result| result["threshold"] == "require_encodings" && result["status"] == "passed"
        ));
    }

    #[test]
    fn identifies_prior_storage_threshold_entries() {
        assert!(is_storage_threshold_entry(
            &json!({"target": "base", "threshold": "min_files"})
        ));
        assert!(is_storage_threshold_entry(&json!({
            "threshold": "max_candidate_total_file_size_regression_pct"
        })));
        assert!(!is_storage_threshold_entry(&json!({
            "threshold": "max_candidate_latency_regression_pct"
        })));
    }

    fn write_file(path: PathBuf, size: usize) {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, vec![b'x'; size]).unwrap();
    }

    fn data_region(data_home: &Path) -> PathBuf {
        data_home.join("data/greptime/public/1024/1024_0000000000/data")
    }

    #[test]
    fn narthex_sst_files_require_samples_and_series_without_parquet() {
        let temp = tempfile::tempdir().unwrap();
        let region = data_region(temp.path());
        write_file(region.join("1/part-0.samples"), 11);
        write_file(region.join("2/part-0.samples"), 0);
        write_file(region.join("index/1/part-0.series"), 7);
        write_file(region.join("index/1.puffin"), 3);
        write_file(
            temp.path()
                .join("data/greptime/public/1024/1024_0000000000/metadata/1.parquet"),
            5,
        );

        let report = inspect_sst_files(temp.path(), "public", ExpectedSstFormat::Narthex).unwrap();
        assert_eq!(report["status"], "ok");
        assert_eq!(report["expected_format"], "narthex");
        assert_eq!(report["samples_bytes"], json!(11));
        assert_eq!(report["series_bytes"], json!(7));
        assert_eq!(report["parquet_bytes"], json!(0));
        assert_eq!(report["puffin_bytes"], json!(3));
        assert_eq!(report["total_bytes"], json!(21));

        write_file(region.join("3.parquet"), 13);
        let report = inspect_sst_files(temp.path(), "public", ExpectedSstFormat::Narthex).unwrap();
        assert_eq!(report["status"], "failed");
        assert_eq!(report["parquet_bytes"], json!(13));
        assert!(report["reason"].as_str().unwrap().contains("narthex"));
    }

    #[test]
    fn narthex_sst_files_do_not_treat_empty_files_as_storage() {
        let temp = tempfile::tempdir().unwrap();
        let region = data_region(temp.path());
        write_file(region.join("1/part-0.samples"), 0);
        write_file(region.join("index/1/part-0.series"), 7);

        let report = inspect_sst_files(temp.path(), "public", ExpectedSstFormat::Narthex).unwrap();
        assert_eq!(report["status"], "failed");
        assert_eq!(report["samples_bytes"], json!(0));
    }

    #[test]
    fn flat_sst_files_require_parquet_without_samples_or_series() {
        let temp = tempfile::tempdir().unwrap();
        let region = data_region(temp.path());
        write_file(region.join("1.parquet"), 17);
        write_file(region.join("index/1.puffin"), 2);

        let report = inspect_sst_files(temp.path(), "public", ExpectedSstFormat::Flat).unwrap();
        assert_eq!(report["status"], "ok");
        assert_eq!(report["expected_format"], "flat");
        assert_eq!(report["parquet_bytes"], json!(17));
        assert_eq!(report["samples_bytes"], json!(0));
        assert_eq!(report["series_bytes"], json!(0));
        assert_eq!(report["puffin_bytes"], json!(2));
        assert_eq!(report["total_bytes"], json!(19));

        write_file(region.join("1/part-0.samples"), 4);
        let report = inspect_sst_files(temp.path(), "public", ExpectedSstFormat::Flat).unwrap();
        assert_eq!(report["status"], "failed");
        assert_eq!(report["samples_bytes"], json!(4));

        let series_only = tempfile::tempdir().unwrap();
        let series_region = data_region(series_only.path());
        write_file(series_region.join("1.parquet"), 17);
        write_file(series_region.join("index/1/part-0.series"), 6);
        let report =
            inspect_sst_files(series_only.path(), "public", ExpectedSstFormat::Flat).unwrap();
        assert_eq!(report["status"], "failed");
        assert_eq!(report["samples_bytes"], json!(0));
        assert_eq!(report["series_bytes"], json!(6));

        let missing = tempfile::tempdir().unwrap();
        let report = inspect_sst_files(missing.path(), "public", ExpectedSstFormat::Flat).unwrap();
        assert_eq!(report["status"], "failed");
        assert_eq!(report["total_bytes"], json!(0));
    }

    #[test]
    fn sst_files_reject_database_names_that_leave_data_home() {
        let temp = tempfile::tempdir().unwrap();
        for database in [
            "",
            ".",
            "..",
            "../public",
            "public/sub",
            "/public",
            "public\\sub",
        ] {
            assert!(
                inspect_sst_files(temp.path(), database, ExpectedSstFormat::Flat).is_err(),
                "database {database:?}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn sst_files_skip_symlinks_and_reject_symlinked_database_dirs() {
        let temp = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        write_file(outside.path().join("outside.parquet"), 9);
        let region = data_region(temp.path());
        fs::create_dir_all(region.join("1")).unwrap();
        std::os::unix::fs::symlink(
            outside.path().join("outside.parquet"),
            region.join("1/link.parquet"),
        )
        .unwrap();
        std::os::unix::fs::symlink(outside.path(), region.join("linked")).unwrap();

        let report = inspect_sst_files(temp.path(), "public", ExpectedSstFormat::Flat).unwrap();
        assert_eq!(report["status"], "failed");
        assert_eq!(report["parquet_bytes"], json!(0));

        let linked = tempfile::tempdir().unwrap();
        fs::create_dir_all(linked.path().join("data/greptime")).unwrap();
        std::os::unix::fs::symlink(outside.path(), linked.path().join("data/greptime/public"))
            .unwrap();
        assert!(inspect_sst_files(linked.path(), "public", ExpectedSstFormat::Flat).is_err());
    }
}
