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

#![cfg(target_os = "linux")]

use std::ffi::{OsStr, OsString};
use std::fs::{self, File};
use std::io::{BufRead, BufReader};
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;

use common_error::ext::ErrorExt;
use common_error::status_code::StatusCode;
use common_mem_prof::{activate_heap_profile, dump_profile_to_dir, is_heap_profile_active};
use jemalloc_pprof_utils::parse_jeheap;

const CHILD_MODE: &str = "MEM_PROF_HEAP_PROFILE_CHILD";
const OUTPUT_DIR: &str = "MEM_PROF_HEAP_PROFILE_DIR";

#[test]
fn test_dump_profile_to_dir() {
    if let Some(dir) = std::env::var_os(OUTPUT_DIR) {
        match std::env::var(CHILD_MODE).unwrap().as_str() {
            "dump" => dump_in_child(Path::new(&dir)),
            "dump_inactive" => {
                assert!(!is_heap_profile_active().unwrap());
                dump_profile_to_dir(Path::new(&dir)).unwrap();
                assert!(!is_heap_profile_active().unwrap());
            }
            "write_failure" => write_failure_in_child(Path::new(&dir)),
            "disabled" => {
                let error = dump_profile_to_dir(Path::new(&dir)).unwrap_err();
                assert_eq!(error.status_code(), StatusCode::InvalidArguments);
            }
            mode => panic!("unexpected child mode: {mode}"),
        }
        return;
    }

    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join(OsString::from_vec(b"heap-\xff".to_vec()));
    fs::create_dir(&dir).unwrap();
    let old = dir.join("existing.jeheap");
    fs::write(&old, b"existing profile").unwrap();

    run_child(&dir, "disabled");
    assert_eq!(1, fs::read_dir(&dir).unwrap().count());
    assert_eq!(fs::read(&old).unwrap(), b"existing profile");

    run_child(&dir, "dump_inactive");
    let inactive = snapshots(&dir, &old);
    assert_eq!(1, inactive.len());
    verify_header(&inactive[0]);
    let inactive_contents = fs::read(&inactive[0]).unwrap();
    assert_eq!(fs::read(&old).unwrap(), b"existing profile");

    run_child(&dir, "dump");
    let first = snapshots(&dir, &old);
    assert_eq!(7, first.len());
    for path in &first {
        if path == &inactive[0] {
            verify_header(path);
        } else {
            verify_profile(path);
        }
    }
    let first_contents: Vec<_> = first.iter().map(|path| fs::read(path).unwrap()).collect();

    run_child(&dir, "write_failure");
    assert_eq!(snapshots(&dir, &old), first);
    for (path, contents) in first.iter().zip(&first_contents) {
        assert_eq!(&fs::read(path).unwrap(), contents);
    }
    assert_eq!(fs::read(&old).unwrap(), b"existing profile");

    run_child(&dir, "dump");
    let all = snapshots(&dir, &old);
    assert_eq!(13, all.len());
    for path in &all {
        if path == &inactive[0] {
            verify_header(path);
        } else {
            verify_profile(path);
        }
    }
    for (path, contents) in first.iter().zip(&first_contents) {
        assert_eq!(&fs::read(path).unwrap(), contents);
    }
    assert_eq!(fs::read(&inactive[0]).unwrap(), inactive_contents);
    assert_eq!(fs::read(&old).unwrap(), b"existing profile");
}

fn run_child(dir: &Path, mode: &str) {
    let malloc_conf = if mode == "disabled" {
        "prof:false"
    } else {
        "prof:true,prof_active:false,lg_prof_sample:0"
    };
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "test_dump_profile_to_dir", "--nocapture"])
        .env("MALLOC_CONF", malloc_conf)
        .env(CHILD_MODE, mode)
        .env(OUTPUT_DIR, dir)
        .status()
        .unwrap();
    assert!(status.success(), "child mode {mode} failed: {status}");
}

fn dump_in_child(dir: &Path) {
    assert!(!is_heap_profile_active().unwrap());
    activate_heap_profile().unwrap();
    assert!(is_heap_profile_active().unwrap());

    let sample = unsafe { tikv_jemalloc_sys::malloc(1024 * 1024) };
    assert!(!sample.is_null());

    let first = dump_profile_to_dir(dir).unwrap();
    let second = dump_profile_to_dir(dir).unwrap();
    assert!(first.is_absolute() && second.is_absolute());
    assert_eq!(first.parent(), Some(dir));
    assert_eq!(second.parent(), Some(dir));
    assert_ne!(first, second);
    let original = fs::read(&first).unwrap();

    std::thread::scope(|scope| {
        let tasks: Vec<_> = (0..4)
            .map(|_| scope.spawn(|| dump_profile_to_dir(dir).unwrap()))
            .collect();
        for task in tasks {
            let path = task.join().unwrap();
            assert!(path.is_file());
        }
    });

    assert!(dump_profile_to_dir(&dir.join("missing")).is_err());
    assert!(dump_profile_to_dir(&first).is_err());
    assert_eq!(fs::read(&first).unwrap(), original);
    unsafe { tikv_jemalloc_sys::free(sample) };
}

fn write_failure_in_child(dir: &Path) {
    activate_heap_profile().unwrap();
    let limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    unsafe {
        assert_ne!(libc::signal(libc::SIGXFSZ, libc::SIG_IGN), libc::SIG_ERR);
        assert_eq!(libc::setrlimit(libc::RLIMIT_FSIZE, &limit), 0);
    }
    let error = dump_profile_to_dir(dir).unwrap_err();
    assert_eq!(error.status_code(), StatusCode::StorageUnavailable);
}

fn snapshots(dir: &Path, old: &Path) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path == old {
            continue;
        }
        assert_eq!(path.extension(), Some(OsStr::new("jeheap")));
        paths.push(path);
    }
    paths.sort();
    paths
}

fn verify_header(path: &Path) {
    let metadata = fs::metadata(path).unwrap();
    assert!(metadata.is_file() && metadata.len() > 0);
    assert_eq!(metadata.permissions().mode() & 0o077, 0);
    let mut header = String::new();
    BufReader::new(File::open(path).unwrap())
        .read_line(&mut header)
        .unwrap();
    assert!(header.starts_with("heap_v2/"), "{header:?}");
}

fn verify_profile(path: &Path) {
    verify_header(path);
    let parsed = parse_jeheap(BufReader::new(File::open(path).unwrap()), None).unwrap();
    assert!(!parsed.stacks.is_empty());
}
