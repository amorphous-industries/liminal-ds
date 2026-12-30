use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use liminal_ds::feather;
use serde_json::{json, Value};

struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn json_lines(output: &str) -> serde_json::Result<Vec<Value>> {
    output.lines().map(serde_json::from_str).collect()
}

#[test]
fn rm_requires_an_explicit_target() {
    let version = "LDS20260307.191028.123456Z";
    let id = "00000000000000000000000000000001";
    let rejected = [
        vec![],
        vec!["item"],
        vec!["item", "--id", id],
        vec!["--version", version],
        vec!["--all-versions"],
        vec!["item", "--all-versions", "--concurrency", "1"],
        vec!["-R"],
        vec!["item", "--version", version, "--id", id],
        vec!["item", "--version", version, "--all-versions"],
        vec!["item", "--version", version, "-R"],
        vec!["--id", id, "--all-versions"],
        vec!["--id", id, "-R"],
        vec!["item", "--all-versions", "-R"],
        vec!["item", "--version", version, "--hard"],
        vec!["item", "--all-versions", "--hard"],
        vec!["item", "-R", "--dry-run"],
    ];
    for args in rejected {
        let result = Command::new(env!("CARGO_BIN_EXE_lds"))
            .arg("rm")
            .args(&args)
            .output()
            .expect("run the built lds binary");
        assert_eq!(result.status.code(), Some(2), "rm {args:?}: {result:?}");
        let error = String::from_utf8(result.stderr).expect("text error is UTF-8");
        for form in [
            "NAME --version V", "--id UUID", "NAME --all-versions", "-R PREFIX",
        ] {
            assert!(error.contains(form), "rm {args:?}: {error}");
        }
    }
}

/// Requires AWS credentials with read/write access to test-liminal-ds.
#[tokio::test]
#[ignore]
async fn end_to_end_commands() -> Result<(), Box<dyn std::error::Error>> {
    let unique = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let root = format!(
        "s3://test-liminal-ds/rust-cli-tests/{}-{unique}",
        std::process::id()
    );
    let files = TempDir(
        std::env::temp_dir().join(format!("lds-end-to-end-{}-{unique}", std::process::id())),
    );
    std::fs::create_dir(&files.0)?;
    let json_file = files.0.join("document.json");
    let feather_path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/table.feather");
    let download_file = files.0.join("download.feather");
    let json_path = json_file.to_str().expect("temporary path is UTF-8");
    let download_path = download_file.to_str().expect("temporary path is UTF-8");
    let json_name = "items/document";
    let feather_name = "items/table";
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("number", DataType::Int64, false),
            Field::new("label", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![7, 8])),
            Arc::new(StringArray::from(vec!["first", "second"])),
        ],
    )?;
    let run_with_stderr = |args: &[&str]| -> (String, String) {
        let result = Command::new(env!("CARGO_BIN_EXE_lds"))
            .args(["--store", root.as_str()])
            .args(args)
            .output()
            .expect("run the built lds binary");
        assert!(
            result.status.success(),
            "lds {args:?} failed: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        (
            String::from_utf8(result.stdout).expect("text output is UTF-8"),
            String::from_utf8(result.stderr).expect("text error is UTF-8"),
        )
    };
    let run = |args: &[&str]| -> String {
        let (stdout, stderr) = run_with_stderr(args);
        assert!(stderr.is_empty(), "lds {args:?}: unexpected stderr: {stderr:?}");
        stdout
    };

    std::fs::write(&json_file, br#"{"revision": 1}"#)?;
    let first: Value = serde_json::from_str(&run(&[
        "--json",
        "put",
        json_name,
        json_path,
        "--user-metadata",
        r#"{"author":"é"}"#,
    ]))?;
    std::fs::write(&json_file, br#"{"revision": 2}"#)?;
    let second: Value = serde_json::from_str(&run(&[
        "--json",
        "put",
        json_name,
        json_path,
        "--compression",
        "zstd",
        "--user-metadata",
        r#"{"author":"é"}"#,
    ]))?;
    let third_content = json!({"revision": 3, "padding": "x".repeat(10_000)});
    std::fs::write(&json_file, serde_json::to_vec(&third_content)?)?;
    let third: Value = serde_json::from_str(&run(&[
        "--json",
        "put",
        json_name,
        json_path,
        "--user-metadata",
        r#"{"author":"é"}"#,
    ]))?;
    let first_version = first["version"].as_str().expect("first version");
    let second_version = second["version"].as_str().expect("second version");
    let third_version = third["version"].as_str().expect("third version");
    assert!(first_version < second_version);
    assert!(second_version < third_version);
    run(&["put", feather_name, feather_path]);

    assert_eq!(run(&["ls"]), "items/\n");
    let entries = json_lines(&run(&["--json", "ls", "-R", "-l"]))?;
    assert_eq!(entries.len(), 4);
    assert_eq!(entries[0]["name"], json_name);
    assert_eq!(entries[0]["version"], first_version);
    assert_eq!(entries[1]["version"], second_version);
    assert_eq!(entries[2]["name"], json_name);
    assert_eq!(entries[2]["version"], third_version);
    assert_eq!(entries[3]["name"], feather_name);
    assert!(entries.iter().all(|entry| entry["uri"].as_str().is_some()));

    let info_text = run(&["--json", "info", json_name]);
    assert!(info_text.contains("\\u00e9"));
    assert!(!info_text.contains('é'));
    let info: Value = serde_json::from_str(&info_text)?;
    assert_eq!(info["version"], third_version);
    assert_eq!(info["user_metadata"], json!({"author": "é"}));
    assert_eq!(info["is_deleted"], false);
    let expected_fields = [
        "metadata_version",
        "id",
        "name",
        "version",
        "size",
        "content_type",
        "written_at",
        "user_metadata",
        "is_deleted",
        "uri",
    ];
    assert_eq!(info.as_object().unwrap().len(), expected_fields.len());
    let mut previous = None;
    for key in expected_fields {
        let position = info_text
            .find(&format!("\n  \"{key}\":"))
            .expect("metadata field at the top level");
        if let Some(previous) = previous {
            assert!(previous < position, "metadata field order: {key}");
        }
        previous = Some(position);
    }

    let long_listing = run(&["ls", "-l", "items/"]);
    assert!(long_listing.contains("CONTENT_TYPE"));
    assert!(long_listing.contains("{'type': 'json', 'compression': 'none'}"));
    assert!(long_listing.contains("{'type': 'json', 'compression': 'zstd'}"));
    let content: Value = serde_json::from_str(&run(&["cat", json_name]))?;
    assert_eq!(content, third_content);
    let feather_text = run(&["cat", feather_name]);
    assert!(feather_text.starts_with("rows: 2  columns: 2\n"));
    assert!(feather_text.contains("number: Int64"));
    assert!(feather_text.contains("label: Utf8"));
    assert!(feather_text.contains("first"));
    assert!(feather_text.ends_with("(2 rows × 2 columns)\n"));

    let all_versions = [first_version, second_version, third_version];
    for (options, expected) in [
        (vec![], all_versions.to_vec()),
        (vec!["--limit", "2"], vec![first_version, second_version]),
        (vec!["--last", "2"], vec![second_version, third_version]),
    ] {
        let mut args = vec!["history", "-l", json_name];
        args.extend(options);
        let history = run(&args);
        let text_versions: Vec<_> = history
            .lines()
            .filter_map(|line| {
                all_versions
                    .iter()
                    .copied()
                    .find(|version| line.contains(version))
            })
            .collect();
        assert_eq!(text_versions, expected, "text history {args:?}");
        let content_type_offset = history
            .lines()
            .next()
            .expect("history header")
            .find("CONTENT_TYPE")
            .expect("content_type column");
        for row in history.lines().skip(1) {
            let offset = row
                .chars()
                .position(|ch| ch == '{')
                .expect("content_type value");
            assert_eq!(offset, content_type_offset, "text history {args:?}: {row}");
        }
    }
    let records = json_lines(&run(&["--json", "history", json_name]))?;
    let json_versions: Vec<_> = records
        .iter()
        .map(|record| record["version"].as_str().expect("history version"))
        .collect();
    assert_eq!(json_versions, all_versions, "JSON history");
    assert!(records.iter().all(|record| record["name"] == json_name));
    assert_eq!(run(&["layers"]), format!("{root}\n"));
    run(&["get", feather_name, "-o", download_path]);
    let downloaded = feather::decode(&std::fs::read(&download_file)?)?;
    assert_eq!(downloaded, batch);

    assert_eq!(
        run(&["rm", json_name, "--version", third_version]),
        format!("deleted: {json_name} (version {third_version})\n")
    );
    let latest: Value = serde_json::from_str(&run(&["--json", "info", json_name]))?;
    assert_eq!(latest["version"], second_version);
    let deleted: Value = serde_json::from_str(&run(&[
        "--json",
        "rm",
        "--id",
        second["id"].as_str().expect("second UUID"),
    ]))?;
    assert_eq!(deleted, json!({"deleted": json_name, "version": second_version}));
    let (stdout, stderr) = run_with_stderr(&[
        "--json", "rm", json_name, "--all-versions",
    ]);
    assert_eq!(stderr, "deleted: 1; failed: 0\n");
    let deleted = json_lines(&stdout)?;
    assert_eq!(deleted, vec![json!({
        "name": json_name, "version": first_version, "deleted": true, "error": null,
    })]);
    let remaining = json_lines(&run(&["--json", "ls", "-R"]))?;
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0]["name"], feather_name);
    let listing_args = ["ls", "-R", "-a", "--json", "items/"];
    let before = json_lines(&run(&listing_args))?;
    let versions = &before;
    assert_eq!(versions.len(), 4);
    assert_eq!(versions[0]["name"], json_name);
    assert_eq!(versions[0]["version"], first_version);
    assert_eq!(versions[1]["name"], json_name);
    assert_eq!(versions[1]["version"], second_version);
    assert_eq!(versions[2]["name"], json_name);
    assert_eq!(versions[2]["version"], third_version);
    assert_eq!(versions[3]["name"], feather_name);
    let (stdout, stderr) = run_with_stderr(&[
        "--json", "rm", "--hard", "-R", "--dry-run", "items/",
    ]);
    let preview = json_lines(&stdout)?;
    assert_eq!(preview.len(), 4);
    for (outcome, version) in preview.iter().zip(versions) {
        assert_eq!(outcome["name"], version["name"]);
        assert_eq!(outcome["version"], version["version"]);
        assert_eq!(outcome["status"], "planned");
        assert_eq!(outcome["key_count"], 4);
    }
    assert_eq!(stderr, "removed: 0; planned: 4; skipped: 0; failed: 0; keys deleted: 0; keys failed: 0\n");
    let after = json_lines(&run(&listing_args))?;
    assert_eq!(after, before, "dry run must not change any listed version");
    let (stdout, stderr) = run_with_stderr(&["--json", "rm", "-R", "items/"]);
    assert_eq!(stderr, "deleted: 1; failed: 0\n");
    let deleted = json_lines(&stdout)?;
    assert_eq!(deleted, vec![json!({
        "name": feather_name, "version": versions[3]["version"],
        "deleted": true, "error": null,
    })]);
    let (stdout, stderr) = run_with_stderr(&["--json", "rm", "--hard", "-R", "items/"]);
    let removed = json_lines(&stdout)?;
    assert_eq!(removed.len(), 4);
    for (outcome, version) in removed.iter().zip(versions) {
        assert_eq!(outcome["name"], version["name"]);
        assert_eq!(outcome["version"], version["version"]);
        assert_eq!(outcome["status"], "removed");
        assert_eq!(outcome["keys_deleted"].as_array().unwrap().len(), 4);
        assert_eq!(outcome["failed_keys"], json!([]));
    }
    assert_eq!(stderr, "removed: 4; planned: 0; skipped: 0; failed: 0; keys deleted: 16; keys failed: 0\n");
    let empty_listing = run(&listing_args);
    assert_eq!(empty_listing, "");
    Ok(())
}
