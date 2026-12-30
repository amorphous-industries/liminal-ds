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
    let run = |args: &[&str]| -> String {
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
        assert!(result.stderr.is_empty(), "unexpected stderr: {:?}", result);
        String::from_utf8(result.stdout).expect("text output is UTF-8")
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
    let first_version = first["version"].as_str().expect("first version");
    let second_version = second["version"].as_str().expect("second version");
    assert!(first_version < second_version);
    run(&["put", feather_name, feather_path]);

    assert_eq!(run(&["ls"]), "items/\n");
    let listed: Value = serde_json::from_str(&run(&["--json", "ls", "-R", "-l"]))?;
    let entries = listed.as_array().expect("recursive listing is an array");
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[0]["name"], json_name);
    assert_eq!(entries[0]["version"], first_version);
    assert_eq!(entries[1]["version"], second_version);
    assert_eq!(entries[2]["name"], feather_name);
    assert!(entries.iter().all(|entry| entry["uri"].as_str().is_some()));

    let info_text = run(&["--json", "info", json_name]);
    assert!(info_text.contains("\\u00e9"));
    assert!(!info_text.contains('é'));
    let info: Value = serde_json::from_str(&info_text)?;
    assert_eq!(info["version"], second_version);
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
    assert_eq!(content, json!({"revision": 2}));
    let feather_text = run(&["cat", feather_name]);
    assert!(feather_text.starts_with("rows: 2  columns: 2\n"));
    assert!(feather_text.contains("number: Int64"));
    assert!(feather_text.contains("label: Utf8"));
    assert!(feather_text.contains("first"));
    assert!(feather_text.ends_with("(2 rows × 2 columns)\n"));

    let history = run(&["history", json_name]);
    let newest = history.find(second_version).unwrap();
    let oldest = history.find(first_version).unwrap();
    assert!(newest < oldest, "history is newest first");
    assert_eq!(run(&["layers"]), format!("{root}\n"));
    run(&["get", feather_name, "-o", download_path]);
    let downloaded = feather::decode(&std::fs::read(&download_file)?)?;
    assert_eq!(downloaded, batch);

    assert_eq!(run(&["rm", json_name]), format!("deleted: {json_name}\n"));
    let listing_args = ["ls", "-R", "-a", "--json", "items/"];
    let before: Value = serde_json::from_str(&run(&listing_args))?;
    let versions = before.as_array().expect("all-version listing is an array");
    assert_eq!(versions.len(), 3);
    assert_eq!(versions[0]["name"], json_name);
    assert_eq!(versions[0]["version"], first_version);
    assert_eq!(versions[1]["name"], json_name);
    assert_eq!(versions[1]["version"], second_version);
    assert_eq!(versions[2]["name"], feather_name);
    let preview: Value = serde_json::from_str(&run(&[
        "--json",
        "rm",
        "--hard",
        "-R",
        "--dry-run",
        "items/",
    ]))?;
    let mut preview_names: Vec<_> = preview["items"]
        .as_array()
        .expect("preview items is an array")
        .iter()
        .map(|item| item["name"].as_str().expect("preview item name"))
        .collect();
    preview_names.sort_unstable();
    assert_eq!(preview_names, vec![json_name, feather_name]);
    let after: Value = serde_json::from_str(&run(&listing_args))?;
    assert_eq!(after, before, "dry run must not change any listed version");
    run(&["rm", "--hard", "-R", "items/"]);
    assert_eq!(run(&listing_args), "[]\n");
    Ok(())
}
