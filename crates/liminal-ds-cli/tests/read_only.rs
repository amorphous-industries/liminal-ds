use std::process::Command;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use liminal_ds::{FeatherCompression, JsonCompression, LiminalDS};
use serde_json::{json, Value};

/// Requires AWS credentials with read/write access to test-liminal-ds.
#[tokio::test]
#[ignore]
async fn read_only_commands() -> Result<(), Box<dyn std::error::Error>> {
    let unique = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let root = format!(
        "s3://test-liminal-ds/rust-cli-tests/{}-{unique}",
        std::process::id()
    );
    let store = LiminalDS::new(vec![root.clone()]).await?;
    let json_name = "items/document";
    let feather_name = "items/table";
    let first = store
        .put_json(
            json_name,
            &json!({"revision": 1}),
            JsonCompression::None,
            json!({"author": "é"}),
        )
        .await?;
    let second = store
        .put_json(
            json_name,
            &json!({"revision": 2}),
            JsonCompression::Zstd,
            json!({"author": "é"}),
        )
        .await?;
    assert!(first.version < second.version);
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
    store
        .put_feather(feather_name, &batch, FeatherCompression::None, json!({}))
        .await?;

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

    assert_eq!(run(&["ls"]), "items/\n");
    let listed: Value = serde_json::from_str(&run(&["--json", "ls", "-R", "-l"]))?;
    let entries = listed.as_array().expect("recursive listing is an array");
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[0]["name"], json_name);
    assert_eq!(entries[0]["version"], first.version.to_string());
    assert_eq!(entries[1]["version"], second.version.to_string());
    assert_eq!(entries[2]["name"], feather_name);
    assert!(entries.iter().all(|entry| entry["uri"].as_str().is_some()));

    let info_text = run(&["--json", "info", json_name]);
    assert!(info_text.contains("\\u00e9"));
    assert!(!info_text.contains('é'));
    let info: Value = serde_json::from_str(&info_text)?;
    assert_eq!(info["version"], second.version.to_string());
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
    let newest = history.find(&second.version.to_string()).unwrap();
    let oldest = history.find(&first.version.to_string()).unwrap();
    assert!(newest < oldest, "history is newest first");
    assert_eq!(run(&["layers"]), format!("{root}\n"));
    Ok(())
}
