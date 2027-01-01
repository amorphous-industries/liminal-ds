use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use liminal_ds::{feather, ContentType, JsonCompression, LiminalDS};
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
fn rejects_invalid_command_arguments() {
    let version = "LDS20260307.191028.123456Z.00000000000000000000000000000001";
    let rejected = [
        vec!["rm"],
        vec!["rm", "item"],
        vec!["rm", "--version", version],
        vec!["rm", "--all-versions"],
        vec!["rm", "item", "--all-versions", "--concurrency", "1"],
        vec!["rm", "-R"],
        vec!["rm", "item", "--version", version, "--all-versions"],
        vec!["rm", "item", "--version", version, "-R"],
        vec!["rm", "item", "--all-versions", "-R"],
        vec!["rm", "item", "--version", version, "--hard"],
        vec!["rm", "item", "--all-versions", "--hard"],
        vec!["rm", "item", "-R", "--dry-run"],
        vec!["ls", "--uncommitted", "-R"],
        vec!["ls", "--uncommitted", "--labels"],
    ];
    for args in rejected {
        let result = Command::new(env!("CARGO_BIN_EXE_lds"))
            .args(&args)
            .output()
            .expect("run the built lds binary");
        assert_eq!(result.status.code(), Some(2), "{args:?}: {result:?}");
        let error = String::from_utf8(result.stderr).expect("text error is UTF-8");
        assert!(!error.is_empty(), "{args:?}: expected a diagnostic");
        if args[0] == "rm" {
            for form in ["NAME --version V", "NAME --all-versions", "-R PREFIX"] {
                assert!(error.contains(form), "{args:?}: {error}");
            }
        }
    }
}

#[tokio::test]
async fn local_stream_commands() -> Result<(), Box<dyn std::error::Error>> {
    let unique = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let files = TempDir(
        std::env::temp_dir().join(format!("lds-stream-cli-{}-{unique}", std::process::id())),
    );
    std::fs::create_dir(&files.0)?;
    let path = files.0.canonicalize()?;
    let root = format!("file://{}", path.display());
    let store = LiminalDS::new(vec![root.clone()]).await?;
    let binary_type = || ContentType::Binary {
        mime_type: "application/octet-stream".into(),
    };
    let open_name = "team's/log";
    let (mut open, _open_reader) = store
        .create_stream(open_name, binary_type(), json!({"owner": "cli"}))
        .await?;
    open.append(b"ab\0de");
    open.sync().await?;
    open.append(b"f\xffhij");
    open.sync().await?;
    let open_uri = open.uri().to_string();
    let open_version = *open.version();
    let (mut committed, _committed_reader) = store
        .create_stream("streams/committed", binary_type(), json!({}))
        .await?;
    committed.append(b"ab\0de");
    committed.sync().await?;
    committed.append(b"f\xffhij");
    committed.sync().await?;
    let committed_uri = committed.uri().to_string();
    let committed_version = *committed.version();
    committed.commit().await?;

    let run = |args: &[&str]| {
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
        result
    };
    let listing = run(&["--json", "ls", "--uncommitted"]);
    assert!(listing.stderr.is_empty());
    let entries = json_lines(std::str::from_utf8(&listing.stdout)?)?;
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["name"], open_name);
    assert_eq!(entries[0]["version"], open_version.to_string());
    assert_eq!(entries[0]["uri"], open_uri);
    assert_eq!(entries[0]["durable_length"], 10);
    assert_eq!(entries[0]["content_type"], json!({"type": "binary", "mime_type": "application/octet-stream"}));
    assert_eq!(entries[0]["user_metadata"], json!({"owner": "cli"}));
    let listing = run(&["ls", "--uncommitted"]);
    assert!(listing.stderr.is_empty());
    let text = std::str::from_utf8(&listing.stdout)?;
    assert_eq!(text, format!("{open_uri} 10\n"));

    let content = run(&["cat", &open_uri]);
    assert_eq!(content.stdout, b"ab\0def\xffhij");
    assert!(content.stderr.is_empty());
    for uri in [&open_uri, &committed_uri] {
        let range = run(&["cat", uri, "--range", "2..7"]);
        assert_eq!(range.stdout, b"\0def\xff");
        assert!(range.stderr.is_empty());
    }

    let json_name = "items/document";
    let binary_name = "items/binary";
    store
        .put_json(
            json_name,
            &json!({"message": "stored bytes, not decoded JSON"}),
            JsonCompression::Zstd,
            json!({}),
        )
        .await?;
    store
        .put(binary_name, b"ab\0def\xffhij".as_slice().into(), binary_type(), json!({}))
        .await?;
    let download = files.0.join("range.bin");
    let download_path = download.to_str().expect("temporary path is UTF-8");
    for name in [json_name, binary_name] {
        let (stored, meta, _) = store.get(name, None).await?;
        let version = meta.version.to_string();
        for options in [vec![], vec!["--version", version.as_str()]] {
            let mut args = vec!["cat", "--range", "2..7", name];
            args.extend(options);
            let range = run(&args);
            assert_eq!(range.stdout, stored[2..7]);
            assert!(range.stderr.is_empty());
        }
        let result = run(&["--json", "get", "--range", "2..7", name, "-o", download_path]);
        assert_eq!(std::fs::read(&download)?, stored[2..7]);
        assert!(result.stderr.is_empty());
        let record: Value = serde_json::from_slice(&result.stdout)?;
        let info = run(&["--json", "info", name]);
        assert_eq!(record, json!({
            "file": download_path,
            "metadata": serde_json::from_slice::<Value>(&info.stdout)?,
        }));
    }

    let large = store
        .put("items/large", vec![7u8; 9 << 20].into(), binary_type(), json!({}))
        .await?;
    let version = large.version.to_string();
    let data = path.join("data").join(&version[version.len() - 32..]);
    std::fs::OpenOptions::new().write(true).open(&data)?.set_len(8 << 20)?;
    let out = files.0.join("out");
    std::fs::create_dir(&out)?;
    let existing = out.join("large.bin");
    std::fs::write(&existing, b"existing")?;
    let failed = Command::new(env!("CARGO_BIN_EXE_lds"))
        .args(["--store", root.as_str(), "get", "--range", "0..9437184", "items/large", "-o"])
        .arg(&existing)
        .output()?;
    assert!(!failed.status.success());
    assert_eq!(std::fs::read(&existing)?, b"existing");
    let entries = std::fs::read_dir(&out)?
        .map(|entry| entry.map(|entry| entry.file_name()))
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(entries, ["large.bin"]);

    let preview = run(&["--json", "purge-staging", "--dry-run"]);
    let outcomes = json_lines(std::str::from_utf8(&preview.stdout)?)?;
    assert_eq!(outcomes.len(), 2);
    let kept = outcomes.iter().find(|entry| entry["version"] == open_version.to_string())
        .expect("open stream outcome");
    assert_eq!(kept["status"], "kept");
    let planned = outcomes.iter().find(|entry| entry["version"] == committed_version.to_string())
        .expect("committed stream outcome");
    assert_eq!(planned["status"], "planned");
    let planned_keys = planned["key_count"].as_u64().expect("planned key count");
    assert!(planned_keys > 0);
    assert_eq!(
        std::str::from_utf8(&preview.stderr)?,
        "kept: 1; planned: 1; removed: 0; keys deleted: 0; keys failed: 0\n"
    );

    let purged = run(&["purge-staging"]);
    let text = std::str::from_utf8(&purged.stdout)?;
    assert!(text.contains(&format!("kept: {open_uri}\n")));
    assert!(text.contains(&format!("removed: {committed_uri}; keys deleted: {planned_keys}; keys failed: 0\n")));
    assert_eq!(
        std::str::from_utf8(&purged.stderr)?,
        format!("kept: 1; planned: 0; removed: 1; keys deleted: {planned_keys}; keys failed: 0\n")
    );
    assert_eq!(run(&["cat", &open_uri]).stdout, b"ab\0def\xffhij");

    drop(open);
    let abandoned = run(&["--json", "abandon", &open_uri]);
    let outcome: Value = serde_json::from_slice(&abandoned.stdout)?;
    assert_eq!(outcome["name"], open_name);
    assert_eq!(outcome["version"], open_version.to_string());
    assert_eq!(outcome["status"], "removed");
    let abandoned_keys = outcome["keys_deleted"].as_u64().expect("abandon deleted key count");
    assert!(abandoned_keys > 0);
    assert_eq!(outcome["failed_keys"], json!([]));
    assert_eq!(
        std::str::from_utf8(&abandoned.stderr)?,
        format!("kept: 0; planned: 0; removed: 1; keys deleted: {abandoned_keys}; keys failed: 0\n")
    );
    for args in [vec!["--json", "ls", "--uncommitted"], vec!["ls", "--uncommitted"]] {
        let listing = run(&args);
        assert!(listing.stdout.is_empty());
        assert!(listing.stderr.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn local_prefix_label_commands() -> Result<(), Box<dyn std::error::Error>> {
    let unique = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let files = TempDir(
        std::env::temp_dir().join(format!("lds-label-cli-{}-{unique}", std::process::id())),
    );
    std::fs::create_dir(&files.0)?;
    let root = format!("file://{}", files.0.canonicalize()?.display());
    let store = LiminalDS::new(vec![root.clone()]).await?;
    for name in [
        "sensors/alpha",
        "sensors/temperature/reading",
        "sensors/unlabeled/reading",
        "sensors/zeta",
    ] {
        store.put_json(name, &json!({"value": 7}), JsonCompression::None, json!({})).await?;
    }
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
        assert!(result.stderr.is_empty(), "lds {args:?}: unexpected stderr: {result:?}");
        String::from_utf8(result.stdout).expect("text output is UTF-8")
    };
    let prefix = "sensors/temperature/";
    assert_eq!(run(&["label", prefix, "--add", "-draft", "--add", "keep"]), "");
    assert_eq!(run(&[
        "--json", "label", prefix, "--add", "approved", "--remove", "-draft",
    ]), "");
    assert_eq!(run(&["label", prefix]), "approved\nkeep\n");
    assert_eq!(
        serde_json::from_str::<Value>(&run(&["--json", "label", prefix]))?,
        json!({"name": prefix, "labels": ["approved", "keep"]})
    );

    assert_eq!(
        run(&["ls", "sensors/", "--labels"]),
        "sensors/alpha\nsensors/temperature/ [approved, keep]\nsensors/unlabeled/\nsensors/zeta\n"
    );
    let directories = json_lines(&run(&["ls", "sensors/", "--labels", "--json"]))?
        .into_iter()
        .filter(|entry| entry["type"] == "prefix")
        .collect::<Vec<_>>();
    assert_eq!(directories, vec![
        json!({"name": prefix, "type": "prefix", "labels": ["approved", "keep"]}),
        json!({"name": "sensors/unlabeled/", "type": "prefix", "labels": []}),
    ]);

    for long in [false, true] {
        let mut args = vec!["ls", "sensors/", "-R", "--json"];
        if long {
            args.push("-l");
        }
        let expected_items = json_lines(&run(&args))?;
        args.push("--labels");
        let records = json_lines(&run(&args))?;
        let prefixes = records.iter().filter(|entry| entry["type"] == "prefix")
            .cloned().collect::<Vec<_>>();
        assert_eq!(prefixes, vec![
            json!({"name": prefix, "type": "prefix", "labels": ["approved", "keep"]}),
        ]);
        let items = records.into_iter().filter(|entry| entry["type"] == "leaf")
            .map(|mut entry| {
                entry.as_object_mut().expect("item record").remove("type");
                entry
            }).collect::<Vec<_>>();
        assert_eq!(items, expected_items, "recursive listing with long={long}");
    }

    assert_eq!(
        run(&["ls", "sensors/temp", "-R", "--labels"]),
        format!("sensors/temperature/ [approved, keep]\n{}", run(&["ls", "sensors/temp", "-R"]))
    );

    let recursive = run(&["ls", "sensors/", "-R", "--labels"]);
    let names = recursive.lines().skip(1)
        .map(|line| line.split_whitespace().next().expect("listing name"))
        .collect::<Vec<_>>();
    assert_eq!(names, [
        "sensors/alpha",
        prefix,
        "sensors/temperature/reading",
        "sensors/unlabeled/reading",
        "sensors/zeta",
    ]);
    assert!(recursive.lines().any(|line| line == "sensors/temperature/ [approved, keep]"));
    let limited = json_lines(&run(&[
        "ls", "sensors/", "-R", "--labels", "--limit", "2", "--json",
    ]))?;
    assert_eq!(limited.len(), 2);
    assert_eq!(limited[0]["name"], "sensors/alpha");
    assert_eq!(limited[1], json!({
        "name": prefix, "type": "prefix", "labels": ["approved", "keep"],
    }));
    Ok(())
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
        json_name,
        "--version",
        second_version,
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
        assert_eq!(outcome["key_count"], 5);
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
        assert_eq!(outcome["keys_deleted"].as_array().unwrap().len(), 5);
        assert_eq!(outcome["failed_keys"], json!([]));
    }
    assert_eq!(stderr, "removed: 4; planned: 0; skipped: 0; failed: 0; keys deleted: 20; keys failed: 0\n");
    let empty_listing = run(&listing_args);
    assert_eq!(empty_listing, "");
    Ok(())
}
