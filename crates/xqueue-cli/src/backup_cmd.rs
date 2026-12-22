//! S3 backup CLI subcommand (`now`, `list`, `restore`, `status`).

use xqueue_server::config::{CliConfigOverrides, ServerConfig};

pub async fn run_backup(action: &str, key: Option<&str>, force: bool) -> i32 {
    let cfg = match ServerConfig::resolve(CliConfigOverrides::default()) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(2);
        }
    };
    let Some(s3_cfg) = cfg.s3_backup else {
        eprintln!("S3 backup is not enabled (set S3_BACKUP_ENABLED=true and S3_* env vars)");
        std::process::exit(2);
    };
    let mgr = match xqueue_storage::S3BackupManager::new(s3_cfg, None) {
        Ok(m) => m,
        Err(e) => {
            eprintln!("S3 backup init error: {e}");
            std::process::exit(1);
        }
    };
    match action {
        "now" => match mgr.backup_now().await {
            Ok((k, meta)) => {
                println!(
                    "{}",
                    serde_json::json!({ "ok": true, "key": k, "meta": meta })
                );
                0
            }
            Err(e) => {
                eprintln!("Backup failed: {e}");
                1
            }
        },
        "list" => match mgr.list_backups().await {
            Ok(list) => {
                println!("{}", serde_json::to_string_pretty(&list).unwrap_or_default());
                0
            }
            Err(e) => {
                eprintln!("Backup list failed: {e}");
                1
            }
        },
        "restore" => {
            let Some(k) = key else {
                eprintln!("--key is required for backup restore");
                std::process::exit(2);
            };
            match mgr.restore(k, force).await {
                Ok(meta) => {
                    println!("{}", serde_json::json!({ "ok": true, "restored": meta }));
                    0
                }
                Err(e) => {
                    eprintln!("Restore failed: {e}");
                    1
                }
            }
        }
        "status" => {
            let m = mgr.metrics();
            println!("{}", serde_json::to_string_pretty(&m).unwrap_or_default());
            0
        }
        other => {
            eprintln!("Unknown backup action '{other}'");
            2
        }
    }
}
