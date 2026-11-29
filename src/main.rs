// Copyright (c) 2026 Sudesh
// SPDX-License-Identifier: MIT

use clap::Parser;
use kafkaloom::api::{AppState, build_router};
use kafkaloom::auth::AuthManager;
use kafkaloom::config_store::ConfigStore;
use kafkaloom::demo::DemoCluster;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(
    name = "kafkaloom",
    version,
    about = "Kafkaloom — Modern Kafka GUI & Cluster Management Studio (Apache Kafka, Confluent, AWS MSK, Redpanda, Aiven, Event Hubs, and more)"
)]
struct Cli {
    /// Interface to bind HTTP server to
    #[arg(long, env = "KAFKALOOM_HOST", default_value = "127.0.0.1")]
    host: String,

    /// Port to listen on (0 picks an ephemeral free port)
    #[arg(short, long, env = "KAFKALOOM_PORT", default_value_t = 8080)]
    port: u16,

    /// Path to cluster profiles JSON file
    #[arg(short, long, env = "KAFKALOOM_CONFIG")]
    config: Option<PathBuf>,

    /// Path to app users JSON file
    #[arg(long, env = "KAFKALOOM_USERS")]
    users: Option<PathBuf>,

    /// Disable user authentication (allow anonymous local access)
    #[arg(long, env = "KAFKALOOM_NO_AUTH", default_value_t = false)]
    no_auth: bool,

    /// Bootstrap initial admin username on first run (requires --admin-password)
    #[arg(long, env = "KAFKALOOM_ADMIN_USER")]
    admin_user: Option<String>,

    /// Bootstrap initial admin password on first run (min 8 chars)
    #[arg(long, env = "KAFKALOOM_ADMIN_PASSWORD")]
    admin_password: Option<String>,

    /// Open Kafkaloom automatically in your browser
    #[arg(long, env = "KAFKALOOM_OPEN", default_value_t = false)]
    open: bool,

    /// Launch in Desktop App Window mode (frameless Chrome/Edge app window when available)
    #[arg(long, env = "KAFKALOOM_DESKTOP", default_value_t = false)]
    desktop: bool,

    /// Enforce global read-only mode across all clusters (blocks mutating operations)
    #[arg(long, env = "KAFKALOOM_READ_ONLY", default_value_t = false)]
    read_only: bool,

    /// Disable the built-in Demo Sandbox profile on first initialization
    #[arg(long, env = "KAFKALOOM_NO_DEMO", default_value_t = false)]
    no_demo: bool,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("kafkaloom=info,tower_http=info")),
        )
        .init();

    let cli = Cli::parse();
    let store = ConfigStore::load_or_init(cli.config, !cli.no_demo)?;
    let config_path = store.config_path().display().to_string();

    let bootstrap_admin = match (cli.admin_user, cli.admin_password) {
        (Some(u), Some(p)) if !u.trim().is_empty() && !p.is_empty() => Some((u, p)),
        _ => None,
    };
    let auth = AuthManager::load_or_init(!cli.no_auth, cli.users, bootstrap_admin)?;
    let users_path = auth.users_path().display().to_string();
    let auth_enabled = auth.enabled;
    let setup_required = auth.setup_required().await;

    let state = Arc::new(AppState {
        store,
        auth,
        demo: DemoCluster::new(),
        global_read_only: cli.read_only,
    });

    let app = build_router(state);
    let addr: SocketAddr = format!("{}:{}", cli.host, cli.port).parse()?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let bound = listener.local_addr()?;
    let display_host = if bound.ip().is_unspecified() {
        "127.0.0.1".to_string()
    } else {
        bound.ip().to_string()
    };
    let url = format!("http://{display_host}:{}", bound.port());

    println!();
    println!("  ╔══════════════════════════════════════════════════════════╗");
    println!("  ║  Kafkaloom v{} — Kafka Cluster Management Studio      ║", env!("CARGO_PKG_VERSION"));
    println!("  ╚══════════════════════════════════════════════════════════╝");
    println!("  • UI & API : {url}");
    println!("  • Config   : {config_path}");
    println!(
        "  • Auth     : {}",
        if !auth_enabled {
            "Disabled (--no-auth)".to_string()
        } else if setup_required {
            format!("Enabled (first-run Admin setup on UI) · {users_path}")
        } else {
            format!("Enabled (RBAC) · {users_path}")
        }
    );
    println!(
        "  • Mode     : {}",
        if cli.read_only {
            "READ-ONLY (mutations blocked)"
        } else {
            "Read/Write"
        }
    );
    println!("  • Press Ctrl+C to stop.");
    println!();

    if cli.desktop {
        launch_desktop_window(&url);
    } else if cli.open {
        let _ = open::that(&url);
    }

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    Ok(())
}

fn launch_desktop_window(url: &str) {
    #[cfg(target_os = "windows")]
    {
        let candidates = [
            r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
            r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
            r"C:\Program Files\Google\Chrome\Application\chrome.exe",
            r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
        ];
        for bin in candidates {
            if std::path::Path::new(bin).exists() {
                let mut cmd = std::process::Command::new(bin);
                cmd.arg(format!("--app={url}"))
                    .arg("--window-size=1440,920");
                if cmd.spawn().is_ok() {
                    return;
                }
            }
        }
    }

    #[cfg(target_os = "macos")]
    {
        let candidates = [
            "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
            "/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge",
        ];
        for bin in candidates {
            if std::path::Path::new(bin).exists() {
                if std::process::Command::new(bin)
                    .arg(format!("--app={url}"))
                    .spawn()
                    .is_ok()
                {
                    return;
                }
            }
        }
    }

    #[cfg(target_os = "linux")]
    {
        for bin in ["google-chrome", "chromium", "chromium-browser", "microsoft-edge"] {
            if std::process::Command::new(bin)
                .arg(format!("--app={url}"))
                .spawn()
                .is_ok()
            {
                return;
            }
        }
    }

    let _ = open::that(url);
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    tracing::info!("Shutdown signal received, stopping Kafkaloom...");
}
