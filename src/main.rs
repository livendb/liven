#![forbid(unsafe_code)]
#![allow(
    clippy::manual_strip,
    clippy::cloned_ref_to_slice_refs,
    clippy::match_like_matches_macro,
    clippy::large_enum_variant,
    clippy::should_implement_trait,
    clippy::too_many_arguments,
    clippy::ptr_arg,
    clippy::vec_init_then_push,
    clippy::collapsible_if
)]

mod cli;
#[cfg(feature = "mcp")]
mod mcp;

#[cfg(feature = "tui")]
mod tui;

use tracing_subscriber::{EnvFilter, fmt};

/// Initialize logging with tracing-subscriber
/// Defaults to info level, can be overridden with RUST_LOG environment variable
fn init_logging() {
    // Default to info level, override with RUST_LOG if set
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));

    fmt::fmt()
        .with_env_filter(filter)
        .with_target(true) // Show module names
        .with_thread_ids(false) // Keep output clean
        .init();
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Check if this is a status command - if so, run it without logging
    let args: Vec<String> = std::env::args().collect();
    // MCP owns stdout. Skip the normal logger and all database startup paths.
    #[cfg(feature = "mcp")]
    if args.get(1).is_some_and(|arg| arg == "mcp") {
        if args.len() != 2 {
            return Err("usage: liven mcp (set LIVEN_MCP_ADDR and LIVEN_MCP_KEY)".into());
        }
        return mcp::run().await.map_err(Into::into);
    }
    #[cfg(not(feature = "mcp"))]
    if args.get(1).is_some_and(|arg| arg == "mcp") {
        eprintln!(
            "This command requires the 'mcp' feature.\nRecompile with: cargo build --features mcp (or --features full)"
        );
        std::process::exit(1);
    }
    if args.len() > 1 && args[1] == "status" {
        // Run status command without initializing logging
        cli::run_cli().await
    } else {
        // Initialize logging for all other commands
        init_logging();
        cli::run_cli().await
    }
}
