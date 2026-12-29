use clap::{Parser, Subcommand};
use std::path::PathBuf;

#[derive(Debug, Parser)]
#[command(
    name = "tinystack",
    version,
    about = "Zero-Docker local cloud in one Rust binary — S3, Redis, SMTP catcher, cron runner, and web dashboard."
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Boot all enabled local cloud services concurrently + live web dashboard.
    Up {
        /// Path to tinystack.toml configuration file.
        #[arg(long, default_value = "tinystack.toml")]
        config: PathBuf,

        /// Directory for local persistence (ignored when --ephemeral is set).
        #[arg(long)]
        data_dir: Option<PathBuf>,

        /// Run purely in memory without reading or writing disk state (ideal for CI).
        #[arg(long)]
        ephemeral: bool,

        /// Comma-separated subset of services to run (e.g. s3,redis,smtp,cron).
        #[arg(long, value_delimiter = ',')]
        only: Option<Vec<String>>,
    },

    /// Generate a commented tinystack.toml and print ready-to-paste .env variables.
    Init {
        /// Destination path for configuration file.
        #[arg(long, default_value = "tinystack.toml")]
        config: PathBuf,

        /// Overwrite existing tinystack.toml if present.
        #[arg(long)]
        force: bool,
    },

    /// Print shell-ready .env lines matching the current tinystack.toml configuration.
    Env {
        /// Path to tinystack.toml configuration file.
        #[arg(long, default_value = "tinystack.toml")]
        config: PathBuf,
    },

    /// Wipe local .tinystack/ persisted data (S3 buckets, Redis snapshots, captured emails).
    Reset {
        /// Path to tinystack.toml configuration file.
        #[arg(long, default_value = "tinystack.toml")]
        config: PathBuf,

        /// Override data directory to wipe.
        #[arg(long)]
        data_dir: Option<PathBuf>,

        /// Skip confirmation prompt and wipe immediately.
        #[arg(long, short = 'y')]
        yes: bool,
    },
}
