use anyhow::{Context, Result};
use clap::Parser;
use owo_colors::OwoColorize;
use std::fs;
use std::io::{self, Write};
use std::time::Instant;
use tinystack::cli::{Cli, Commands};
use tinystack::config::Config;
use tinystack::services::RunningStack;
use tinystack::state::AppState;

fn use_color() -> bool {
    std::env::var_os("NO_COLOR").is_none()
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Init { config, force } => {
            if config.exists() && !force {
                anyhow::bail!(
                    "{} already exists (pass --force to overwrite)",
                    config.display()
                );
            }
            fs::write(&config, Config::starter_toml())
                .with_context(|| format!("Failed to write {}", config.display()))?;
            let cfg = Config::load_or_default(&config)?;
            if use_color() {
                println!(
                    "{} Generated {}",
                    "✓".bright_blue().bold(),
                    config.display().to_string().bold()
                );
            } else {
                println!("Generated {}", config.display());
            }
            println!("\n# Add to your .env:\n{}", cfg.render_env());
        }

        Commands::Env { config } => {
            let cfg = Config::load_or_default(&config)?;
            println!("{}", cfg.render_env());
        }

        Commands::Reset {
            config,
            data_dir,
            yes,
        } => {
            let cfg = Config::load_or_default(&config)?;
            let target = data_dir.unwrap_or(cfg.data_dir);
            if !target.exists() {
                println!("Nothing to wipe ({} does not exist).", target.display());
                return Ok(());
            }
            if !yes {
                print!("Wipe local tinystack data at {}? [y/N]: ", target.display());
                io::stdout().flush()?;
                let mut answer = String::new();
                io::stdin().read_line(&mut answer)?;
                if !matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes") {
                    println!("Aborted.");
                    return Ok(());
                }
            }
            fs::remove_dir_all(&target)
                .with_context(|| format!("Failed to remove {}", target.display()))?;
            println!("Wiped {}", target.display());
        }

        Commands::Up {
            config,
            data_dir,
            ephemeral,
            only,
        } => {
            let t0 = Instant::now();
            let mut cfg = Config::load_or_default(&config)?;
            if let Some(dir) = data_dir {
                cfg.data_dir = dir;
            }
            if let Some(filter) = only {
                cfg.apply_only_filter(&filter);
            }

            let state = AppState::new(cfg, ephemeral)?;
            let stack = RunningStack::start(state).await?;
            let boot_ms = t0.elapsed().as_millis();

            let mode_label = if ephemeral {
                "ephemeral (RAM)"
            } else {
                "local disk"
            };
            if use_color() {
                println!(
                    "\n{} {}  {}",
                    "tinystack".bold().bright_blue(),
                    format!("v{}", env!("CARGO_PKG_VERSION")).dimmed(),
                    format!("ready in {boot_ms}ms · {mode_label}").yellow()
                );
                println!("{}", "─".repeat(64).dimmed());
                for svc in &stack.services {
                    println!("  {:<20} {}", svc.name.bold(), svc.endpoint.bright_blue());
                }
                println!("{}", "─".repeat(64).dimmed());
                println!(
                    "{}",
                    "Press Ctrl+C to flush state and stop cleanly.".dimmed()
                );
            } else {
                println!(
                    "\ntinystack v{} ready in {}ms ({})",
                    env!("CARGO_PKG_VERSION"),
                    boot_ms,
                    mode_label
                );
                for svc in &stack.services {
                    println!("  {:<20} {}", svc.name, svc.endpoint);
                }
                println!("Press Ctrl+C to stop.");
            }

            tokio::signal::ctrl_c().await?;
            println!("\nShutting down tinystack...");
            stack.shutdown().await;
            println!("Stopped cleanly.");
        }
    }

    Ok(())
}
