#![deny(clippy::all)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

use std::process::ExitCode;

use podra_core::FleetConfig;

fn main() -> ExitCode {
    let config = FleetConfig::default();
    println!(
        "podra v{} (socket: {})",
        env!("CARGO_PKG_VERSION"),
        config.socket_path.display()
    );
    ExitCode::SUCCESS
}
