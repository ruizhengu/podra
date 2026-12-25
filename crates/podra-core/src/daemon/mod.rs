mod auth;
mod client;
mod protocol;
mod server;
mod trust;

pub use auth::{AuthToken, ClientRole, DaemonAuth};
pub use client::DaemonClient;
pub use server::{DaemonHandle, DaemonLimits, DaemonServer};

pub(super) const SOCKET_DIR_MODE: u32 = 0o700;
pub(super) const SOCKET_FILE_MODE: u32 = 0o600;
