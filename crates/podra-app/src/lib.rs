#![deny(clippy::all)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

pub mod agent;
pub mod mcp_config;
pub mod store;
pub mod ui;
pub mod video;
