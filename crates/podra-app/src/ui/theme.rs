//! Obsidian Dark tokens mapped directly from `.stitch/DESIGN.md` ("Podra Workstation").

use gpui::{Rgba, rgb};

/// Frameless studio canvas background (`#0B0B0D`).
pub const BG_CANVAS: u32 = 0x0b0b0d;
/// Titlebar and right-hand `AGENTS` rail surface (`#111114`).
pub const BG_CHROME: u32 = 0x111114;
/// Floating micro-pills and inline device selector pills (`#16161A`).
pub const BG_PILL: u32 = 0x16161a;
/// Subtle hover fill for ghost controls (`#1E1E24`).
pub const BG_HOVER: u32 = 0x1e1e24;
/// Deep phone screen inner recess (`#070708`).
pub const BG_SCREEN_RECESS: u32 = 0x070708;

/// Crisp 1px hairline border (`#27272F`).
pub const BORDER_HAIRLINE: u32 = 0x27272f;
/// Subtle outer phone bezel hairline (`#32323C`).
pub const BORDER_BEZEL: u32 = 0x32323c;

/// Primary monochrome ink (`#F4F4F5`).
pub const TEXT_PRIMARY: u32 = 0xf4f4f5;
/// Secondary muted ink (`#A1A1AA`).
pub const TEXT_MUTED: u32 = 0xa1a1aa;
/// Quiet metadata & idle ink (`#71717A`).
pub const TEXT_SUBTLE: u32 = 0x71717a;

/// High-contrast monochrome primary button (`#FAFAFA` / `#09090B`).
pub const BTN_PRIMARY_BG: u32 = 0xfafafa;
pub const BTN_PRIMARY_FG: u32 = 0x09090b;

/// Semantic micro-indicators ONLY (never decorative).
pub const EMERALD_DOT: u32 = 0x10b981;
pub const AMBER_DOT: u32 = 0xf59e0b;
pub const AMBER_RING: u32 = 0xd97706;
pub const AMBER_TINT: u32 = 0x231a0e;
pub const AMBER_TEXT: u32 = 0xfcd34d;
pub const ERROR_TEXT: u32 = 0xf87171;

#[must_use]
pub fn color(hex: u32) -> Rgba {
    rgb(hex)
}
