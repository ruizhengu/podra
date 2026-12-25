---
name: "Podra Workstation"
description: "Ultra-minimal obsidian dark native macOS GPUI design system for Podra, inspired by Claude Code, Zed, Orca, and Linear."
---

## Overview

Podra Workstation is an ultra-minimal, high-craft native macOS developer workstation built in Rust (GPUI / Metal). Inspired by Claude Code, Zed, Orca, and Linear, it strips away SaaS chrome, colored cards, and drop shadows in favor of a quiet obsidian dark studio canvas, razor-thin 1px hairline dividers, high-contrast monochrome controls, and micro semantic status dots.

## Colors

The workstation runs exclusively in **Obsidian Dark** neutral monochrome. Zero blue SaaS tint, zero bright filled primary blue buttons, and zero glassy cards. All chrome is neutral charcoal/zinc; color is reserved strictly for micro semantic status indicators: a tiny **Emerald** dot (`#10B981`) for active agent ownership and healthy daemon status, and a quiet **Warm Amber** dot (`#F59E0B`) plus a crisp thin bezel halo exclusively for Paused / Human Takeover states.

- **Monochrome Primary (`dark-primary` / `dark-on-primary`):** High-contrast `#FAFAFA` fill with `#09090B` ink for primary actions (`Hand Back`).
- **Neutral Charcoal Surfaces (`dark-surface` → `dark-surface-container-highest`):** Subtle luminance steps (`#0B0B0D`, `#111114`, `#16161A`, `#1E1E24`) separated by 1px hairline dividers (`#27272F`).
- **Semantic Micro-Dots (`emerald-dot`, `amber-dot`, `amber-ring`):** Never used decoratively.

```yaml
colors:
  emerald-dot: "#10B981"
  amber-dot: "#F59E0B"
  amber-ring: "#D97706"
  amber-tint: "#231A0E"
  on-amber-tint: "#FCD34D"
  zinc-muted: "#71717A"
  light:
    primary: "#18181B"
    on-primary: "#FAFAFA"
    primary-container: "#27272A"
    on-primary-container: "#FAFAFA"
    secondary: "#3F3F46"
    on-secondary: "#FAFAFA"
    tertiary: "#B45309"
    on-tertiary: "#FFFFFF"
    error: "#DC2626"
    on-error: "#FFFFFF"
    background: "#FAFAFA"
    on-background: "#09090B"
    surface: "#FAFAFA"
    surface-container-lowest: "#FFFFFF"
    surface-container-low: "#F4F4F5"
    surface-container: "#E4E4E7"
    surface-container-high: "#D4D4D8"
    surface-container-highest: "#A1A1AA"
    on-surface: "#09090B"
    on-surface-variant: "#52525B"
    outline: "#71717A"
    outline-variant: "#E4E4E7"
    inverse-surface: "#18181B"
    inverse-on-surface: "#FAFAFA"
  dark:
    primary: "#FAFAFA"
    on-primary: "#09090B"
    primary-container: "#F4F4F5"
    on-primary-container: "#09090B"
    secondary: "#D4D4D8"
    on-secondary: "#09090B"
    tertiary: "#F59E0B"
    on-tertiary: "#18120B"
    error: "#F87171"
    on-error: "#450A0A"
    background: "#0B0B0D"
    on-background: "#F4F4F5"
    surface: "#0B0B0D"
    surface-container-lowest: "#070708"
    surface-container-low: "#111114"
    surface-container: "#16161A"
    surface-container-high: "#1E1E24"
    surface-container-highest: "#27272F"
    on-surface: "#F4F4F5"
    on-surface-variant: "#A1A1AA"
    outline: "#52525B"
    outline-variant: "#27272F"
    inverse-surface: "#FAFAFA"
    inverse-on-surface: "#09090B"
```

## Typography

Tight, quiet native macOS hierarchy pairing **Albert Sans** for crisp UI titles, **Lato** for understated controls and labels, and **Source Code Pro** (`tabular-nums`) for MCP tool streams, device serials, and memory telemetry. No oversized web headlines.

```yaml
typography:
  display-lg:
    fontFamily: "Albert Sans"
    fontSize: 32px
    fontWeight: 600
    lineHeight: 38px
    letterSpacing: -0.5px
  display-lg-mobile:
    fontFamily: "Albert Sans"
    fontSize: 24px
    fontWeight: 600
    lineHeight: 30px
    letterSpacing: -0.3px
  headline-lg:
    fontFamily: "Albert Sans"
    fontSize: 16px
    fontWeight: 600
    lineHeight: 22px
    letterSpacing: -0.2px
  headline-md:
    fontFamily: "Albert Sans"
    fontSize: 14px
    fontWeight: 600
    lineHeight: 20px
    letterSpacing: -0.15px
  title-sm:
    fontFamily: "Albert Sans"
    fontSize: 13px
    fontWeight: 600
    lineHeight: 18px
    letterSpacing: -0.1px
  body-md:
    fontFamily: "Lato"
    fontSize: 13px
    fontWeight: 400
    lineHeight: 18px
    letterSpacing: 0px
  body-sm:
    fontFamily: "Lato"
    fontSize: 12px
    fontWeight: 400
    lineHeight: 16px
    letterSpacing: 0px
  label-lg:
    fontFamily: "Lato"
    fontSize: 13px
    fontWeight: 700
    lineHeight: 18px
    letterSpacing: 0px
  label-md:
    fontFamily: "Lato"
    fontSize: 12px
    fontWeight: 700
    lineHeight: 16px
    letterSpacing: 0.1px
  label-sm:
    fontFamily: "Lato"
    fontSize: 12px
    fontWeight: 700
    lineHeight: 14px
    letterSpacing: 0.4px
  mono-md:
    fontFamily: "Source Code Pro"
    fontSize: 12px
    fontWeight: 500
    lineHeight: 17px
    letterSpacing: 0px
  mono-sm:
    fontFamily: "Source Code Pro"
    fontSize: 12px
    fontWeight: 500
    lineHeight: 15px
    letterSpacing: 0px
```

## Layout & Spacing

The 1440×900 native macOS window opens with an ultra-slim 40px titlebar above a frameless two-pane split: the **Studio Device Wall** (~70%, `col-span-8` or `flex-1`) on the left and the **Agent Stream Rail** (~30%, `w-[420px]`) on the right, separated by a single 1px hairline border (`border-dark-outline-variant`). Devices float directly on the quiet `#0B0B0D` studio canvas with no outer card boxes; agent rows in the right rail are flat, hairline-divided sections with generous breathing room.

```yaml
spacing:
  unit-1: 4px
  unit-2: 8px
  unit-3: 12px
  unit-4: 16px
  unit-5: 20px
  unit-6: 24px
  unit-8: 32px
```

## Elevation & Depth

Zero drop shadows, zero glassy blur, zero nested SaaS cards. Depth is communicated strictly through subtle obsidian luminance steps (`#0B0B0D` studio canvas, `#111114` rail/titlebar, `#16161A` micro-pills) and 1px hairline borders (`#27272F`). Human Takeover focus uses a crisp 1.5px warm-amber bezel halo (`border-amber-ring`) without outer glow blobs.

## Shapes

Sharp, disciplined developer-tool geometry: 4px for status tags, 6px for monochrome buttons and inline device pills, 8px for floating micro-toolbars, and 22px for minimalist razor-thin phone bezels.

```yaml
rounded:
  xs: 4px
  sm: 6px
  DEFAULT: 8px
  md: 10px
  lg: 14px
  bezel: 22px
  full: 9999px
```

## Motion & Micro-interaction

Mechanical 80ms state changes for ghost buttons and inline pills; 160ms focus transitions when entering or exiting Human Control mode. Zero decorative pulsing.

```yaml
motion:
  state-change:
    duration: 80ms
    delay: 0ms
    timingFunction: ease-out
  focus-shift:
    duration: 160ms
    delay: 0ms
    timingFunction: cubic-bezier(0.2, 0, 0, 1)
```

## Voice & Content Strategy

Ultra-terse, lowercase-friendly developer telemetry:

- **Agent labels:** `Agent 1` + muted `claude / fix-auth`
- **MCP stream:** `▸ snap.restore logged_in`, `▸ apk.install debug.apk`, `▸ env dark=on locale=ar`
- **Status:** `Paused · 1 MCP call parked (app_install)`, `Human Control · Direct Input`
- **Actions:** `Take Over`, `Save Snapshot`, `Hand Back`, `+ Clone`
