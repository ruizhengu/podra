#![deny(clippy::all)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

use gpui::{
    App, Bounds, Context, SharedString, Window, WindowBounds, WindowOptions, div, prelude::*, px,
    rgb, size,
};
use gpui_platform::application;
use podra_core::FleetConfig;

struct PodraWorkstation {
    socket_path: SharedString,
}

impl Render for PodraWorkstation {
    fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
        div()
            .flex()
            .flex_col()
            .size_full()
            .bg(rgb(0x0b0b0d))
            .text_color(rgb(0xf4f4f5))
            .justify_center()
            .items_center()
            .gap_2()
            .child("Podra Workstation")
            .child(
                div()
                    .text_color(rgb(0x71717a))
                    .child(format!("daemon: {}", self.socket_path)),
            )
    }
}

fn main() {
    let config = FleetConfig::default();
    let socket_path: SharedString = config.socket_path.display().to_string().into();

    application().run(move |cx: &mut App| {
        let bounds = Bounds::centered(None, size(px(1440.0), px(900.0)), cx);
        cx.open_window(
            WindowOptions {
                window_bounds: Some(WindowBounds::Windowed(bounds)),
                ..Default::default()
            },
            move |_, cx| {
                cx.new(|_| PodraWorkstation {
                    socket_path: socket_path.clone(),
                })
            },
        )
        .detach_and_log_err(cx);
        cx.activate(true);
    });
}
