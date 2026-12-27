use gpui::{
    AnyElement, Context, IntoElement, MouseButton, MouseDownEvent, MouseUpEvent, ObjectFit, canvas,
    div, img, prelude::*, px,
};
use podra_core::{DeviceKind, DeviceSnapshot, DeviceState};

use crate::ui::theme::{
    AMBER_DOT, AMBER_RING, AMBER_TEXT, BG_CANVAS, BG_CHROME, BG_PILL, BG_SCREEN_RECESS,
    BORDER_BEZEL, BORDER_HAIRLINE, BTN_PRIMARY_BG, BTN_PRIMARY_FG, EMERALD_DOT, ERROR_TEXT,
    TEXT_MUTED, TEXT_PRIMARY, TEXT_SUBTLE, color,
};
use crate::ui::workstation::{PodraWorkstation, SdkSetupState};

impl PodraWorkstation {
    pub(super) fn render_device_wall(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let wall_devices = self.store.wall_devices();
        let idle_usb = self.store.idle_usb_devices();
        let takeover_active_id = self.store.active_takeover_device().cloned();

        let tiles: Vec<AnyElement> = wall_devices
            .into_iter()
            .map(|dev| {
                let dimmed = takeover_active_id
                    .as_ref()
                    .is_some_and(|tid| tid != &dev.id);
                self.render_device_tile(dev, dimmed, cx).into_any_element()
            })
            .collect();

        let usb_pills: Vec<AnyElement> = idle_usb
            .into_iter()
            .map(|usb| {
                let id = usb.id.clone();
                div()
                    .px_3()
                    .py_1()
                    .rounded(px(6.0))
                    .bg(color(BG_PILL))
                    .border_1()
                    .border_color(color(BORDER_HAIRLINE))
                    .text_size(px(12.0))
                    .text_color(color(TEXT_MUTED))
                    .cursor_pointer()
                    .on_mouse_down(
                        MouseButton::Left,
                        cx.listener(move |view, _, _, cx| view.on_bind_usb(id.clone(), cx)),
                    )
                    .child(format!("USB · {} (Free — click to assign)", usb.name))
                    .into_any_element()
            })
            .collect();

        div()
            .flex_1()
            .h_full()
            .bg(color(BG_CANVAS))
            .track_focus(&self.device_focus)
            .on_key_down(cx.listener(Self::on_device_key_down))
            .flex()
            .flex_col()
            .justify_between()
            .p_6()
            .child(
                div()
                    .flex_1()
                    .w_full()
                    .flex()
                    .flex_row()
                    .flex_wrap()
                    .items_center()
                    .justify_center()
                    .gap_8()
                    .when(tiles.is_empty(), |this| {
                        this.child(self.render_empty_wall_state(cx))
                    })
                    .children(tiles),
            )
            .child(
                div()
                    .w_full()
                    .pt_3()
                    .border_t_1()
                    .border_color(color(BORDER_HAIRLINE))
                    .flex()
                    .items_center()
                    .justify_between()
                    .child(div().flex().items_center().gap_2().children(usb_pills))
                    .child(
                        div()
                            .px_3()
                            .py_1()
                            .rounded(px(6.0))
                            .border_1()
                            .border_color(color(BORDER_HAIRLINE))
                            .text_size(px(12.0))
                            .text_color(color(TEXT_SUBTLE))
                            .cursor_pointer()
                            .on_mouse_down(
                                MouseButton::Left,
                                cx.listener(|view, _, _, cx| view.on_add_device(cx)),
                            )
                            .child("+ Add Device"),
                    ),
            )
    }

    fn render_empty_wall_state(&self, cx: &mut Context<Self>) -> impl IntoElement {
        match &self.sdk_state {
            SdkSetupState::Ready => div()
                .flex()
                .flex_col()
                .items_center()
                .gap_3()
                .child(
                    div()
                        .text_size(px(14.0))
                        .text_color(color(TEXT_PRIMARY))
                        .child("No devices running"),
                )
                .child(
                    div()
                        .text_size(px(12.0))
                        .text_color(color(TEXT_SUBTLE))
                        .child(
                            "Add an Android device to inspect directly or let connected agents claim it.",
                        ),
                )
                .child(
                    div()
                        .mt_1()
                        .px_4()
                        .py_2()
                        .rounded(px(6.0))
                        .bg(color(BTN_PRIMARY_BG))
                        .text_color(color(BTN_PRIMARY_FG))
                        .text_size(px(12.0))
                        .cursor_pointer()
                        .on_mouse_down(
                            MouseButton::Left,
                            cx.listener(|view, _, _, cx| view.on_add_device(cx)),
                        )
                        .child("+ Add Device"),
                )
                .into_any_element(),
            SdkSetupState::Missing { summary } => div()
                .w(px(420.0))
                .p_6()
                .rounded(px(12.0))
                .bg(color(BG_CHROME))
                .border_1()
                .border_color(color(BORDER_HAIRLINE))
                .flex()
                .flex_col()
                .items_start()
                .gap_3()
                .child(
                    div()
                        .text_size(px(14.0))
                        .text_color(color(TEXT_PRIMARY))
                        .child("Android SDK setup required"),
                )
                .child(
                    div()
                        .text_size(px(12.0))
                        .text_color(color(TEXT_MUTED))
                        .child(summary.clone()),
                )
                .child(
                    div()
                        .text_size(px(11.0))
                        .text_color(color(TEXT_SUBTLE))
                        .child(
                            "Podra installs a minimal zero-JDK Android SDK (platform-tools, emulator, API 35 system image) and a Pixel 9 AVD into ~/.podra/sdk. Clicking below accepts the Google Android SDK License.",
                        ),
                )
                .child(
                    div()
                        .mt_1()
                        .flex()
                        .items_center()
                        .gap_3()
                        .child(
                            div()
                                .px_4()
                                .py_2()
                                .rounded(px(6.0))
                                .bg(color(BTN_PRIMARY_BG))
                                .text_color(color(BTN_PRIMARY_FG))
                                .text_size(px(12.0))
                                .cursor_pointer()
                                .on_mouse_down(
                                    MouseButton::Left,
                                    cx.listener(|view, _, _, cx| view.on_setup_android_sdk(cx)),
                                )
                                .child("Setup Android SDK"),
                        )
                        .child(
                            div()
                                .px_3()
                                .py_2()
                                .rounded(px(6.0))
                                .border_1()
                                .border_color(color(BORDER_HAIRLINE))
                                .text_size(px(12.0))
                                .text_color(color(TEXT_MUTED))
                                .cursor_pointer()
                                .on_mouse_down(
                                    MouseButton::Left,
                                    cx.listener(|view, _, _, cx| view.on_add_device(cx)),
                                )
                                .child("+ Add Device anyway"),
                        ),
                )
                .into_any_element(),
            SdkSetupState::Installing { stage } => div()
                .w(px(420.0))
                .p_6()
                .rounded(px(12.0))
                .bg(color(BG_CHROME))
                .border_1()
                .border_color(color(BORDER_HAIRLINE))
                .flex()
                .flex_col()
                .items_start()
                .gap_3()
                .child(
                    div()
                        .text_size(px(14.0))
                        .text_color(color(TEXT_PRIMARY))
                        .child("Installing Android SDK…"),
                )
                .child(
                    div()
                        .text_size(px(12.0))
                        .text_color(color(TEXT_MUTED))
                        .child(stage.clone()),
                )
                .into_any_element(),
            SdkSetupState::Failed { message } => div()
                .w(px(420.0))
                .p_6()
                .rounded(px(12.0))
                .bg(color(BG_CHROME))
                .border_1()
                .border_color(color(BORDER_HAIRLINE))
                .flex()
                .flex_col()
                .items_start()
                .gap_3()
                .child(
                    div()
                        .text_size(px(14.0))
                        .text_color(color(ERROR_TEXT))
                        .child("Android SDK setup failed"),
                )
                .child(
                    div()
                        .text_size(px(12.0))
                        .text_color(color(TEXT_MUTED))
                        .child(message.clone()),
                )
                .child(
                    div()
                        .mt_1()
                        .px_4()
                        .py_2()
                        .rounded(px(6.0))
                        .bg(color(BTN_PRIMARY_BG))
                        .text_color(color(BTN_PRIMARY_FG))
                        .text_size(px(12.0))
                        .cursor_pointer()
                        .on_mouse_down(
                            MouseButton::Left,
                            cx.listener(|view, _, _, cx| view.on_setup_android_sdk(cx)),
                        )
                        .child("Retry Setup"),
                )
                .into_any_element(),
        }
    }

    fn render_device_tile(
        &self,
        dev: &DeviceSnapshot,
        dimmed: bool,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let is_takeover = matches!(dev.state, DeviceState::HumanTakeover { .. });
        let is_selected = self.store.selected_device.as_ref() == Some(&dev.id);
        let bezel_border = if is_takeover {
            color(AMBER_RING)
        } else if is_selected {
            color(BORDER_BEZEL)
        } else {
            color(BORDER_HAIRLINE)
        };

        let (dot_color, owner_label) = match &dev.state {
            DeviceState::Idle => (color(TEXT_SUBTLE), "Idle".to_owned()),
            DeviceState::AgentBound { agent, .. } => (color(EMERALD_DOT), agent.name.clone()),
            DeviceState::HumanTakeover { .. } => {
                (color(AMBER_DOT), "Human Control · Direct Input".to_owned())
            }
        };

        let down_device_id = dev.id.clone();
        let up_device_id = dev.id.clone();
        let bounds_device_id = dev.id.clone();
        let bounds_store = self.screen_bounds.clone();
        let dark_device_id = dev.id.clone();
        let snap_device_id = dev.id.clone();
        let stop_device_id = dev.id.clone();
        let can_stop_idle =
            matches!(dev.state, DeviceState::Idle) && dev.kind != DeviceKind::AndroidUsb;

        let live_frame = self.device_frames.get(&dev.id).map(|f| f.image.clone());
        let screen_caption = match &dev.state {
            DeviceState::HumanTakeover { .. } => "Human Takeover · Direct Input Active".to_owned(),
            DeviceState::AgentBound { agent, .. } => {
                format!("{} · {}", agent.name, dev.serial)
            }
            DeviceState::Idle => format!("Idle · {}", dev.serial),
        };

        let tile_width = if is_takeover { px(276.0) } else { px(244.0) };
        let tile_height = if is_takeover { px(564.0) } else { px(500.0) };

        let mut container = div().flex().flex_col().items_center().gap_2();
        if dimmed {
            container = container.opacity(0.62);
        }

        container
            // Whisper-quiet single-line header floating above the bezel.
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap_2()
                    .child(
                        div()
                            .text_size(px(12.0))
                            .text_color(color(TEXT_PRIMARY))
                            .child(dev.name.clone()),
                    )
                    .child(div().w(px(6.0)).h(px(6.0)).rounded_full().bg(dot_color))
                    .child(
                        div()
                            .text_size(px(12.0))
                            .text_color(if is_takeover {
                                color(AMBER_TEXT)
                            } else {
                                color(TEXT_MUTED)
                            })
                            .child(owner_label),
                    ),
            )
            // Razor-thin minimalist phone bezel floating directly on #0B0B0D.
            .child(
                div()
                    .w(tile_width)
                    .h(tile_height)
                    .p(px(6.0))
                    .rounded(px(22.0))
                    .bg(color(BG_CHROME))
                    .border_1()
                    .border_color(bezel_border)
                    .child(
                        div()
                            .relative()
                            .size_full()
                            .rounded(px(16.0))
                            .overflow_hidden()
                            .bg(color(BG_SCREEN_RECESS))
                            .cursor_pointer()
                            .on_mouse_down(
                                MouseButton::Left,
                                cx.listener(move |view, ev: &MouseDownEvent, window, cx| {
                                    view.on_device_mouse_down(
                                        down_device_id.clone(),
                                        ev.position,
                                        window,
                                        cx,
                                    );
                                }),
                            )
                            .on_mouse_up(
                                MouseButton::Left,
                                cx.listener(move |view, ev: &MouseUpEvent, _, cx| {
                                    view.on_device_mouse_up(up_device_id.clone(), ev.position, cx);
                                }),
                            )
                            .when_some(live_frame, |this, frame_img| {
                                this.child(
                                    img(frame_img).size_full().object_fit(ObjectFit::Contain),
                                )
                            })
                            .when(!self.device_frames.contains_key(&dev.id), |this| {
                                this.flex()
                                    .flex_col()
                                    .justify_between()
                                    .p_4()
                                    .child(
                                        div()
                                            .flex()
                                            .items_center()
                                            .justify_between()
                                            .child(
                                                div()
                                                    .text_size(px(11.0))
                                                    .text_color(color(TEXT_SUBTLE))
                                                    .child(dev.serial.clone()),
                                            )
                                            .child(
                                                div()
                                                    .text_size(px(11.0))
                                                    .text_color(color(TEXT_SUBTLE))
                                                    .child(dev.api_level.map_or_else(
                                                        || "Android".to_owned(),
                                                        |api| format!("API {api}"),
                                                    )),
                                            ),
                                    )
                                    .child(
                                        div()
                                            .flex()
                                            .flex_col()
                                            .items_center()
                                            .gap_2()
                                            .child(
                                                div()
                                                    .text_size(px(12.0))
                                                    .text_color(color(TEXT_PRIMARY))
                                                    .child(screen_caption),
                                            )
                                            .child(
                                                div()
                                                    .text_size(px(11.0))
                                                    .text_color(color(TEXT_SUBTLE))
                                                    .child("Waiting for display…"),
                                            ),
                                    )
                                    .child(
                                        div()
                                            .w(px(72.0))
                                            .h(px(4.0))
                                            .mx_auto()
                                            .rounded_full()
                                            .bg(color(BORDER_BEZEL)),
                                    )
                            })
                            // Transparent canvas tracker capturing exact inner screen bounds.
                            .child(
                                canvas(
                                    move |bounds, _window, _cx| {
                                        bounds_store
                                            .borrow_mut()
                                            .insert(bounds_device_id.clone(), bounds);
                                    },
                                    |_bounds, (), _window, _cx| {},
                                )
                                .absolute()
                                .size_full(),
                            ),
                    ),
            )
            // Floating low-contrast micro-pill below the focused or taken-over device.
            .when(is_selected || is_takeover, |this| {
                this.child(
                    div()
                        .mt_1()
                        .px_2()
                        .py_1()
                        .rounded(px(8.0))
                        .bg(color(BG_PILL))
                        .border_1()
                        .border_color(color(BORDER_HAIRLINE))
                        .flex()
                        .items_center()
                        .gap_2()
                        .child(
                            div()
                                .px_2()
                                .py(px(2.0))
                                .rounded(px(4.0))
                                .text_size(px(11.0))
                                .text_color(color(TEXT_MUTED))
                                .cursor_pointer()
                                .on_mouse_down(
                                    MouseButton::Left,
                                    cx.listener(move |view, _, _, cx| {
                                        view.on_toggle_dark_mode(dark_device_id.clone(), cx);
                                    }),
                                )
                                .child("Dark"),
                        )
                        .child(
                            div()
                                .px_2()
                                .py(px(2.0))
                                .text_size(px(11.0))
                                .text_color(color(TEXT_MUTED))
                                .child("GPS"),
                        )
                        .child(
                            div()
                                .px_2()
                                .py(px(2.0))
                                .text_size(px(11.0))
                                .text_color(color(TEXT_MUTED))
                                .child("Logcat"),
                        )
                        .child(
                            div()
                                .px_2()
                                .py(px(2.0))
                                .rounded(px(4.0))
                                .text_size(px(11.0))
                                .text_color(color(TEXT_MUTED))
                                .cursor_pointer()
                                .on_mouse_down(
                                    MouseButton::Left,
                                    cx.listener(move |view, _, _, cx| {
                                        view.on_save_snapshot(snap_device_id.clone(), cx);
                                    }),
                                )
                                .child("Snap"),
                        )
                        .when(can_stop_idle, |pill| {
                            pill.child(
                                div()
                                    .px_2()
                                    .py(px(2.0))
                                    .rounded(px(4.0))
                                    .text_size(px(11.0))
                                    .text_color(color(ERROR_TEXT))
                                    .cursor_pointer()
                                    .on_mouse_down(
                                        MouseButton::Left,
                                        cx.listener(move |view, _, _, cx| {
                                            view.on_stop_idle_device(stop_device_id.clone(), cx);
                                        }),
                                    )
                                    .child("Stop"),
                            )
                        }),
                )
            })
    }
}
