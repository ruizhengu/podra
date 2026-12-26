use gpui::{
    Context, EventEmitter, FocusHandle, Focusable, IntoElement, KeyDownEvent, MouseButton, Render,
    SharedString, Window, div, prelude::*, px,
};

use crate::ui::theme::{
    BG_PILL, BG_SCREEN_RECESS, BORDER_BEZEL, BORDER_HAIRLINE, BTN_PRIMARY_BG, BTN_PRIMARY_FG,
    TEXT_PRIMARY, TEXT_SUBTLE, color,
};

/// Event emitted by [`PromptInput`] when the user presses Enter or clicks Send.
#[derive(Debug, Clone)]
pub struct PromptSubmitted {
    pub text: String,
}

/// Minimal Obsidian Dark GPUI text input for sending prompts to an active in-app agent session.
pub struct PromptInput {
    focus_handle: FocusHandle,
    content: String,
    placeholder: SharedString,
    disabled: bool,
}

impl EventEmitter<PromptSubmitted> for PromptInput {}

impl Focusable for PromptInput {
    fn focus_handle(&self, _cx: &gpui::App) -> FocusHandle {
        self.focus_handle.clone()
    }
}

impl PromptInput {
    pub fn new(placeholder: impl Into<SharedString>, cx: &mut Context<Self>) -> Self {
        Self {
            focus_handle: cx.focus_handle(),
            content: String::new(),
            placeholder: placeholder.into(),
            disabled: false,
        }
    }

    pub fn set_disabled(&mut self, disabled: bool, cx: &mut Context<Self>) {
        if self.disabled != disabled {
            self.disabled = disabled;
            cx.notify();
        }
    }

    pub fn submit(&mut self, cx: &mut Context<Self>) {
        if self.disabled {
            return;
        }
        let trimmed = self.content.trim().to_owned();
        if trimmed.is_empty() {
            return;
        }
        self.content.clear();
        cx.emit(PromptSubmitted { text: trimmed });
        cx.notify();
    }

    fn on_key_down(&mut self, event: &KeyDownEvent, _window: &mut Window, cx: &mut Context<Self>) {
        if self.disabled {
            return;
        }
        let ks = &event.keystroke;
        if ks.modifiers.platform && ks.key.eq_ignore_ascii_case("v") {
            if let Some(item) = cx.read_from_clipboard()
                && let Some(text) = item.text()
            {
                self.content.push_str(&text);
                cx.notify();
            }
            return;
        }
        if ks.modifiers.platform && ks.key.eq_ignore_ascii_case("backspace") {
            self.content.clear();
            cx.notify();
            return;
        }

        match ks.key.as_str() {
            "enter" => {
                if ks.modifiers.shift {
                    self.content.push('\n');
                    cx.notify();
                } else {
                    self.submit(cx);
                }
            }
            "backspace" => {
                self.content.pop();
                cx.notify();
            }
            "space" => {
                self.content.push(' ');
                cx.notify();
            }
            _ => {
                if !ks.modifiers.control
                    && !ks.modifiers.platform
                    && let Some(ch) = &ks.key_char
                    && !ch.chars().any(char::is_control)
                {
                    self.content.push_str(ch);
                    cx.notify();
                }
            }
        }
    }
}

impl Render for PromptInput {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let is_focused = self.focus_handle.is_focused(window);
        let is_empty = self.content.is_empty();
        let display_text = if is_empty {
            self.placeholder.clone()
        } else {
            SharedString::from(format!(
                "{}{}",
                self.content,
                if is_focused { "▎" } else { "" }
            ))
        };

        div()
            .w_full()
            .flex()
            .items_center()
            .gap_2()
            .child(
                div()
                    .flex_1()
                    .min_h(px(34.0))
                    .px_3()
                    .py_2()
                    .rounded(px(6.0))
                    .bg(color(BG_SCREEN_RECESS))
                    .border_1()
                    .border_color(if is_focused {
                        color(BORDER_BEZEL)
                    } else {
                        color(BORDER_HAIRLINE)
                    })
                    .track_focus(&self.focus_handle)
                    .on_key_down(cx.listener(Self::on_key_down))
                    .on_mouse_down(
                        MouseButton::Left,
                        cx.listener(|this, _, window, cx| {
                            this.focus_handle.focus(window, cx);
                        }),
                    )
                    .text_size(px(12.0))
                    .text_color(if is_empty {
                        color(TEXT_SUBTLE)
                    } else {
                        color(TEXT_PRIMARY)
                    })
                    .child(display_text),
            )
            .child(
                div()
                    .px_3()
                    .py_2()
                    .rounded(px(6.0))
                    .bg(if self.disabled || is_empty {
                        color(BG_PILL)
                    } else {
                        color(BTN_PRIMARY_BG)
                    })
                    .text_size(px(12.0))
                    .text_color(if self.disabled || is_empty {
                        color(TEXT_SUBTLE)
                    } else {
                        color(BTN_PRIMARY_FG)
                    })
                    .cursor_pointer()
                    .on_mouse_down(
                        MouseButton::Left,
                        cx.listener(|this, _, _, cx| this.submit(cx)),
                    )
                    .child(if self.disabled { "..." } else { "Send" }),
            )
    }
}
