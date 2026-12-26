use std::ops::Range;

use gpui::{
    Bounds, Context, ElementInputHandler, EntityInputHandler, EventEmitter, FocusHandle, Focusable,
    IntoElement, KeyDownEvent, MouseButton, Pixels, Point, Render, SharedString, UTF16Selection,
    Window, canvas, div, prelude::*, px,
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

/// Obsidian Dark GPUI text input with native [`EntityInputHandler`] support for macOS IME
/// composition (CJK, dead-key accents, and standard text input).
pub struct PromptInput {
    focus_handle: FocusHandle,
    content: String,
    /// Active IME marked (composing) UTF-8 byte range inside `content`.
    marked_range: Option<Range<usize>>,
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
            marked_range: None,
            placeholder: placeholder.into(),
            disabled: false,
        }
    }

    pub fn set_disabled(&mut self, disabled: bool, cx: &mut Context<Self>) {
        if self.disabled != disabled {
            self.disabled = disabled;
            if disabled
                && let Some(range) = self.marked_range.take()
                && range.end <= self.content.len()
            {
                self.content.replace_range(range, "");
            }
            cx.notify();
        }
    }

    pub fn submit(&mut self, cx: &mut Context<Self>) {
        if self.disabled || self.marked_range.is_some() {
            return;
        }
        let trimmed = self.content.trim().to_owned();
        if trimmed.is_empty() {
            return;
        }
        self.content.clear();
        self.marked_range = None;
        cx.emit(PromptSubmitted { text: trimmed });
        cx.notify();
    }

    fn offset_from_utf16(&self, offset: usize) -> usize {
        let mut utf8_offset = 0;
        let mut utf16_count = 0;
        for ch in self.content.chars() {
            if utf16_count >= offset {
                break;
            }
            utf16_count += ch.len_utf16();
            utf8_offset += ch.len_utf8();
        }
        utf8_offset
    }

    fn offset_to_utf16(&self, offset: usize) -> usize {
        let clamped = offset.min(self.content.len());
        let mut utf16_offset = 0;
        let mut utf8_count = 0;
        for ch in self.content.chars() {
            if utf8_count >= clamped {
                break;
            }
            utf8_count += ch.len_utf8();
            utf16_offset += ch.len_utf16();
        }
        utf16_offset
    }

    fn range_from_utf16(&self, range_utf16: &Range<usize>) -> Range<usize> {
        let start = self.offset_from_utf16(range_utf16.start);
        let end = self.offset_from_utf16(range_utf16.end);
        start.min(end)..end.max(start)
    }

    fn range_to_utf16(&self, range: &Range<usize>) -> Range<usize> {
        self.offset_to_utf16(range.start)..self.offset_to_utf16(range.end)
    }

    fn target_utf8_range(&self, range_utf16: Option<Range<usize>>) -> Range<usize> {
        range_utf16
            .as_ref()
            .map(|r| self.range_from_utf16(r))
            .or_else(|| self.marked_range.clone())
            .unwrap_or(self.content.len()..self.content.len())
    }

    fn on_key_down(&mut self, event: &KeyDownEvent, _window: &mut Window, cx: &mut Context<Self>) {
        if self.disabled {
            return;
        }
        // Let active IME composition handle Enter / Backspace / navigation until committed.
        if self.marked_range.is_some() {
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
            self.marked_range = None;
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
            _ => {}
        }
    }
}

impl EntityInputHandler for PromptInput {
    fn text_for_range(
        &mut self,
        range_utf16: Range<usize>,
        adjusted_range: &mut Option<Range<usize>>,
        _window: &mut Window,
        _cx: &mut Context<Self>,
    ) -> Option<String> {
        let range = self.range_from_utf16(&range_utf16);
        adjusted_range.replace(self.range_to_utf16(&range));
        Some(self.content[range].to_owned())
    }

    fn selected_text_range(
        &mut self,
        ignore_disabled_input: bool,
        _window: &mut Window,
        _cx: &mut Context<Self>,
    ) -> Option<UTF16Selection> {
        if self.disabled && !ignore_disabled_input {
            return None;
        }
        let end = self.offset_to_utf16(self.content.len());
        Some(UTF16Selection {
            range: end..end,
            reversed: false,
        })
    }

    fn marked_text_range(
        &self,
        _window: &mut Window,
        _cx: &mut Context<Self>,
    ) -> Option<Range<usize>> {
        self.marked_range
            .as_ref()
            .map(|range| self.range_to_utf16(range))
    }

    fn unmark_text(&mut self, _window: &mut Window, cx: &mut Context<Self>) {
        if self.marked_range.take().is_some() {
            cx.notify();
        }
    }

    fn replace_text_in_range(
        &mut self,
        range_utf16: Option<Range<usize>>,
        new_text: &str,
        _window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.disabled {
            return;
        }
        let range = self.target_utf8_range(range_utf16);
        self.content.replace_range(range, new_text);
        self.marked_range = None;
        cx.notify();
    }

    fn replace_and_mark_text_in_range(
        &mut self,
        range_utf16: Option<Range<usize>>,
        new_text: &str,
        _new_selected_range_utf16: Option<Range<usize>>,
        _window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.disabled {
            return;
        }
        let range = self.target_utf8_range(range_utf16);
        let start = range.start;
        self.content.replace_range(range, new_text);
        self.marked_range = if new_text.is_empty() {
            None
        } else {
            Some(start..start + new_text.len())
        };
        cx.notify();
    }

    fn bounds_for_range(
        &mut self,
        _range_utf16: Range<usize>,
        element_bounds: Bounds<Pixels>,
        _window: &mut Window,
        _cx: &mut Context<Self>,
    ) -> Option<Bounds<Pixels>> {
        Some(element_bounds)
    }

    fn character_index_for_point(
        &mut self,
        _point: Point<Pixels>,
        _window: &mut Window,
        _cx: &mut Context<Self>,
    ) -> Option<usize> {
        Some(self.offset_to_utf16(self.content.len()))
    }
}

impl Render for PromptInput {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let is_focused = self.focus_handle.is_focused(window);
        let is_empty = self.content.is_empty();
        let can_send = !self.disabled && !is_empty && self.marked_range.is_none();
        let display_text = if is_empty {
            self.placeholder.clone()
        } else {
            SharedString::from(format!(
                "{}{}",
                self.content,
                if is_focused { "▎" } else { "" }
            ))
        };
        let focus_for_ime = self.focus_handle.clone();
        let entity_for_ime = cx.entity();

        div()
            .w_full()
            .flex()
            .items_center()
            .gap_2()
            .child(
                div()
                    .relative()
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
                    .child(display_text)
                    .child(
                        canvas(
                            |_bounds, _window, _cx| {},
                            move |bounds, (), window, cx| {
                                window.handle_input(
                                    &focus_for_ime,
                                    ElementInputHandler::new(bounds, entity_for_ime),
                                    cx,
                                );
                            },
                        )
                        .absolute()
                        .size_full(),
                    ),
            )
            .child(
                div()
                    .px_3()
                    .py_2()
                    .rounded(px(6.0))
                    .bg(if can_send {
                        color(BTN_PRIMARY_BG)
                    } else {
                        color(BG_PILL)
                    })
                    .text_size(px(12.0))
                    .text_color(if can_send {
                        color(BTN_PRIMARY_FG)
                    } else {
                        color(TEXT_SUBTLE)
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
