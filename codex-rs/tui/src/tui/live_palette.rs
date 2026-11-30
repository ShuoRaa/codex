//! Refresh default colors through the same terminal reader that owns keys and bracketed paste.

use crossterm::event::ColorReportHandoff;
use crossterm::event::Event;
use crossterm::event::TerminalEvent;
use crossterm::event::TerminalEventStream;
use crossterm::style::Color;
use std::future::Future;
use std::io;
use std::io::Write;
use std::pin::Pin;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;
use tokio::time::Instant;
use tokio::time::Sleep;
use tokio_stream::Stream;

use super::event_stream::SourceEvent;
use crate::terminal_palette;
use crate::terminal_palette::DefaultColors;

static ENABLED: AtomicBool = AtomicBool::new(false);
static OWNS_REPORTING: AtomicBool = AtomicBool::new(false);
static QUERIED: AtomicBool = AtomicBool::new(false);
static HANDOFF: Mutex<Option<ColorReportHandoff>> = Mutex::new(None);

// VS Code can answer OSC 10/11 yet report DEC mode 2031 as unsupported.
const FOCUSED_RECHECK: Duration = Duration::from_secs(2);
const TIMEOUT: Duration = Duration::from_millis(250);
const QUERY: &[u8] = b"\x1b]10;?\x1b\\\x1b]11;?\x1b\\\x1b[?2031$p";

pub(super) fn enable() {
    // An ordered DA1 reply lets us drain palette replies before an editor inherits the tty.
    ENABLED.store(crate::terminal_probe::supports_da1(), Ordering::Relaxed);
}

fn write_control(bytes: &[u8]) -> io::Result<()> {
    let mut out = io::stdout().lock();
    out.write_all(bytes)?;
    out.flush()
}

pub(super) fn restore_reporting() {
    if OWNS_REPORTING.swap(false, Ordering::Relaxed) {
        let _ = write_control(b"\x1b[?2031l");
    }
}

/// Called with the event stream paused. A late reply must not become text in the next program.
pub(super) fn prepare_handoff() -> io::Result<()> {
    restore_reporting();
    if !QUERIED.load(Ordering::Relaxed) {
        return Ok(());
    }
    let mut handoff = HANDOFF
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if !handoff
        .get_or_insert_with(ColorReportHandoff::default)
        .drain(Duration::from_secs(2))?
    {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "terminal did not finish replying to color queries",
        ));
    }
    *handoff = None;
    QUERIED.store(false, Ordering::Relaxed);
    Ok(())
}

struct Query {
    deadline: Pin<Box<Sleep>>,
    foreground: Option<(u8, u8, u8)>,
    background: Option<(u8, u8, u8)>,
}

pub(super) struct PaletteInput {
    events: TerminalEventStream,
    requested: bool,
    focused: bool,
    // None until the terminal answers the mode query; only an explicit unsupported
    // reply warrants polling. Some hosts ignore mode queries entirely.
    receives_notifications: Option<bool>,
    recheck: Option<Pin<Box<Sleep>>>,
    query: Option<Query>,
}

impl Default for PaletteInput {
    fn default() -> Self {
        Self {
            events: TerminalEventStream::default(),
            requested: true,
            focused: true,
            receives_notifications: None,
            recheck: None,
            query: None,
        }
    }
}

impl PaletteInput {
    fn poll_query(&mut self, cx: &mut Context<'_>) {
        if self
            .recheck
            .as_mut()
            .is_some_and(|timer| timer.as_mut().poll(cx).is_ready())
        {
            self.recheck = None;
            self.requested |= self.receives_notifications == Some(false);
        }
        let now = Instant::now();
        if self
            .query
            .as_mut()
            .is_some_and(|q| q.deadline.as_mut().poll(cx).is_ready())
        {
            self.query = None;
        }
        if self.requested
            && self.query.is_none()
            && ENABLED.load(Ordering::Relaxed)
            && self.events.prepare_color_query()
        {
            self.requested = false;
            self.recheck = None;
            QUERIED.store(true, Ordering::Relaxed);
            if write_control(QUERY).is_ok() {
                self.query = Some(Query {
                    deadline: Box::pin(tokio::time::sleep_until(now + TIMEOUT)),
                    foreground: None,
                    background: None,
                });
            }
        }
    }

    fn apply_report(&mut self, slot: u8, color: Option<Color>) -> bool {
        let Some(q) = &mut self.query else {
            return false;
        };
        if Instant::now() >= q.deadline.deadline() {
            self.query = None;
            return false;
        }
        let Some(Color::Rgb { r, g, b }) = color else {
            return false;
        };
        match slot {
            10 => q.foreground = Some((r, g, b)),
            11 => q.background = Some((r, g, b)),
            _ => return false,
        }
        let (Some(fg), Some(bg)) = (q.foreground, q.background) else {
            return false;
        };
        let colors = DefaultColors { fg: Some(fg), bg };
        self.query = None;
        // A successful pair arms one check. A timeout stops idle queries until refocus.
        if self.focused && self.receives_notifications != Some(true) {
            self.recheck = Some(Box::pin(tokio::time::sleep(FOCUSED_RECHECK)));
        }
        if terminal_palette::default_colors() == Some(colors) {
            return false;
        }
        terminal_palette::set_default_colors(Some(colors));
        crate::render::highlight::invalidate_rendered_colors();
        true
    }
}

impl Stream for PaletteInput {
    type Item = io::Result<SourceEvent>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            self.poll_query(cx);
            let event = match std::task::ready!(Pin::new(&mut self.events).poll_next(cx)) {
                Some(Ok(event)) => event,
                Some(Err(error)) => return Poll::Ready(Some(Err(error))),
                None => return Poll::Ready(None),
            };
            match event {
                TerminalEvent::Input(event) => {
                    match event {
                        Event::FocusLost => {
                            self.focused = false;
                            self.recheck = None;
                        }
                        Event::FocusGained => {
                            self.focused = true;
                            self.requested = true;
                        }
                        // Some integrated terminals deliver input after a focus loss without
                        // sending a matching focus gain. Resume checks on the first such input.
                        Event::Key(_) | Event::Paste(_) if !self.focused => {
                            self.focused = true;
                            self.requested = true;
                        }
                        _ => {}
                    }
                    return Poll::Ready(Some(Ok(SourceEvent::Input(event))));
                }
                TerminalEvent::ColorSchemeChanged => self.requested = true,
                TerminalEvent::Color { slot, color } => {
                    if self.apply_report(slot, color) {
                        return Poll::Ready(Some(Ok(SourceEvent::PaletteChanged)));
                    }
                }
                TerminalEvent::ColorSchemeReporting(status) => {
                    self.receives_notifications = Some(matches!(status, 1 | 3));
                    // Only take ownership if the terminal explicitly reported mode 2031 as reset.
                    if status == 2
                        && ENABLED.load(Ordering::Relaxed)
                        && write_control(b"\x1b[?2031h").is_ok()
                    {
                        OWNS_REPORTING.store(true, Ordering::Relaxed);
                        self.receives_notifications = Some(true);
                    }
                    if self.receives_notifications == Some(true) {
                        self.recheck = None;
                    }
                }
            }
        }
    }
}
