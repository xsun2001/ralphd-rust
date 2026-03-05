use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io::{Stdout, stdout};
use std::time::Duration;

use anyhow::{Context, Result};
use crossterm::event::{self, Event, KeyCode};
use crossterm::execute;
use crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Direction, Layout, Position, Rect, Size};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Paragraph, Wrap};
use ratatui::{Frame, Terminal};
use throbber_widgets_tui::symbols::throbber::WhichUse;
use throbber_widgets_tui::{BRAILLE_SIX, Throbber, ThrobberState};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::task::JoinHandle;
use tui_scrollview::{ScrollView, ScrollViewState};

use crate::loop_runtime::RuntimeRunResult;
use crate::state::{RunStatus, RunSummary, StoredEvent};

const MAX_FLOW_ENTRIES: usize = 1200;
const MAX_SUB_AGENT_LINES: usize = 40;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EntryStatus {
    Running,
    Completed,
    Failed,
    Info,
}

#[derive(Debug, Clone)]
struct FlowEntry {
    title: String,
    detail: String,
    status: EntryStatus,
}

#[derive(Debug, Clone, Default)]
struct SubAgentPane {
    status: String,
    lines: VecDeque<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FocusedPane {
    Flow,
    Detail,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DashboardMode {
    Live,
    Replay,
}

#[derive(Debug)]
struct DashboardApp {
    mode: DashboardMode,
    run_id: String,
    flow_entries: Vec<FlowEntry>,
    selected_flow: usize,
    flow_scroll: ScrollViewState,
    detail_scroll: ScrollViewState,
    focused_pane: FocusedPane,

    command_entry_idx: HashMap<String, usize>,
    reasoning_entry_idx: HashMap<String, usize>,
    step_entry_idx: HashMap<String, usize>,

    sub_agents: BTreeMap<String, SubAgentPane>,
    throbber_state: ThrobberState,

    replay_events: Vec<StoredEvent>,
    replay_cursor: usize,
    replay_paused: bool,

    live_done: bool,
    live_result: Option<RuntimeRunResult>,
}

impl DashboardApp {
    fn new_live() -> Self {
        Self {
            mode: DashboardMode::Live,
            run_id: "(pending)".to_string(),
            flow_entries: Vec::new(),
            selected_flow: 0,
            flow_scroll: ScrollViewState::new(),
            detail_scroll: ScrollViewState::new(),
            focused_pane: FocusedPane::Flow,
            command_entry_idx: HashMap::new(),
            reasoning_entry_idx: HashMap::new(),
            step_entry_idx: HashMap::new(),
            sub_agents: BTreeMap::new(),
            throbber_state: ThrobberState::default(),
            replay_events: Vec::new(),
            replay_cursor: 0,
            replay_paused: true,
            live_done: false,
            live_result: None,
        }
    }

    fn new_replay(run_id: String, events: Vec<StoredEvent>) -> Self {
        Self {
            mode: DashboardMode::Replay,
            run_id,
            flow_entries: Vec::new(),
            selected_flow: 0,
            flow_scroll: ScrollViewState::new(),
            detail_scroll: ScrollViewState::new(),
            focused_pane: FocusedPane::Flow,
            command_entry_idx: HashMap::new(),
            reasoning_entry_idx: HashMap::new(),
            step_entry_idx: HashMap::new(),
            sub_agents: BTreeMap::new(),
            throbber_state: ThrobberState::default(),
            replay_events: events,
            replay_cursor: 0,
            replay_paused: true,
            live_done: false,
            live_result: None,
        }
    }

    fn tick(&mut self) {
        self.throbber_state.calc_next();
    }

    fn apply_event(&mut self, event: StoredEvent) {
        if self.run_id == "(pending)" {
            self.run_id = event.run_id.clone();
        }

        let detail_json = serde_json::to_string_pretty(&event.data).unwrap_or_default();
        let short_detail = if detail_json.is_empty() {
            String::new()
        } else {
            detail_json
        };

        match event.kind.as_str() {
            "run_started" => {
                self.push_entry(
                    None,
                    format!("Run started: {}", self.run_id),
                    short_detail,
                    EntryStatus::Info,
                );
            }
            "run_completed" => {
                self.push_entry(
                    None,
                    "Run completed".to_string(),
                    short_detail,
                    EntryStatus::Completed,
                );
            }
            "run_failed" => {
                self.push_entry(
                    None,
                    "Run failed".to_string(),
                    short_detail,
                    EntryStatus::Failed,
                );
            }
            "step_started" => {
                let key = step_key(&event.data);
                let title = format!("Step started: {}", key.as_deref().unwrap_or("unknown-step"));
                if let Some(key) = key {
                    let idx = self.push_entry(
                        Some(key.clone()),
                        title,
                        short_detail,
                        EntryStatus::Running,
                    );
                    self.step_entry_idx.insert(key, idx);
                } else {
                    self.push_entry(None, title, short_detail, EntryStatus::Running);
                }
            }
            "step_completed" => {
                self.update_step_status(&event.data, EntryStatus::Completed, short_detail);
            }
            "step_failed" => {
                self.update_step_status(&event.data, EntryStatus::Failed, short_detail);
            }
            "command_started" => {
                let command_id = event
                    .data
                    .get("command_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("command");
                let cmd = event
                    .data
                    .get("command")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .trim();
                let title = if cmd.is_empty() {
                    format!("Command started ({command_id})")
                } else {
                    format!("Command: {cmd}")
                };
                if let Some(idx) = self.command_entry_idx.get(command_id).copied() {
                    if let Some(entry) = self.flow_entries.get_mut(idx) {
                        entry.status = EntryStatus::Running;
                        entry.detail = short_detail;
                    }
                } else {
                    let idx = self.push_entry(
                        Some(format!("command:{command_id}")),
                        title,
                        short_detail,
                        EntryStatus::Running,
                    );
                    self.command_entry_idx.insert(command_id.to_string(), idx);
                }
            }
            "command_completed" => {
                self.update_command_status(&event.data, EntryStatus::Completed, short_detail);
            }
            "command_failed" => {
                self.update_command_status(&event.data, EntryStatus::Failed, short_detail);
            }
            "agent_reasoning_started" => {
                let key = reasoning_key(&event.data);
                let title = format!("Reasoning: {}", key.as_deref().unwrap_or("agent"));
                if let Some(key) = key {
                    if let Some(idx) = self.reasoning_entry_idx.get(&key).copied() {
                        if let Some(entry) = self.flow_entries.get_mut(idx) {
                            entry.status = EntryStatus::Running;
                            entry.detail = short_detail;
                        }
                    } else {
                        let idx = self.push_entry(
                            Some(key.clone()),
                            title,
                            short_detail,
                            EntryStatus::Running,
                        );
                        self.reasoning_entry_idx.insert(key, idx);
                    }
                } else {
                    self.push_entry(None, title, short_detail, EntryStatus::Running);
                }
            }
            "agent_reasoning_completed" => {
                let key = reasoning_key(&event.data);
                if let Some(key) = key
                    && let Some(idx) = self.reasoning_entry_idx.get(&key).copied()
                    && let Some(entry) = self.flow_entries.get_mut(idx)
                {
                    entry.status = EntryStatus::Completed;
                    entry.detail = short_detail;
                }
            }
            "sub_agent_started" => {
                self.update_sub_agent(&event.data, "running", "sub-agent started");
            }
            "sub_agent_completed" => {
                self.update_sub_agent(&event.data, "completed", "sub-agent completed");
            }
            "sub_agent_failed" => {
                self.update_sub_agent(&event.data, "failed", "sub-agent failed");
            }
            "agent_notification" => {
                if let Some(sub_id) = event.data.get("sub_agent_id").and_then(|v| v.as_str()) {
                    if let Some(text) = summarize_agent_notification(&event.data) {
                        let pane = self.sub_agents.entry(sub_id.to_string()).or_default();
                        pane.lines.push_back(text);
                        while pane.lines.len() > MAX_SUB_AGENT_LINES {
                            pane.lines.pop_front();
                        }
                    }
                }
            }
            _ => {
                self.push_entry(None, event.kind.clone(), short_detail, EntryStatus::Info);
            }
        }

        self.ensure_valid_selection();
        self.adjust_flow_scroll_for_selection();
    }

    fn update_step_status(
        &mut self,
        data: &serde_json::Value,
        status: EntryStatus,
        detail: String,
    ) {
        let key = step_key(data);
        if let Some(key) = key
            && let Some(idx) = self.step_entry_idx.get(&key).copied()
            && let Some(entry) = self.flow_entries.get_mut(idx)
        {
            entry.status = status;
            entry.detail = detail;
        }
    }

    fn update_command_status(
        &mut self,
        data: &serde_json::Value,
        status: EntryStatus,
        detail: String,
    ) {
        let command_id = data
            .get("command_id")
            .and_then(|v| v.as_str())
            .unwrap_or("command");
        if let Some(idx) = self.command_entry_idx.get(command_id).copied()
            && let Some(entry) = self.flow_entries.get_mut(idx)
        {
            entry.status = status;
            entry.detail = detail;
        }
    }

    fn update_sub_agent(&mut self, data: &serde_json::Value, status: &str, line: &str) {
        let sub_id = data
            .get("sub_agent_id")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown-sub-agent");
        let pane = self.sub_agents.entry(sub_id.to_string()).or_default();
        pane.status = status.to_string();
        pane.lines.push_back(line.to_string());
        while pane.lines.len() > MAX_SUB_AGENT_LINES {
            pane.lines.pop_front();
        }
    }

    fn push_entry(
        &mut self,
        _key: Option<String>,
        title: String,
        detail: String,
        status: EntryStatus,
    ) -> usize {
        self.flow_entries.push(FlowEntry {
            title,
            detail,
            status,
        });
        if self.flow_entries.len() > MAX_FLOW_ENTRIES {
            self.flow_entries.remove(0);
            self.rebuild_indexes_after_trim();
        }
        self.flow_entries.len() - 1
    }

    fn rebuild_indexes_after_trim(&mut self) {
        let rebuild = |map: &mut HashMap<String, usize>| {
            let mut keys = map.keys().cloned().collect::<Vec<_>>();
            keys.sort();
            for key in keys {
                if let Some(value) = map.get_mut(&key)
                    && *value > 0
                {
                    *value -= 1;
                }
            }
        };
        rebuild(&mut self.command_entry_idx);
        rebuild(&mut self.reasoning_entry_idx);
        rebuild(&mut self.step_entry_idx);

        if self.selected_flow > 0 {
            self.selected_flow -= 1;
        }
    }

    fn ensure_valid_selection(&mut self) {
        if self.flow_entries.is_empty() {
            self.selected_flow = 0;
            return;
        }
        if self.selected_flow >= self.flow_entries.len() {
            self.selected_flow = self.flow_entries.len() - 1;
        }
    }

    fn selected_entry(&self) -> Option<&FlowEntry> {
        self.flow_entries.get(self.selected_flow)
    }

    fn adjust_flow_scroll_for_selection(&mut self) {
        self.flow_scroll
            .set_offset(Position::new(0, self.selected_flow as u16));
    }

    fn reset_from_replay(&mut self) {
        self.flow_entries.clear();
        self.selected_flow = 0;
        self.flow_scroll = ScrollViewState::new();
        self.detail_scroll = ScrollViewState::new();
        self.command_entry_idx.clear();
        self.reasoning_entry_idx.clear();
        self.step_entry_idx.clear();
        self.sub_agents.clear();
        self.replay_cursor = 0;
    }

    fn apply_next_replay_event(&mut self) {
        if self.replay_cursor >= self.replay_events.len() {
            return;
        }
        let event = self.replay_events[self.replay_cursor].clone();
        self.replay_cursor += 1;
        self.apply_event(event);
    }

    fn jump_to_end(&mut self) {
        while self.replay_cursor < self.replay_events.len() {
            self.apply_next_replay_event();
        }
    }

    fn has_running_entries(&self) -> bool {
        self.flow_entries
            .iter()
            .any(|entry| entry.status == EntryStatus::Running)
    }
}

pub async fn run_live_dashboard(
    mut event_rx: UnboundedReceiver<StoredEvent>,
    runtime_task: JoinHandle<anyhow::Result<RuntimeRunResult>>,
) -> Result<RuntimeRunResult> {
    let mut ui = TerminalUi::new()?;
    let mut app = DashboardApp::new_live();
    let mut runtime_task = Some(runtime_task);
    let mut runtime_result: Option<RuntimeRunResult> = None;
    let mut quit_dashboard = false;

    loop {
        while let Ok(event) = event_rx.try_recv() {
            app.apply_event(event);
        }

        if runtime_result.is_none()
            && let Some(task) = runtime_task.as_ref()
            && task.is_finished()
        {
            let joined = runtime_task
                .take()
                .expect("runtime task present")
                .await
                .context("runtime task join failed")??;
            app.live_done = true;
            app.live_result = Some(joined.clone());
            runtime_result = Some(joined);
        }

        app.tick();
        ui.draw(|frame| draw_dashboard(frame, &app))?;

        if event::poll(Duration::from_millis(80))?
            && let Event::Key(key) = event::read()?
        {
            match key.code {
                KeyCode::Char('q') => quit_dashboard = true,
                KeyCode::Tab => {
                    app.focused_pane = match app.focused_pane {
                        FocusedPane::Flow => FocusedPane::Detail,
                        FocusedPane::Detail => FocusedPane::Flow,
                    }
                }
                KeyCode::Up | KeyCode::Char('k') => match app.focused_pane {
                    FocusedPane::Flow => {
                        if app.selected_flow > 0 {
                            app.selected_flow -= 1;
                            app.adjust_flow_scroll_for_selection();
                        }
                    }
                    FocusedPane::Detail => app.detail_scroll.scroll_up(),
                },
                KeyCode::Down | KeyCode::Char('j') => match app.focused_pane {
                    FocusedPane::Flow => {
                        if app.selected_flow + 1 < app.flow_entries.len() {
                            app.selected_flow += 1;
                            app.adjust_flow_scroll_for_selection();
                        }
                    }
                    FocusedPane::Detail => app.detail_scroll.scroll_down(),
                },
                KeyCode::PageUp => match app.focused_pane {
                    FocusedPane::Flow => app.flow_scroll.scroll_page_up(),
                    FocusedPane::Detail => app.detail_scroll.scroll_page_up(),
                },
                KeyCode::PageDown => match app.focused_pane {
                    FocusedPane::Flow => app.flow_scroll.scroll_page_down(),
                    FocusedPane::Detail => app.detail_scroll.scroll_page_down(),
                },
                KeyCode::Home => match app.focused_pane {
                    FocusedPane::Flow => app.flow_scroll.scroll_to_top(),
                    FocusedPane::Detail => app.detail_scroll.scroll_to_top(),
                },
                KeyCode::End => match app.focused_pane {
                    FocusedPane::Flow => app.flow_scroll.scroll_to_bottom(),
                    FocusedPane::Detail => app.detail_scroll.scroll_to_bottom(),
                },
                _ => {}
            }
        }

        if quit_dashboard && runtime_result.is_some() {
            break;
        }
        if runtime_result.is_some() && !app.has_running_entries() && app.live_done {
            break;
        }

        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let runtime_result = if let Some(result) = runtime_result {
        result
    } else {
        runtime_task
            .take()
            .expect("runtime task must exist")
            .await
            .context("runtime task join failed")??
    };

    ui.shutdown()?;
    Ok(runtime_result)
}

pub fn select_run(runs: &[RunSummary]) -> Result<Option<String>> {
    let mut ui = TerminalUi::new()?;
    let mut selected = 0usize;

    loop {
        ui.draw(|frame| draw_run_selector(frame, runs, selected))?;

        if event::poll(Duration::from_millis(100))?
            && let Event::Key(key) = event::read()?
        {
            match key.code {
                KeyCode::Up | KeyCode::Char('k') => {
                    selected = selected.saturating_sub(1);
                }
                KeyCode::Down | KeyCode::Char('j') => {
                    if selected + 1 < runs.len() {
                        selected += 1;
                    }
                }
                KeyCode::Enter => {
                    let run_id = runs[selected].run_id.clone();
                    ui.shutdown()?;
                    return Ok(Some(run_id));
                }
                KeyCode::Esc | KeyCode::Char('q') => {
                    ui.shutdown()?;
                    return Ok(None);
                }
                _ => {}
            }
        }
    }
}

pub fn run_replay_dashboard(
    run_id: &str,
    _runs: Vec<RunSummary>,
    events: Vec<StoredEvent>,
) -> Result<()> {
    let mut ui = TerminalUi::new()?;
    let mut app = DashboardApp::new_replay(run_id.to_string(), events);

    loop {
        if !app.replay_paused {
            app.apply_next_replay_event();
        }
        app.tick();
        ui.draw(|frame| draw_dashboard(frame, &app))?;

        if event::poll(Duration::from_millis(80))?
            && let Event::Key(key) = event::read()?
        {
            match key.code {
                KeyCode::Char('q') => break,
                KeyCode::Char(' ') => app.replay_paused = !app.replay_paused,
                KeyCode::Char('n') => app.apply_next_replay_event(),
                KeyCode::Char('g') => app.reset_from_replay(),
                KeyCode::Char('G') => app.jump_to_end(),
                KeyCode::Tab => {
                    app.focused_pane = match app.focused_pane {
                        FocusedPane::Flow => FocusedPane::Detail,
                        FocusedPane::Detail => FocusedPane::Flow,
                    }
                }
                KeyCode::Up | KeyCode::Char('k') => match app.focused_pane {
                    FocusedPane::Flow => {
                        if app.selected_flow > 0 {
                            app.selected_flow -= 1;
                            app.adjust_flow_scroll_for_selection();
                        }
                    }
                    FocusedPane::Detail => app.detail_scroll.scroll_up(),
                },
                KeyCode::Down | KeyCode::Char('j') => match app.focused_pane {
                    FocusedPane::Flow => {
                        if app.selected_flow + 1 < app.flow_entries.len() {
                            app.selected_flow += 1;
                            app.adjust_flow_scroll_for_selection();
                        }
                    }
                    FocusedPane::Detail => app.detail_scroll.scroll_down(),
                },
                KeyCode::PageUp => match app.focused_pane {
                    FocusedPane::Flow => app.flow_scroll.scroll_page_up(),
                    FocusedPane::Detail => app.detail_scroll.scroll_page_up(),
                },
                KeyCode::PageDown => match app.focused_pane {
                    FocusedPane::Flow => app.flow_scroll.scroll_page_down(),
                    FocusedPane::Detail => app.detail_scroll.scroll_page_down(),
                },
                KeyCode::Home => match app.focused_pane {
                    FocusedPane::Flow => app.flow_scroll.scroll_to_top(),
                    FocusedPane::Detail => app.detail_scroll.scroll_to_top(),
                },
                KeyCode::End => match app.focused_pane {
                    FocusedPane::Flow => app.flow_scroll.scroll_to_bottom(),
                    FocusedPane::Detail => app.detail_scroll.scroll_to_bottom(),
                },
                _ => {}
            }
        }
    }

    ui.shutdown()?;
    Ok(())
}

fn draw_dashboard(frame: &mut Frame<'_>, app: &DashboardApp) {
    let root = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(6),
            Constraint::Length(14),
            Constraint::Min(10),
        ])
        .split(frame.area());

    draw_general_panel(frame, root[0], app);
    draw_sub_agents_panel(frame, root[1], app);
    draw_flow_and_detail(frame, root[2], app);
}

fn draw_general_panel(frame: &mut Frame<'_>, area: Rect, app: &DashboardApp) {
    let mode = match app.mode {
        DashboardMode::Live => "live",
        DashboardMode::Replay => "replay",
    };

    let status = if app.mode == DashboardMode::Replay {
        format!(
            "{} | replay {}/{} | {}",
            mode,
            app.replay_cursor,
            app.replay_events.len(),
            if app.replay_paused {
                "paused"
            } else {
                "playing"
            }
        )
    } else if app.live_done {
        format!(
            "{} | run completed ({:?})",
            mode,
            app.live_result
                .as_ref()
                .map(|r| r.run_status.clone())
                .unwrap_or(RunStatus::Failed)
        )
    } else {
        format!("{} | running", mode)
    };

    let controls = match app.mode {
        DashboardMode::Live => {
            "q: quit view | Tab: switch pane | j/k: select or scroll | PgUp/PgDn/Home/End"
        }
        DashboardMode::Replay => {
            "q: quit | space: play/pause | n: step | g/G: jump start/end | Tab: switch pane"
        }
    };

    let paragraph = Paragraph::new(vec![
        Line::from(format!("Run ID: {}", app.run_id)),
        Line::from(status),
        Line::from(format!("Flow entries: {}", app.flow_entries.len())),
        Line::from(controls),
    ])
    .block(
        Block::default()
            .title("General Information")
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Cyan)),
    );
    frame.render_widget(paragraph, area);
}

fn draw_sub_agents_panel(frame: &mut Frame<'_>, area: Rect, app: &DashboardApp) {
    if app.sub_agents.is_empty() {
        let empty = Paragraph::new("No sub-agent activity yet.")
            .block(Block::default().title("Sub Agents").borders(Borders::ALL));
        frame.render_widget(empty, area);
        return;
    }

    let keys = app.sub_agents.keys().cloned().collect::<Vec<_>>();
    let cols = 2usize;
    let rows = keys.len().div_ceil(cols).max(1);

    let row_constraints = vec![Constraint::Percentage((100 / rows as u16).max(1)); rows];
    let row_chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints(row_constraints)
        .split(area);

    let mut idx = 0usize;
    for row in row_chunks.iter().copied() {
        let col_constraints = vec![Constraint::Percentage((100 / cols as u16).max(1)); cols];
        let col_chunks = Layout::default()
            .direction(Direction::Horizontal)
            .constraints(col_constraints)
            .split(row);

        for col in col_chunks.iter().copied() {
            if idx >= keys.len() {
                break;
            }
            let key = &keys[idx];
            idx += 1;
            let pane = app
                .sub_agents
                .get(key)
                .expect("sub-agent key should exist in map");
            let mut lines = pane.lines.iter().rev().take(4).cloned().collect::<Vec<_>>();
            lines.reverse();
            let body = lines.join("\n");
            let color = match pane.status.as_str() {
                "running" => Color::Yellow,
                "completed" => Color::Green,
                "failed" => Color::Red,
                _ => Color::White,
            };
            let widget = Paragraph::new(body)
                .block(
                    Block::default()
                        .title(format!("{} [{}]", key, pane.status))
                        .borders(Borders::ALL)
                        .border_style(Style::default().fg(color).add_modifier(Modifier::BOLD)),
                )
                .wrap(Wrap { trim: false });
            frame.render_widget(widget, col);
        }
    }
}

fn draw_flow_and_detail(frame: &mut Frame<'_>, area: Rect, app: &DashboardApp) {
    let split = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(45), Constraint::Percentage(55)])
        .split(area);

    draw_flow_panel(frame, split[0], app);
    draw_detail_panel(frame, split[1], app);
}

fn draw_flow_panel(frame: &mut Frame<'_>, area: Rect, app: &DashboardApp) {
    let content_height = app.flow_entries.len().max(1) as u16;
    let content_width = area.width.saturating_sub(2).max(20);

    let mut scroll_view = ScrollView::new(Size::new(content_width, content_height));
    let throbber = Throbber::default()
        .throbber_set(BRAILLE_SIX)
        .use_type(WhichUse::Spin);
    let running_symbol = throbber.to_symbol_span(&app.throbber_state);

    if app.flow_entries.is_empty() {
        let empty = Paragraph::new("No flow events yet.");
        scroll_view.render_widget(empty, Rect::new(0, 0, content_width, 1));
    } else {
        for (row_idx, entry) in app.flow_entries.iter().enumerate() {
            let icon = match entry.status {
                EntryStatus::Running => running_symbol.clone(),
                EntryStatus::Completed => Span::styled("✓ ", Style::default().fg(Color::Green)),
                EntryStatus::Failed => Span::styled("x ", Style::default().fg(Color::Red)),
                EntryStatus::Info => Span::styled("• ", Style::default().fg(Color::Gray)),
            };
            let marker = if row_idx == app.selected_flow {
                Span::styled(
                    "> ",
                    Style::default()
                        .fg(Color::Cyan)
                        .add_modifier(Modifier::BOLD),
                )
            } else {
                Span::raw("  ")
            };
            let line_style = if row_idx == app.selected_flow {
                Style::default().add_modifier(Modifier::BOLD)
            } else {
                Style::default()
            };
            let line = Line::from(vec![
                marker,
                icon,
                Span::styled(entry.title.clone(), line_style),
            ]);
            let paragraph = Paragraph::new(line);
            scroll_view.render_widget(paragraph, Rect::new(0, row_idx as u16, content_width, 1));
        }
    }

    let mut flow_state = app.flow_scroll;
    frame.render_stateful_widget(scroll_view, area, &mut flow_state);

    let border = Block::default()
        .title(match app.focused_pane {
            FocusedPane::Flow => "Flow (focused)",
            FocusedPane::Detail => "Flow",
        })
        .borders(Borders::ALL)
        .border_style(Style::default().fg(match app.focused_pane {
            FocusedPane::Flow => Color::Cyan,
            FocusedPane::Detail => Color::Gray,
        }));
    frame.render_widget(border, area);
}

fn draw_detail_panel(frame: &mut Frame<'_>, area: Rect, app: &DashboardApp) {
    let detail = app
        .selected_entry()
        .map(|entry| entry.detail.clone())
        .unwrap_or_else(|| "Select a flow entry to inspect details.".to_string());

    let lines = detail.lines().collect::<Vec<_>>();
    let content_height = lines.len().max(1) as u16;
    let content_width = lines
        .iter()
        .map(|line| line.len() as u16)
        .max()
        .unwrap_or(20)
        .max(20);

    let mut scroll_view = ScrollView::new(Size::new(content_width, content_height));

    if lines.is_empty() {
        scroll_view.render_widget(
            Paragraph::new("No details."),
            Rect::new(0, 0, content_width, 1),
        );
    } else {
        for (row_idx, line) in lines.iter().enumerate() {
            scroll_view.render_widget(
                Paragraph::new((*line).to_string()),
                Rect::new(0, row_idx as u16, content_width, 1),
            );
        }
    }

    let mut detail_state = app.detail_scroll;
    frame.render_stateful_widget(scroll_view, area, &mut detail_state);

    let border = Block::default()
        .title(match app.focused_pane {
            FocusedPane::Detail => "Detail (focused)",
            FocusedPane::Flow => "Detail",
        })
        .borders(Borders::ALL)
        .border_style(Style::default().fg(match app.focused_pane {
            FocusedPane::Detail => Color::Cyan,
            FocusedPane::Flow => Color::Gray,
        }));
    frame.render_widget(border, area);
}

fn draw_run_selector(frame: &mut Frame<'_>, runs: &[RunSummary], selected: usize) {
    let block = Block::default()
        .title("Select Historical Run")
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::Cyan));
    let inner = block.inner(frame.area());
    frame.render_widget(block, frame.area());

    let lines = runs
        .iter()
        .enumerate()
        .map(|(idx, run)| {
            let prefix = if idx == selected { ">" } else { " " };
            let status = match run.status {
                RunStatus::Running => "running",
                RunStatus::Completed => "completed",
                RunStatus::Failed => "failed",
            };
            let style = if idx == selected {
                Style::default()
                    .fg(Color::Cyan)
                    .add_modifier(Modifier::BOLD)
            } else {
                Style::default()
            };
            Line::styled(
                format!(
                    "{} {} | {} | {} | {}",
                    prefix, run.run_id, run.name, status, run.started_at
                ),
                style,
            )
        })
        .collect::<Vec<_>>();

    let paragraph = Paragraph::new(lines).wrap(Wrap { trim: false });
    frame.render_widget(paragraph, inner);
}

fn step_key(data: &serde_json::Value) -> Option<String> {
    let loop_name = data.get("loop")?.as_str()?;
    let iteration = data.get("iteration")?.as_u64()?;
    let step_id = data.get("step_id")?.as_str()?;
    Some(format!("{loop_name}:i{iteration}:{step_id}"))
}

fn reasoning_key(data: &serde_json::Value) -> Option<String> {
    let loop_name = data.get("loop")?.as_str()?;
    let iteration = data.get("iteration")?.as_u64()?;
    let step_id = data.get("step_id")?.as_str()?;
    let sub_agent = data
        .get("sub_agent_id")
        .and_then(|v| v.as_str())
        .unwrap_or("main");
    Some(format!(
        "reasoning:{loop_name}:i{iteration}:{step_id}:{sub_agent}"
    ))
}

fn summarize_agent_notification(data: &serde_json::Value) -> Option<String> {
    let method = data.get("method").and_then(|v| v.as_str())?;
    let params = data.get("params")?;

    if method == "item/completed" {
        let item = params.get("item")?;
        if let Some(text) = item.get("text").and_then(|v| v.as_str()) {
            return Some(clean_text(text, 140));
        }
        if let Some(summary) = item.get("summary") {
            if let Some(text) = summary.as_str() {
                return Some(clean_text(text, 140));
            }
        }
    }

    Some(method.to_string())
}

fn clean_text(value: &str, max: usize) -> String {
    let normalized = value.split_whitespace().collect::<Vec<_>>().join(" ");
    if normalized.len() <= max {
        normalized
    } else {
        format!("{}...", &normalized[..max])
    }
}

struct TerminalUi {
    terminal: Terminal<CrosstermBackend<Stdout>>,
    shutdown_done: bool,
}

impl TerminalUi {
    fn new() -> Result<Self> {
        enable_raw_mode().context("failed enabling raw mode")?;
        let mut out = stdout();
        execute!(out, EnterAlternateScreen).context("failed entering alternate screen")?;
        let backend = CrosstermBackend::new(out);
        let terminal = Terminal::new(backend).context("failed creating terminal")?;
        Ok(Self {
            terminal,
            shutdown_done: false,
        })
    }

    fn draw<F>(&mut self, mut render: F) -> Result<()>
    where
        F: FnMut(&mut Frame<'_>),
    {
        self.terminal
            .draw(|frame| render(frame))
            .context("failed drawing terminal frame")?;
        Ok(())
    }

    fn shutdown(&mut self) -> Result<()> {
        if self.shutdown_done {
            return Ok(());
        }
        disable_raw_mode().context("failed disabling raw mode")?;
        execute!(self.terminal.backend_mut(), LeaveAlternateScreen)
            .context("failed leaving alternate screen")?;
        self.terminal
            .show_cursor()
            .context("failed showing terminal cursor")?;
        self.shutdown_done = true;
        Ok(())
    }
}

impl Drop for TerminalUi {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

#[cfg(test)]
mod tests {
    use super::DashboardApp;
    use crate::state::StoredEvent;

    #[test]
    fn replay_projection_merges_command_start_and_complete() {
        let mut app = DashboardApp::new_replay("run-1".to_string(), vec![]);
        app.apply_event(StoredEvent {
            run_id: "run-1".to_string(),
            seq: 1,
            ts: "2026-03-06T00:00:00Z".to_string(),
            kind: "command_started".to_string(),
            data: serde_json::json!({
                "command_id": "cmd-1",
                "command": "echo hi"
            }),
        });
        app.apply_event(StoredEvent {
            run_id: "run-1".to_string(),
            seq: 2,
            ts: "2026-03-06T00:00:01Z".to_string(),
            kind: "command_completed".to_string(),
            data: serde_json::json!({
                "command_id": "cmd-1",
                "success": true
            }),
        });

        assert_eq!(app.flow_entries.len(), 1);
        assert!(app.flow_entries[0].title.contains("Command"));
    }
}
