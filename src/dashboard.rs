use std::collections::{BTreeMap, VecDeque};
use std::io::{Stdout, stdout};
use std::time::Duration;

use anyhow::Result;
use crossterm::event::{self, Event, KeyCode};
use crossterm::execute;
use crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::Line;
use ratatui::widgets::{Block, Borders, Paragraph, Wrap};
use ratatui::{Frame, Terminal};

const MAX_TASK_LOG_LINES: usize = 200;
const MAX_GLOBAL_LOG_LINES: usize = 40;
const SCROLL_STEP: u16 = 2;
const SCROLL_PAGE_STEP: u16 = 12;

#[derive(Debug, Clone, Default)]
pub struct UsageWindowSnapshot {
    pub label: String,
    pub used_percent: f64,
    pub resets_at: Option<i64>,
}

#[derive(Debug, Clone, Default)]
pub struct TaskMetricsDelta {
    pub context_ratio: Option<f64>,
    pub primary_ratio: Option<f64>,
    pub secondary_ratio: Option<f64>,
}

impl TaskMetricsDelta {
    pub fn is_empty(&self) -> bool {
        self.context_ratio.is_none()
            && self.primary_ratio.is_none()
            && self.secondary_ratio.is_none()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TaskLineKind {
    User,
    Reasoning,
    Agent,
    Command,
    FileChanges,
    #[default]
    System,
}

#[derive(Debug, Clone)]
pub enum DashboardEvent {
    Iteration {
        iteration: usize,
        milestone_idx: usize,
        milestone_description: String,
        total_tasks: usize,
    },
    TaskRegistered {
        task_key: String,
        title: String,
    },
    TaskLine {
        task_key: String,
        line: String,
        kind: TaskLineKind,
    },
    TaskStatus {
        task_key: String,
        status: String,
    },
    TaskClosed {
        task_key: String,
    },
    TaskMetrics {
        task_key: String,
        delta: TaskMetricsDelta,
    },
    UsageUpdated {
        windows: Vec<UsageWindowSnapshot>,
    },
    GlobalLine {
        line: String,
    },
}

pub struct Dashboard {
    enabled: bool,
    terminal: Option<Terminal<CrosstermBackend<Stdout>>>,
    state: DashboardState,
}

impl Dashboard {
    pub fn new(enabled: bool) -> Result<Self> {
        if !enabled {
            return Ok(Self {
                enabled,
                terminal: None,
                state: DashboardState::default(),
            });
        }

        enable_raw_mode()?;
        let mut output = stdout();
        execute!(output, EnterAlternateScreen)?;
        let backend = CrosstermBackend::new(output);
        let terminal = Terminal::new(backend)?;

        Ok(Self {
            enabled,
            terminal: Some(terminal),
            state: DashboardState::default(),
        })
    }

    pub fn apply(&mut self, event: DashboardEvent) {
        match event {
            DashboardEvent::Iteration {
                iteration,
                milestone_idx,
                milestone_description,
                total_tasks,
            } => {
                self.state.iteration = iteration;
                self.state.milestone_idx = milestone_idx;
                self.state.milestone_description = milestone_description;
                self.state.total_tasks = total_tasks;
            }
            DashboardEvent::TaskRegistered { task_key, title } => {
                self.state
                    .tasks
                    .entry(task_key)
                    .or_insert(TaskPane::new(title, "pending".to_string()));
                self.state.ensure_active_task();
            }
            DashboardEvent::TaskLine {
                task_key,
                line,
                kind,
            } => {
                let pane = self
                    .state
                    .tasks
                    .entry(task_key.clone())
                    .or_insert(TaskPane::new(task_key.clone(), "pending".to_string()));
                pane.lines.push_back(TaskLogLine { text: line, kind });
                while pane.lines.len() > MAX_TASK_LOG_LINES {
                    pane.lines.pop_front();
                    if !pane.follow_updates {
                        pane.scroll = pane.scroll.saturating_sub(1);
                    }
                }
                if pane.follow_updates {
                    pane.scroll = pane.max_scroll();
                } else {
                    pane.scroll = pane.scroll.min(pane.max_scroll());
                }
                self.state.ensure_active_task();
            }
            DashboardEvent::TaskStatus { task_key, status } => {
                let pane = self
                    .state
                    .tasks
                    .entry(task_key.clone())
                    .or_insert(TaskPane::new(task_key.clone(), status.clone()));
                pane.status = status;
                self.state.ensure_active_task();
            }
            DashboardEvent::TaskClosed { task_key } => {
                self.state.tasks.remove(&task_key);
                self.state.ensure_active_task();
            }
            DashboardEvent::TaskMetrics { task_key, delta } => {
                let pane = self
                    .state
                    .tasks
                    .entry(task_key.clone())
                    .or_insert(TaskPane::new(task_key, "pending".to_string()));
                if let Some(value) = delta.context_ratio {
                    pane.context_ratio = Some(value);
                }
                if let Some(value) = delta.primary_ratio {
                    pane.primary_ratio = Some(value);
                }
                if let Some(value) = delta.secondary_ratio {
                    pane.secondary_ratio = Some(value);
                }
                self.state.ensure_active_task();
            }
            DashboardEvent::UsageUpdated { windows } => {
                self.state.usage_windows = windows;
            }
            DashboardEvent::GlobalLine { line } => {
                self.state.global_lines.push_back(line);
                while self.state.global_lines.len() > MAX_GLOBAL_LOG_LINES {
                    self.state.global_lines.pop_front();
                }
            }
        }
    }

    pub fn render(&mut self) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        if let Some(terminal) = self.terminal.as_mut() {
            terminal.draw(|frame| draw_dashboard(frame, &mut self.state))?;
        }
        Ok(())
    }

    pub fn poll_quit_requested(&mut self) -> Result<bool> {
        if !self.enabled {
            return Ok(false);
        }
        self.state.ensure_active_task();
        if event::poll(Duration::from_millis(0))?
            && let Event::Key(key) = event::read()?
        {
            match key.code {
                KeyCode::Char('q') => return Ok(true),
                KeyCode::Left | KeyCode::Char('h') | KeyCode::BackTab => {
                    self.state.select_previous_task();
                }
                KeyCode::Right | KeyCode::Char('l') | KeyCode::Tab => {
                    self.state.select_next_task();
                }
                KeyCode::Up | KeyCode::Char('k') => {
                    self.state.scroll_active_task_up(SCROLL_STEP);
                }
                KeyCode::Down | KeyCode::Char('j') => {
                    self.state.scroll_active_task_down(SCROLL_STEP);
                }
                KeyCode::PageUp => {
                    self.state.scroll_active_task_up(SCROLL_PAGE_STEP);
                }
                KeyCode::PageDown => {
                    self.state.scroll_active_task_down(SCROLL_PAGE_STEP);
                }
                KeyCode::Home => self.state.scroll_active_task_home(),
                KeyCode::End => self.state.scroll_active_task_end(),
                _ => {}
            }
        }
        Ok(false)
    }

    pub fn finish(&mut self) -> Result<()> {
        if let Some(mut terminal) = self.terminal.take() {
            disable_raw_mode()?;
            execute!(terminal.backend_mut(), LeaveAlternateScreen)?;
            terminal.show_cursor()?;
        }
        self.enabled = false;
        Ok(())
    }

    pub fn disable(&mut self) -> Result<()> {
        self.finish()
    }
}

impl Drop for Dashboard {
    fn drop(&mut self) {
        let _ = self.finish();
    }
}

#[derive(Debug, Default)]
struct DashboardState {
    iteration: usize,
    milestone_idx: usize,
    milestone_description: String,
    total_tasks: usize,
    usage_windows: Vec<UsageWindowSnapshot>,
    tasks: BTreeMap<String, TaskPane>,
    global_lines: VecDeque<String>,
    active_task_key: Option<String>,
}

#[derive(Debug)]
struct TaskPane {
    title: String,
    status: String,
    lines: VecDeque<TaskLogLine>,
    context_ratio: Option<f64>,
    primary_ratio: Option<f64>,
    secondary_ratio: Option<f64>,
    scroll: u16,
    follow_updates: bool,
    viewport_lines: u16,
}

#[derive(Debug)]
struct TaskLogLine {
    text: String,
    kind: TaskLineKind,
}

impl TaskPane {
    fn new(title: String, status: String) -> Self {
        Self {
            title,
            status,
            lines: VecDeque::new(),
            context_ratio: None,
            primary_ratio: None,
            secondary_ratio: None,
            scroll: 0,
            follow_updates: true,
            viewport_lines: 0,
        }
    }

    fn max_scroll(&self) -> u16 {
        let visible = usize::from(self.viewport_lines).max(1);
        let max = self.lines.len().saturating_sub(visible);
        max.min(usize::from(u16::MAX)) as u16
    }
}

impl DashboardState {
    fn ensure_active_task(&mut self) {
        if self.tasks.is_empty() {
            self.active_task_key = None;
            return;
        }
        if let Some(current) = self.active_task_key.as_deref()
            && self.tasks.contains_key(current)
        {
            return;
        }
        self.active_task_key = self.tasks.keys().next().cloned();
    }

    fn select_next_task(&mut self) {
        self.ensure_active_task();
        let keys = self.tasks.keys().cloned().collect::<Vec<_>>();
        if keys.len() <= 1 {
            return;
        }
        let current_index = self
            .active_task_key
            .as_deref()
            .and_then(|current| keys.iter().position(|key| key == current))
            .unwrap_or(0);
        let next_index = (current_index + 1) % keys.len();
        self.active_task_key = Some(keys[next_index].clone());
    }

    fn select_previous_task(&mut self) {
        self.ensure_active_task();
        let keys = self.tasks.keys().cloned().collect::<Vec<_>>();
        if keys.len() <= 1 {
            return;
        }
        let current_index = self
            .active_task_key
            .as_deref()
            .and_then(|current| keys.iter().position(|key| key == current))
            .unwrap_or(0);
        let prev_index = if current_index == 0 {
            keys.len() - 1
        } else {
            current_index - 1
        };
        self.active_task_key = Some(keys[prev_index].clone());
    }

    fn scroll_active_task_up(&mut self, step: u16) {
        let max_scroll = self.active_task_max_scroll();
        if let Some(pane) = self.active_task_mut() {
            pane.scroll = pane.scroll.saturating_sub(step).min(max_scroll);
            pane.follow_updates = false;
        }
    }

    fn scroll_active_task_down(&mut self, step: u16) {
        let max_scroll = self.active_task_max_scroll();
        if let Some(pane) = self.active_task_mut() {
            pane.scroll = pane.scroll.saturating_add(step).min(max_scroll);
            pane.follow_updates = pane.scroll >= max_scroll;
        }
    }

    fn scroll_active_task_home(&mut self) {
        if let Some(pane) = self.active_task_mut() {
            pane.scroll = 0;
            pane.follow_updates = false;
        }
    }

    fn scroll_active_task_end(&mut self) {
        let max_scroll = self.active_task_max_scroll();
        if let Some(pane) = self.active_task_mut() {
            pane.scroll = max_scroll;
            pane.follow_updates = true;
        }
    }

    fn active_task_scroll(&self) -> u16 {
        self.active_task()
            .map(|pane| pane.scroll.min(pane.max_scroll()))
            .unwrap_or(0)
    }

    fn active_task_follow_updates(&self) -> bool {
        self.active_task()
            .map(|pane| pane.follow_updates)
            .unwrap_or(true)
    }

    fn active_task_max_scroll(&self) -> u16 {
        self.active_task().map(TaskPane::max_scroll).unwrap_or(0)
    }

    fn active_task(&self) -> Option<&TaskPane> {
        let key = self.active_task_key.as_deref()?;
        self.tasks.get(key)
    }

    fn active_task_mut(&mut self) -> Option<&mut TaskPane> {
        self.ensure_active_task();
        let key = self.active_task_key.clone()?;
        self.tasks.get_mut(&key)
    }
}

fn draw_dashboard(frame: &mut Frame<'_>, state: &mut DashboardState) {
    let layout = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(7),
            Constraint::Min(6),
            Constraint::Length(8),
        ])
        .split(frame.area());

    let usage_text = if state.usage_windows.is_empty() {
        "usage: n/a".to_string()
    } else {
        let parts = state
            .usage_windows
            .iter()
            .map(|window| format!("{} {:.1}%", window.label, window.used_percent))
            .collect::<Vec<_>>()
            .join(" | ");
        format!("usage: {parts}")
    };

    let active_label = state
        .active_task_key
        .as_deref()
        .map(ToString::to_string)
        .unwrap_or_else(|| "<none>".to_string());
    let active_scroll = state.active_task_scroll();
    let active_follow = state.active_task_follow_updates();
    let summary = Paragraph::new(vec![
        Line::from(format!(
            "Iteration {} | Milestone {} | Tasks {}",
            state.iteration, state.milestone_idx, state.total_tasks
        )),
        Line::from(format!(
            "Milestone: {}",
            if state.milestone_description.is_empty() {
                "<none>"
            } else {
                &state.milestone_description
            }
        )),
        Line::from(usage_text),
        Line::from(format!(
            "Active pane: {} | Follow: {} | Scroll: {}",
            active_label,
            if active_follow { "on" } else { "off" },
            active_scroll
        )),
        Line::from("Pane: h/l or Left/Right or Tab/Shift+Tab | Scroll: j/k, PgUp/PgDn, Home/End"),
    ])
    .block(
        Block::default()
            .title("Ralphd Orchestrator")
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Cyan)),
    );
    frame.render_widget(summary, layout[0]);

    draw_task_grid(frame, layout[1], state);

    let global_text = state
        .global_lines
        .iter()
        .cloned()
        .collect::<Vec<_>>()
        .join("\n");
    let footer = Paragraph::new(global_text)
        .block(Block::default().title("Workflow Log").borders(Borders::ALL))
        .wrap(Wrap { trim: false });
    frame.render_widget(footer, layout[2]);
}

fn draw_task_grid(frame: &mut Frame<'_>, area: Rect, state: &mut DashboardState) {
    if state.tasks.is_empty() {
        let empty = Paragraph::new("No active Codex threads")
            .block(Block::default().title("Threads").borders(Borders::ALL));
        frame.render_widget(empty, area);
        return;
    }

    let task_count = state.tasks.len();
    let cols = (task_count as f64).sqrt().ceil() as usize;
    let cols = cols.max(1);
    let rows = task_count.div_ceil(cols);

    let row_constraints = vec![Constraint::Percentage((100 / rows.max(1)) as u16); rows];
    let row_chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints(row_constraints)
        .split(area);

    let task_keys = state.tasks.keys().cloned().collect::<Vec<_>>();
    let mut index = 0usize;

    for row_area in row_chunks.iter().copied() {
        let col_constraints = vec![Constraint::Percentage((100 / cols.max(1)) as u16); cols];
        let col_chunks = Layout::default()
            .direction(Direction::Horizontal)
            .constraints(col_constraints)
            .split(row_area);

        for pane_area in col_chunks.iter().copied() {
            if index >= task_keys.len() {
                break;
            }
            let task_key = &task_keys[index];
            index += 1;
            let is_active = state.active_task_key.as_deref() == Some(task_key.as_str());
            let pane = state
                .tasks
                .get_mut(task_key)
                .expect("task key should exist in state");
            pane.viewport_lines = pane_area.height.saturating_sub(2);
            if pane.follow_updates {
                pane.scroll = pane.max_scroll();
            } else {
                pane.scroll = pane.scroll.min(pane.max_scroll());
            }
            let title = format!(
                "{} [{}] {}",
                pane.title,
                pane.status,
                format_panel_metrics(pane)
            );
            let body = pane
                .lines
                .iter()
                .map(|entry| {
                    Line::styled(
                        entry.text.clone(),
                        Style::default().fg(color_for_task_line(entry.kind)),
                    )
                })
                .collect::<Vec<_>>();
            let widget = Paragraph::new(body)
                .block(
                    Block::default()
                        .title(title)
                        .borders(Borders::ALL)
                        .border_style(
                            Style::default()
                                .fg(if is_active {
                                    Color::Cyan
                                } else {
                                    color_for_status(&pane.status)
                                })
                                .add_modifier(if is_active {
                                    Modifier::BOLD | Modifier::UNDERLINED
                                } else {
                                    Modifier::BOLD
                                }),
                        ),
                )
                .scroll((pane.scroll, 0))
                .wrap(Wrap { trim: false });
            frame.render_widget(widget, pane_area);
        }
    }
}

fn format_panel_metrics(pane: &TaskPane) -> String {
    let context = pane
        .context_ratio
        .map(|v| format!("{:.1}%", v * 100.0))
        .unwrap_or_else(|| "-".to_string());

    let primary = pane
        .primary_ratio
        .map(|v| format!("{v:.1}%"))
        .unwrap_or_else(|| "-".to_string());
    let secondary = pane
        .secondary_ratio
        .map(|v| format!("{v:.1}%"))
        .unwrap_or_else(|| "-".to_string());

    format!("ctx({context}) rl({primary}, {secondary})")
}

fn color_for_status(status: &str) -> Color {
    match status {
        "running" => Color::Yellow,
        "completed" => Color::Green,
        "failed" => Color::Red,
        "retrying" => Color::LightYellow,
        _ => Color::White,
    }
}

fn color_for_task_line(kind: TaskLineKind) -> Color {
    match kind {
        TaskLineKind::User => Color::LightBlue,
        TaskLineKind::Reasoning => Color::Yellow,
        TaskLineKind::Agent => Color::Green,
        TaskLineKind::Command => Color::Cyan,
        TaskLineKind::FileChanges => Color::Magenta,
        TaskLineKind::System => Color::Gray,
    }
}
