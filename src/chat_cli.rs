use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::io::{self, Write};
use std::process::{Child, Command as StdCommand, Stdio};
use std::sync::mpsc as std_mpsc;
use std::sync::Arc;
use std::time::Duration;

use codex_stdio_domain_demo::codex_client::{CodexChatClient, TurnStreamEvent};
use crossterm::event::{self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use crossterm::terminal::{self, EnterAlternateScreen, LeaveAlternateScreen};
use crossterm::ExecutableCommand;
use ratatui::layout::{Alignment, Constraint, Direction, Layout};
use ratatui::prelude::{Color, Line, Modifier, Style, Terminal};
use ratatui::prelude::{CrosstermBackend, Frame};
use ratatui::widgets::{Block, Borders, Paragraph, Wrap};
use ratatui::text::Span;
use pulldown_cmark::{Event as MdEvent, HeadingLevel, Options, Parser, Tag, TagEnd};
use tokio::runtime::Runtime;
use tokio::sync::{mpsc as tokio_mpsc, Mutex as TokioMutex};

#[derive(Debug, Clone, Copy)]
enum Provider {
    Codex,
    Claude,
}

impl Provider {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Codex => "codex",
            Self::Claude => "claude",
        }
    }

    fn backend_command(&self) -> Vec<String> {
        match self {
            Self::Codex => vec![
                "codex".to_string(),
                "app-server".to_string(),
                "--listen".to_string(),
                "stdio://".to_string(),
            ],
            Self::Claude => vec![
                "claude".to_string(),
                "app-server".to_string(),
                "--listen".to_string(),
                "stdio://".to_string(),
            ],
        }
    }

    fn supported(&self) -> bool {
        matches!(self, Self::Codex)
    }
}

#[derive(Debug, Clone, Copy)]
enum Role {
    User,
    Assistant,
    System,
}

#[derive(Debug)]
struct Message {
    role: Role,
    text: String,
}

#[derive(Debug, Default)]
struct ToolRun {
    command: String,
    started: bool,
    output: String,
}

struct AppState {
    input: String,
    messages: Vec<Message>,
    status: String,
    waiting: bool,
    thread_id: Option<String>,
    turn_id: Option<String>,
    saw_assistant_text: bool,
    saw_tool_output: bool,
    loading_tick: u8,
    stream_rx: Option<tokio_mpsc::UnboundedReceiver<TurnStreamEvent>>,
    done_rx: Option<std_mpsc::Receiver<Result<String, String>>>,
    tool_runs: HashMap<String, ToolRun>,
    scroll: u16,
    auto_scroll: bool,
    split_after_tool_completion: bool,
    next_tool_fallback_id: u64,
    provider: Provider,
}

impl Default for AppState {
    fn default() -> Self {
        Self {
            input: String::new(),
            messages: Vec::new(),
            status: "ready".to_string(),
            waiting: false,
            thread_id: None,
            turn_id: None,
            saw_assistant_text: false,
            saw_tool_output: false,
            loading_tick: 0,
            stream_rx: None,
            done_rx: None,
            tool_runs: HashMap::new(),
            scroll: 0,
            auto_scroll: true,
            split_after_tool_completion: false,
            next_tool_fallback_id: 0,
            provider: Provider::Codex,
        }
    }
}

fn parse_args() -> (String, bool, Option<String>, Option<String>, Option<Provider>, bool, bool) {
    let mut url = "ws://127.0.0.1:9002".to_string();
    let mut trace = false;
    let mut trace_file = None;
    let mut thread_id = None;
    let mut provider = None;
    let mut provider_requested = false;
    let mut explicit_url = false;
    let mut args = std::env::args().skip(1).peekable();

    while let Some(arg) = args.next() {
        if arg == "--trace" || arg == "-v" {
            trace = true;
            continue;
        }
        if arg == "--trace-file" {
            if let Some(p) = args.next() {
                trace = true;
                trace_file = Some(p);
            }
            continue;
        }
        if arg.starts_with("--trace-file=") {
            trace = true;
            trace_file = Some(arg["--trace-file=".len()..].to_string());
            continue;
        }
        if arg == "--provider" {
            if let Some(next) = args.next() {
                provider_requested = true;
                provider = parse_provider(&next);
                if provider.is_none() {
                    eprintln!("unsupported provider: {next}，已回退为 codex");
                    provider = Some(Provider::Codex);
                }
            }
            continue;
        }
        if arg.starts_with("--provider=") {
            let v = &arg["--provider=".len()..];
            provider_requested = true;
            provider = parse_provider(v);
            if provider.is_none() {
                eprintln!("unsupported provider: {v}，已回退为 codex");
                provider = Some(Provider::Codex);
            }
            continue;
        }
        if arg == "--thread-id" {
            if let Some(next) = args.next() {
                thread_id = Some(next);
            }
            continue;
        }
        if arg.starts_with("--thread-id=") {
            thread_id = Some(arg["--thread-id=".len()..].to_string());
            continue;
        }
        if !arg.starts_with('-') {
            url = arg;
            explicit_url = true;
        }
    }
    (
        url,
        trace,
        trace_file,
        thread_id,
        provider,
        provider_requested,
        explicit_url,
    )
}

fn parse_provider(raw: &str) -> Option<Provider> {
    match raw.to_ascii_lowercase().as_str() {
        "codex" => Some(Provider::Codex),
        "claude" => Some(Provider::Claude),
        _ => None,
    }
}

fn resolve_server_binary() -> Option<PathBuf> {
    let exe = std::env::current_exe().ok()?;
    let dir = exe.parent()?;
    let bin_name = if cfg!(windows) {
        "ws-codex-server.exe"
    } else {
        "ws-codex-server"
    };
    Some(dir.join(bin_name))
}

fn start_local_server(provider: Provider, trace: bool) -> Result<(String, Option<Child>), String> {
    let server_bin = resolve_server_binary().unwrap_or_else(|| PathBuf::from("ws-codex-server"));
    let mut cmd = StdCommand::new(server_bin);
    cmd.arg("0.0.0.0:9002")
        .arg("--")
        .args(provider.backend_command());

    if !trace {
        cmd.stdout(Stdio::null()).stderr(Stdio::null());
    }
    let child = cmd
        .spawn()
        .map_err(|e| format!("failed to spawn ws server: {e}"))?;
    let url = "ws://127.0.0.1:9002".to_string();
    Ok((url, Some(child)))
}

fn session_file_path() -> PathBuf {
    let home = std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .unwrap_or_else(|_| ".".to_string());
    Path::new(&home)
        .join(".vibetunnel")
        .join("chat_cli_session")
}

fn save_last_thread_id(thread_id: &str) {
    let path = session_file_path();
    if let Some(parent) = path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    let _ = fs::write(path, thread_id.as_bytes());
}

fn merge_stream_chunk(existing: &str, chunk: &str) -> String {
    if chunk.is_empty() {
        return String::new();
    }
    if existing.is_empty() {
        return chunk.to_string();
    }
    if existing == chunk || existing.ends_with(chunk) {
        return String::new();
    }
    if let Some(rest) = chunk.strip_prefix(existing) {
        return rest.to_string();
    }
    if existing.starts_with(chunk) {
        return String::new();
    }
    chunk.to_string()
}

fn ensure_last_assistant(messages: &mut Vec<Message>) -> &mut Message {
    let need_new = !matches!(messages.last(), Some(m) if matches!(m.role, Role::Assistant));
    if need_new {
        messages.push(Message {
            role: Role::Assistant,
            text: String::new(),
        });
    }
    messages.last_mut().expect("assistant message exists")
}

fn markdown_to_lines(raw: &str, color: Color, first_prefix: &str, rest_prefix: &str) -> Vec<Line<'static>> {
    let normalized = normalize_markdown_text(raw);

    let base_style = Style::default().fg(color);
    let mut style_stack: Vec<Style> = vec![base_style];
    let mut lines: Vec<Line<'static>> = Vec::new();
    let mut current: Vec<Span<'static>> = Vec::new();
    let mut is_first_line = true;

    let push_with_prefix = |lines: &mut Vec<Line<'static>>,
                           current: &mut Vec<Span<'static>>,
                           is_first_line: &mut bool,
                           first_prefix: &str,
                           rest_prefix: &str,
                           base_style: &Style| {
        let prefix = if *is_first_line { first_prefix } else { rest_prefix };
        *is_first_line = false;
        let mut spans = vec![Span::styled(prefix.to_string(), *base_style)];
        spans.append(current);
        lines.push(Line::from(spans));
    };

    let current_style = |stack: &Vec<Style>| -> Style {
        *stack.last().unwrap_or(&base_style)
    };

    let mut open_tags: Vec<u8> = Vec::new();

    for event in Parser::new_ext(&normalized, Options::all()) {
        match event {
            MdEvent::Start(tag) => match tag {
                Tag::Heading {
                    level: HeadingLevel::H1,
                    ..
                }
                | Tag::Heading {
                    level: HeadingLevel::H2,
                    ..
                }
                | Tag::Heading {
                    level: HeadingLevel::H3,
                    ..
                }
                | Tag::Heading {
                    level: HeadingLevel::H4,
                    ..
                }
                | Tag::Heading {
                    level: HeadingLevel::H5,
                    ..
                }
                | Tag::Heading {
                    level: HeadingLevel::H6,
                    ..
                } => {
                    let cs = current_style(&style_stack).add_modifier(Modifier::BOLD);
                    style_stack.push(cs);
                    open_tags.push(1);
                }
                Tag::Paragraph => {
                    open_tags.push(2);
                    style_stack.push(current_style(&style_stack));
                }
                Tag::Emphasis => {
                    let cs = current_style(&style_stack).add_modifier(Modifier::ITALIC);
                    style_stack.push(cs);
                    open_tags.push(3);
                }
                Tag::Strong => {
                    let cs = current_style(&style_stack).add_modifier(Modifier::BOLD);
                    style_stack.push(cs);
                    open_tags.push(4);
                }
                Tag::Strikethrough => {
                    let cs = current_style(&style_stack).add_modifier(Modifier::CROSSED_OUT);
                    style_stack.push(cs);
                    open_tags.push(5);
                }
                Tag::BlockQuote(_) => {
                    current.push(Span::styled("┊ ".to_string(), current_style(&style_stack)));
                    let cs = current_style(&style_stack).add_modifier(Modifier::DIM);
                    style_stack.push(cs);
                    open_tags.push(6);
                }
                Tag::CodeBlock(_) => {
                    let cs = current_style(&style_stack).add_modifier(Modifier::DIM);
                    style_stack.push(cs);
                    current.push(Span::styled("".to_string(), cs));
                    open_tags.push(7);
                }
                Tag::List(_) => {
                    let cs = current_style(&style_stack);
                    style_stack.push(cs);
                    open_tags.push(8);
                }
                Tag::Item => {
                    current.push(Span::styled("• ".to_string(), current_style(&style_stack)));
                    open_tags.push(9);
                }
                Tag::Link { .. } => {
                    let cs = current_style(&style_stack).add_modifier(Modifier::UNDERLINED);
                    style_stack.push(cs);
                    open_tags.push(10);
                }
                _ => {
                    open_tags.push(0);
                }
            },
            MdEvent::End(tag) => {
                if style_stack.len() > 1 {
                    style_stack.pop();
                }
                if !open_tags.is_empty() {
                    open_tags.pop();
                }

                match tag {
                    TagEnd::Item | TagEnd::List(_) | TagEnd::Paragraph => {
                        push_with_prefix(
                            &mut lines,
                            &mut current,
                            &mut is_first_line,
                            &first_prefix,
                            &rest_prefix,
                            &base_style,
                        );
                        current.clear();
                    }
                    _ => {}
                }
            }
            MdEvent::Text(text) => {
                let style = current_style(&style_stack);
                let mut is_first_text_line = true;
                for line in text.split('\n') {
                    if !is_first_text_line {
                        push_with_prefix(
                            &mut lines,
                            &mut current,
                            &mut is_first_line,
                            &first_prefix,
                            &rest_prefix,
                            &base_style,
                        );
                        current.clear();
                    }
                    is_first_text_line = false;
                    current.push(Span::styled(line.to_string(), style));
                }
            }
            MdEvent::Code(code) => {
                let cs = current_style(&style_stack).add_modifier(Modifier::DIM);
                let mut is_first_code_line = true;
                for line in code.split('\n') {
                    if !is_first_code_line {
                        push_with_prefix(
                            &mut lines,
                            &mut current,
                            &mut is_first_line,
                            &first_prefix,
                            &rest_prefix,
                            &base_style,
                        );
                        current.clear();
                    }
                    is_first_code_line = false;
                    current.push(Span::styled(line.to_string(), cs));
                }
            }
            MdEvent::SoftBreak | MdEvent::HardBreak => {
                if !current.is_empty() {
                    push_with_prefix(
                        &mut lines,
                        &mut current,
                        &mut is_first_line,
                        &first_prefix,
                        &rest_prefix,
                        &base_style,
                    );
                    current.clear();
                }
            }
            MdEvent::Rule => {
                current.push(Span::styled("—".repeat(3), current_style(&style_stack)));
                push_with_prefix(
                    &mut lines,
                    &mut current,
                    &mut is_first_line,
                    &first_prefix,
                    &rest_prefix,
                    &base_style,
                );
                current.clear();
            }
            _ => {}
        }
    }

    if !current.is_empty() || lines.is_empty() {
        push_with_prefix(
            &mut lines,
            &mut current,
            &mut is_first_line,
            &first_prefix,
            &rest_prefix,
            &base_style,
        );
    }

    lines
}

fn normalize_markdown_text(raw: &str) -> String {
    let s = raw
        .replace("\r\n", "\n")
        .replace('\r', "\n")
        .replace("\\r\\n", "\n")
        .replace("\\n", "\n");

    let mut out = String::with_capacity(s.len());
    let chars: Vec<char> = s.chars().collect();
    let mut idx = 0usize;
    let mut at_line_start = true;

    while idx < chars.len() {
        let c = chars[idx];
        let prev_is_line_start = at_line_start;

        if c == '\n' {
            at_line_start = true;
            out.push('\n');
            idx += 1;
            continue;
        }

        if c == '•' {
            let needs_newline = !prev_is_line_start && !out.ends_with('\n');
            if needs_newline {
                out.push('\n');
            }
            out.push('•');
            if idx + 1 < chars.len() && chars[idx + 1] == ' ' {
                out.push(' ');
                idx += 1;
            } else {
                out.push(' ');
            }
            at_line_start = false;
            idx += 1;
            continue;
        }

        if c == '-' && idx + 1 < chars.len() && chars[idx + 1] == ' ' {
            if !prev_is_line_start && !out.ends_with('\n') {
                out.push('\n');
            }
            out.push('-');
            out.push(' ');
            at_line_start = false;
            idx += 2;
            continue;
        }

        if c == '*' && idx + 1 < chars.len() && chars[idx + 1] == ' ' {
            if !prev_is_line_start && !out.ends_with('\n') {
                out.push('\n');
            }
            out.push('*');
            out.push(' ');
            at_line_start = false;
            idx += 2;
            continue;
        }

        if c.is_ascii_digit()
            && idx + 2 < chars.len()
            && chars[idx + 1] == '.'
            && chars[idx + 2] == ' '
            && !prev_is_line_start
            && !out.ends_with('\n')
        {
            out.push('\n');
            out.push(c);
            out.push('.');
            out.push(' ');
            at_line_start = false;
            idx += 3;
            continue;
        }

        out.push(c);
        idx += 1;
        at_line_start = c == '\n';
    }

    out
}

fn show_tool_header(messages: &mut Vec<Message>, method: &str, command: &str) {
    messages.push(Message {
        role: Role::Assistant,
        text: format!("[{method}] 执行命令: {command}"),
    });
}

fn normalize_tool_output(raw: &str) -> String {
    raw.replace("\r\n", "\n")
        .replace('\r', "\n")
        .replace("\\r\\n", "\n")
        .replace("\\n", "\n")
        .trim_end_matches('\n')
        .to_string()
}

fn extract_tool_output(text: &str) -> Option<&str> {
    let text = text.trim();
    if text.is_empty() || text == "命令执行完成" {
        None
    } else {
        Some(text)
    }
}

fn append_tool_output(dst: &mut String, chunk: &str) {
    let chunk = chunk.trim();
    if chunk.is_empty() {
        return;
    }
    if !dst.is_empty() && !dst.ends_with('\n') {
        dst.push('\n');
    }
    dst.push_str(chunk);
}

fn push_tool_completion(messages: &mut Vec<Message>, method: &str, command: &str, output: Option<&str>) {
    let mut text = format!("[{method}] 执行完成: {command}");
    if let Some(output) = output {
        let output = normalize_tool_output(output);
        if !output.trim().is_empty() {
            text.push('\n');
            text.push_str("```text\n");
            text.push_str(&output);
            text.push('\n');
            text.push_str("```");
        }
    }

    messages.push(Message {
        role: Role::Assistant,
        text,
    });
}

fn drain_turn_events(state: &mut AppState) {
    let mut done = false;
    let mut had_event = false;
    let mut fallback_id = state.next_tool_fallback_id;

    if let Some(rx) = state.stream_rx.as_mut() {
        loop {
            match rx.try_recv() {
                Ok(ev) => match ev {
                    TurnStreamEvent::Started { turn_id } => state.turn_id = Some(turn_id),
                    TurnStreamEvent::Delta { text, .. } => {
                        if state.split_after_tool_completion {
                            state.messages.push(Message {
                                role: Role::Assistant,
                                text: String::new(),
                            });
                            state.split_after_tool_completion = false;
                        }
                        let last = ensure_last_assistant(&mut state.messages);
                        let add = merge_stream_chunk(&last.text, &text);
                        if !add.is_empty() {
                            last.text.push_str(&add);
                        }
                        state.saw_assistant_text = true;
                        had_event = true;
                    }
                    TurnStreamEvent::Completed { text, .. } => {
                        if state.split_after_tool_completion {
                            state.messages.push(Message {
                                role: Role::Assistant,
                                text: String::new(),
                            });
                            state.split_after_tool_completion = false;
                        }
                        if !text.is_empty() {
                            let last = ensure_last_assistant(&mut state.messages);
                            let add = merge_stream_chunk(&last.text, &text);
                            if !add.is_empty() {
                                last.text.push_str(&add);
                            }
                            state.saw_assistant_text = true;
                        }
                        done = true;
                        had_event = true;
                    }
                    TurnStreamEvent::Tool {
                        method,
                        text,
                        command,
                        item_id,
                        done: tool_done,
                    } => {
                        let key = match item_id {
                            Some(id) => id,
                            None => {
                                fallback_id = fallback_id.saturating_add(1);
                                format!("{method}:#{fallback_id}")
                            }
                        };

                        let command = command.unwrap_or_else(|| "unknown command".to_string());
                        let text_payload = text;
                        let output_from_event = extract_tool_output(&text_payload);
                        if tool_done {
                            if let Some(run) = state.tool_runs.remove(&key) {
                                let command = if run.command.is_empty() {
                                    command.clone()
                                } else {
                                    run.command
                                };
                                let mut output = run.output;
                                if let Some(chunk) = output_from_event {
                                    if !output.trim().is_empty() && output.ends_with(chunk) {
                                        // 只在非重复时追加，避免 codex 先回填完整 output 时出现重复
                                    } else {
                                        append_tool_output(&mut output, chunk);
                                    }
                                }
                                push_tool_completion(
                                    &mut state.messages,
                                    &method,
                                    command.as_str(),
                                    Some(output.trim()),
                                );
                            } else {
                                push_tool_completion(
                                    &mut state.messages,
                                    &method,
                                    &command,
                                    output_from_event,
                                );
                            }
                            state.split_after_tool_completion = true;
                            state.saw_tool_output = true;
                            had_event = true;
                            continue;
                        }

                        let run = state.tool_runs.entry(key).or_default();
                        if run.command.is_empty() {
                            run.command = command.clone();
                        }

                        if let Some(cmd_echo) = output_from_event {
                            if cmd_echo != run.command.as_str() {
                                append_tool_output(&mut run.output, cmd_echo);
                            }
                        }

                        if !run.started {
                            let command_for_title = if run.command.is_empty() {
                                "unknown command".to_string()
                            } else {
                                run.command.clone()
                            };
                            show_tool_header(&mut state.messages, &method, &command_for_title);
                            run.started = true;
                        }

                        state.saw_tool_output = true;
                        had_event = true;
                        continue;
                    }
                    TurnStreamEvent::Error { message, .. } => {
                        state
                            .messages
                            .push(Message { role: Role::System, text: format!("error: {message}") });
                        state.status = "error".to_string();
                        done = true;
                        had_event = true;
                    }
                },
                Err(tokio_mpsc::error::TryRecvError::Empty) => break,
                Err(_) => {
                    done = true;
                    break;
                }
            }
        }
    }
    state.next_tool_fallback_id = fallback_id;

    if let Some(done_rx) = state.done_rx.as_ref() {
        match done_rx.try_recv() {
            Ok(Ok(text)) => {
                if state.split_after_tool_completion {
                    state.messages.push(Message {
                        role: Role::Assistant,
                        text: String::new(),
                    });
                    state.split_after_tool_completion = false;
                }
                if text.is_empty() {
                    if !state.saw_assistant_text && !state.saw_tool_output {
                        state.messages.push(Message {
                            role: Role::System,
                            text: "codex 当前轮没有可展示文本（可能尚未产出可读回复）".to_string(),
                        });
                    }
                } else if !state.saw_assistant_text {
                    let last = ensure_last_assistant(&mut state.messages);
                    if last.text.trim().is_empty() {
                        last.text = text;
                    } else {
                        let add = merge_stream_chunk(&last.text, &text);
                        if !add.is_empty() {
                            last.text.push_str(&add);
                        }
                    }
                    state.saw_assistant_text = true;
                }
                state.status = "completed".to_string();
                done = true;
                had_event = true;
            }
            Ok(Err(err)) => {
                state
                    .messages
                    .push(Message { role: Role::System, text: format!("error: {err}") });
                state.status = "error".to_string();
                done = true;
                had_event = true;
            }
            Err(std_mpsc::TryRecvError::Empty) => {}
            Err(_) => done = true,
        }
    }

    if done {
        state.waiting = false;
        state.turn_id = None;
        state.stream_rx = None;
        state.done_rx = None;
        state.loading_tick = 0;
        state.tool_runs.clear();
        state.auto_scroll = true;
    }

    if had_event && state.waiting {
        state.auto_scroll = true;
    }
}

fn estimate_rendered_rows(lines: &[Line], width: usize) -> usize {
    let width = width.max(1);
    let mut total = 0usize;
    for line in lines {
        let chars = line.to_string().chars().count();
        total += if chars == 0 { 1 } else { (chars - 1) / width + 1 };
    }
    total
}

fn ui_draw(f: &mut Frame, state: &mut AppState) {
    let layout = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Min(3),
            Constraint::Length(3),
        ])
        .split(f.size());

    let mut lines = Vec::new();
    for msg in &state.messages {
        let (prefix, color) = match msg.role {
            Role::User => ("你", Color::Cyan),
            Role::Assistant => ("codex", Color::Green),
            Role::System => ("sys", Color::Yellow),
        };
        let first_prefix = format!("{prefix}: ");
        let rest_prefix = " ".repeat(first_prefix.len());
        let parsed = markdown_to_lines(&msg.text, color, &first_prefix, &rest_prefix);
        lines.extend(parsed);
    }
    if lines.is_empty() {
        lines.push(Line::from("还没有消息，输入后回车开始聊天"));
    }

    let viewport_height = layout[1].height.saturating_sub(2) as usize;
    let rendered_height = estimate_rendered_rows(&lines, layout[1].width.saturating_sub(2) as usize);
    let max_scroll = rendered_height.saturating_sub(viewport_height) as u16;
    if state.auto_scroll {
        state.scroll = max_scroll;
    } else if state.scroll > max_scroll {
        state.scroll = max_scroll;
    }

    let convo = Paragraph::new(lines)
        .block(Block::default().title("Conversation").borders(Borders::ALL))
        .wrap(Wrap { trim: false })
        .scroll((state.scroll, 0));

    let input = Paragraph::new(state.input.clone()).block(
        Block::default()
            .title(format!("Input: {}", state.status))
            .borders(Borders::ALL),
    );

    let provider = state.provider.as_str();
    let thread_hint = state
        .thread_id
        .as_deref()
        .map_or_else(|| "thread: <none>".to_string(), |id| format!("thread: {id}"));

    let status_text = if state.waiting {
        let spinner = match state.loading_tick % 4 {
            0 => "/",
            1 => "-",
            2 => "\\",
            _ => "|",
        };
        format!("{thread_hint} | provider={provider} | {spinner} 正在处理 {provider} 响应...  Ctrl+C: 打断本轮 | Esc: 退出")
    } else {
        format!(
            "{thread_hint} | provider={provider} | Enter: 发送 | Esc: 退出 | ↑/↓: 上下1行 | PgUp/PgDn: 上下10行 | Home/End: 到顶/到底"
        )
    };
    let status = Paragraph::new(status_text).alignment(Alignment::Left).block(
        Block::default()
            .title("Tips")
            .borders(Borders::ALL),
    );

    f.render_widget(convo, layout[1]);
    f.render_widget(input, layout[2]);
    f.render_widget(status, layout[0]);
}

fn start_turn(
    rt: &Runtime,
    client: &Arc<TokioMutex<CodexChatClient>>,
    thread_id: &str,
    prompt: String,
    state: &mut AppState,
) {
    if state.waiting {
        return;
    }

    let (stream_tx, stream_rx) = tokio_mpsc::unbounded_channel::<TurnStreamEvent>();
    let (done_tx, done_rx) = std_mpsc::channel::<Result<String, String>>();
    let client = Arc::clone(client);
    let thread_id = thread_id.to_string();
    let prompt_for_spawn = prompt.clone();
    rt.spawn(async move {
        let mut guard = client.lock().await;
        let result = guard
            .send_turn_streaming(&thread_id, &prompt_for_spawn, stream_tx)
            .await;
        let _ = done_tx.send(result);
    });

    state.messages.push(Message {
        role: Role::User,
        text: prompt,
    });
    state.messages.push(Message {
        role: Role::Assistant,
        text: String::new(),
    });
    state.split_after_tool_completion = false;
    state.saw_assistant_text = false;
    state.saw_tool_output = false;
    state.loading_tick = 0;
    state.waiting = true;
    state.auto_scroll = true;
    state.status = "waiting for codex".to_string();
    state.stream_rx = Some(stream_rx);
    state.done_rx = Some(done_rx);
    state.turn_id = None;
}

fn main() {
    let (
        url,
        trace,
        trace_file,
        cli_thread_id,
        provider,
        provider_requested,
        explicit_url,
    ) = parse_args();
    let provider = provider.unwrap_or(Provider::Codex);
    if !provider.supported() {
        eprintln!("provider '{}' is currently not supported yet.", provider.as_str());
        return;
    }

    let (url, server_child) = if explicit_url || !provider_requested {
        (url, None)
    } else {
        match start_local_server(provider, trace) {
            Ok((local_url, child)) => (local_url, child),
            Err(err) => {
                eprintln!("start local ws-codex-server failed: {err}");
                return;
            }
        }
    };
    let mut server_child = server_child;

    eprintln!("chat-cli start");
    eprintln!("  url: {url}");
    eprintln!("  trace: {trace}");
    eprintln!("  provider: {}", provider.as_str());
    eprintln!(
        "  thread-id: {}",
        cli_thread_id
            .as_deref()
            .unwrap_or("<new thread>")
    );

    let mut stdout = io::stdout();
    if let Err(err) = stdout.execute(EnterAlternateScreen) {
        eprintln!("failed to enter alternate screen: {err}");
        return;
    }
    if let Err(err) = terminal::enable_raw_mode() {
        eprintln!("failed to enable raw mode: {err}");
        let _ = stdout.execute(LeaveAlternateScreen);
        return;
    }

    let mut terminal = match Terminal::new(CrosstermBackend::new(io::stdout())) {
        Ok(v) => v,
        Err(err) => {
            eprintln!("terminal init failed: {err}");
            let _ = terminal::disable_raw_mode();
            let _ = stdout.execute(LeaveAlternateScreen);
            return;
        }
    };

    let rt = match Runtime::new() {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("failed to init tokio runtime: {err}");
            let _ = terminal::disable_raw_mode();
            let _ = stdout.execute(LeaveAlternateScreen);
            return;
        }
    };

    let requested_thread = cli_thread_id;

    let (client, thread_id, reused_session) = match rt.block_on(async {
        let mut cli = CodexChatClient::connect(&url, trace, trace_file).await?;
        cli.initialize().await?;
        let mut reused_session = false;
        let thread_id = if let Some(thread_id) = requested_thread.clone() {
            match cli.resume_thread(&thread_id).await {
                Ok(id) => {
                    reused_session = true;
                    id
                }
                Err(err) => {
                    return Err(format!("resume thread {thread_id} failed: {err}"));
                }
            }
        } else {
            cli.start_thread().await?
        };
        Ok::<(CodexChatClient, String, bool), String>((cli, thread_id, reused_session))
    }) {
        Ok(v) => v,
        Err(err) => {
            if let Some(req) = requested_thread {
                eprintln!("connect failed while resuming thread {req}: {err}");
                eprintln!(
                    "提示：该 thread 当前不可恢复或未加载，已保持失败信息返回。可尝试先不带 --thread-id 重新建新对话。"
                );
            } else {
                eprintln!("connect failed: {err}");
            }
            let _ = terminal::disable_raw_mode();
            let _ = stdout.execute(LeaveAlternateScreen);
            return;
        }
    };
    let client = Arc::new(TokioMutex::new(client));

    let mut state = AppState::default();
    state.provider = provider;
    state.thread_id = Some(thread_id.clone());
    state.messages.push(Message {
        role: Role::System,
        text: format!(
            "已连接 {}，输入消息，回车发送。thread：{thread_id} ({})",
            provider.as_str(),
            if reused_session { "恢复 thread" } else { "新建 thread" }
        ),
    });

    let mut exit = false;
    while !exit {
        drain_turn_events(&mut state);
        if state.waiting {
            state.loading_tick = state.loading_tick.saturating_add(1) % 4;
        }

        if let Err(err) = terminal.draw(|f| ui_draw(f, &mut state)) {
            eprintln!("draw failed: {err}");
            break;
        }

        let has_event = event::poll(Duration::from_millis(32)).unwrap_or(false);
        if !has_event {
            continue;
        }

        let event = match event::read() {
            Ok(v) => v,
            Err(_) => continue,
        };

        if let Event::Key(key) = event {
            if key.kind != KeyEventKind::Press {
                continue;
            }

            match key {
                KeyEvent { code: KeyCode::Esc, .. } => {
                    if state.waiting {
                        state.messages.push(Message {
                            role: Role::System,
                            text: "请先结束当前回复再退出".to_string(),
                        });
                        continue;
                    }
                    exit = true;
                }
                KeyEvent { code: KeyCode::Enter, .. } => {
                    let prompt = state.input.trim().to_string();
                    if prompt.is_empty() {
                        continue;
                    }
                    state.input.clear();
                    if let Some(thread_id) = state.thread_id.clone() {
                        start_turn(&rt, &client, &thread_id, prompt, &mut state);
                    } else {
                        state.messages.push(Message {
                            role: Role::System,
                            text: "没有可用 thread_id".to_string(),
                        });
                    }
                }
                KeyEvent { code: KeyCode::Backspace, .. } => {
                    state.input.pop();
                }
                KeyEvent {
                    code: KeyCode::Char('c'),
                    modifiers,
                    ..
                } if modifiers.contains(KeyModifiers::CONTROL) => {
                    if state.waiting && state.thread_id.is_some() && state.turn_id.is_some() {
                        let thread_id = state.thread_id.clone().unwrap_or_default();
                        let turn_id = state.turn_id.clone().unwrap_or_default();
                        let client = Arc::clone(&client);
                        rt.spawn(async move {
                            let mut guard = client.lock().await;
                            let _ = guard.interrupt_turn(&thread_id, &turn_id).await;
                        });
                        state.status = "sent turn/interrupt".to_string();
                    }
                }
                KeyEvent { code: KeyCode::Up, .. } => {
                    state.auto_scroll = false;
                    state.scroll = state.scroll.saturating_sub(1);
                }
                KeyEvent { code: KeyCode::Down, .. } => {
                    state.auto_scroll = false;
                    state.scroll = state.scroll.saturating_add(3);
                }
                KeyEvent { code: KeyCode::PageUp, .. } => {
                    state.auto_scroll = false;
                    state.scroll = state.scroll.saturating_sub(10);
                }
                KeyEvent { code: KeyCode::PageDown, .. } => {
                    state.auto_scroll = false;
                    state.scroll = state.scroll.saturating_add(10);
                }
                KeyEvent { code: KeyCode::Home, .. } => {
                    state.auto_scroll = false;
                    state.scroll = 0;
                }
                KeyEvent { code: KeyCode::End, .. } => {
                    state.auto_scroll = true;
                }
                KeyEvent {
                    code: KeyCode::Char(c),
                    modifiers,
                    ..
                } => {
                    if !modifiers.contains(KeyModifiers::CONTROL) {
                        state.input.push(c);
                    }
                }
                _ => {}
            }
        }
    }

    if let Err(err) = terminal::disable_raw_mode() {
        eprintln!("disable_raw_mode failed: {err}");
    }
    if let Err(err) = io::stdout().execute(LeaveAlternateScreen) {
        eprintln!("leave screen failed: {err}");
    }
    if let Some(thread_id) = state.thread_id.as_deref() {
        save_last_thread_id(thread_id);
    }
    if let Some(mut child) = server_child.take() {
        let _ = child.kill();
        let _ = child.wait();
    }
    if let Err(err) = terminal.clear() {
        eprintln!("clear terminal failed: {err}");
    }
    let _ = stdout.flush();
}
