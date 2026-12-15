#![cfg_attr(not(unix), allow(dead_code, unused_imports))]
//! Terminal UI that attaches to a session through the local goose leader.
//!
//! Unlike `goose session --resume`, which opens the session store directly in
//! this process, attach mode is a pure ACP client: it loads the session from
//! the leader, renders the replay and every live `session/update` broadcast for
//! that session, and forwards prompts and permission choices back to the
//! leader.  This lets a terminal and another ACP client (emagent, another
//! terminal session, ...) observe and continue the same live conversation.

use crate::session::program_status::{self, BlockedKind, ProgramStatus};
use agent_client_protocol::schema::v1::{
    CancelNotification, ContentBlock, InitializeRequest, ListSessionsRequest, LoadSessionRequest,
    PromptRequest, PromptResponse, RequestPermissionOutcome, RequestPermissionRequest,
    RequestPermissionResponse, SelectedPermissionOutcome, SessionId, SessionInfo,
    SessionNotification, SessionUpdate, ToolCallStatus,
};
use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::{Agent, Client, ConnectionTo};
use anyhow::{bail, Context, Result};
use std::collections::{HashMap, VecDeque};
use std::io::Write;
use std::path::PathBuf;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::sync::{mpsc, oneshot};
use tokio_util::compat::{TokioAsyncReadCompatExt as _, TokioAsyncWriteCompatExt as _};

/// Which connection/session an attach TUI should connect to.
#[derive(Debug, Clone)]
pub struct AttachRequest {
    pub session_id: Option<String>,
    pub session_name: Option<String>,
    pub socket: Option<PathBuf>,
}

enum UiEvent {
    Notification(SessionNotification),
    Permission {
        request: RequestPermissionRequest,
        reply: oneshot::Sender<RequestPermissionOutcome>,
    },
    PromptFinished(std::result::Result<PromptResponse, String>),
    Cancelled,
}

struct AttachState {
    local_prompt_active: bool,
    active_run: bool,
    was_running: bool,
    queued: VecDeque<String>,
}

impl AttachState {
    fn new() -> Self {
        Self {
            local_prompt_active: false,
            active_run: false,
            was_running: false,
            queued: VecDeque::new(),
        }
    }

    fn running(&self) -> bool {
        self.local_prompt_active || self.active_run
    }

    fn mark_working(&mut self, renderer: &mut AttachRenderer) {
        if !self.was_running {
            renderer.end_line();
            program_status::report(ProgramStatus::Working, None);
            self.was_running = true;
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ChunkKind {
    User,
    Agent,
    Thought,
}

struct AttachRenderer {
    kind: Option<ChunkKind>,
    at_line_start: bool,
    prompt_shown: bool,
    tool_titles: HashMap<String, String>,
}

impl AttachRenderer {
    fn new() -> Self {
        Self {
            kind: None,
            at_line_start: true,
            prompt_shown: false,
            tool_titles: HashMap::new(),
        }
    }

    fn end_line(&mut self) {
        if self.prompt_shown {
            println!();
            self.prompt_shown = false;
            self.at_line_start = true;
        }
        if !self.at_line_start {
            println!();
            self.at_line_start = true;
        }
        self.kind = None;
    }

    fn show_prompt(&mut self) {
        if self.prompt_shown {
            return;
        }
        if !self.at_line_start {
            println!();
            self.at_line_start = true;
        }
        print!("{}", console::style("› ").cyan());
        let _ = std::io::stdout().flush();
        self.prompt_shown = true;
        self.at_line_start = false;
        self.kind = None;
    }

    fn render_chunk(&mut self, kind: ChunkKind, content: &ContentBlock) {
        let Some(text) = content_text(content) else {
            return;
        };
        if text.is_empty() {
            return;
        }
        if self.kind != Some(kind) {
            self.end_line();
            let prefix = match kind {
                ChunkKind::User => console::style("You › ").cyan(),
                ChunkKind::Agent => console::style("Goose › ").green(),
                ChunkKind::Thought => console::style("thinking › ").dim(),
            };
            print!("{prefix}");
            let _ = std::io::stdout().flush();
            self.kind = Some(kind);
            self.at_line_start = false;
        } else if self.at_line_start {
            let prefix = match kind {
                ChunkKind::User => console::style("You › ").cyan(),
                ChunkKind::Agent => console::style("Goose › ").green(),
                ChunkKind::Thought => console::style("thinking › ").dim(),
            };
            print!("{prefix}");
            let _ = std::io::stdout().flush();
            self.at_line_start = false;
        }
        print!("{text}");
        let _ = std::io::stdout().flush();
        self.at_line_start = text.ends_with('\n');
    }

    fn render_tool_call(&mut self, id: &str, title: &str) {
        self.end_line();
        println!("{} {}", console::style("🔧").dim(), title);
        let _ = std::io::stdout().flush();
        self.tool_titles.insert(id.to_string(), title.to_string());
    }

    fn render_tool_status(&mut self, id: &str, title: Option<&str>, status: &ToolCallStatus) {
        match status {
            ToolCallStatus::Completed => {
                let title = title
                    .map(str::to_string)
                    .or_else(|| self.tool_titles.get(id).cloned())
                    .unwrap_or_else(|| id.to_string());
                self.end_line();
                println!("   {} {}", console::style("✓").green(), title);
            }
            ToolCallStatus::Failed => {
                let title = title
                    .map(str::to_string)
                    .or_else(|| self.tool_titles.get(id).cloned())
                    .unwrap_or_else(|| id.to_string());
                self.end_line();
                println!("   {} {}", console::style("✗").red(), title);
            }
            _ => {}
        }
        let _ = std::io::stdout().flush();
    }
}

/// Runs the attach TUI and returns when the user quits or stdin closes.
pub async fn run(request: AttachRequest) -> Result<()> {
    if request.session_id.is_none() && request.session_name.is_none() {
        bail!("--attach requires --session-id or --name to choose a session");
    }
    program_status::enable(true);
    #[cfg(not(unix))]
    let result = {
        let _ = request;
        bail!(
            "goose session --attach requires a Unix domain socket (not available on this platform)"
        )
    };
    #[cfg(unix)]
    let result = run_inner(request).await;
    match &result {
        Ok(()) => program_status::report(ProgramStatus::Clear, None),
        Err(_) => program_status::report(ProgramStatus::Error, None),
    }
    program_status::disable();
    result
}

#[cfg(unix)]
async fn run_inner(request: AttachRequest) -> Result<()> {
    let socket_path = request
        .socket
        .clone()
        .unwrap_or_else(goose::acp::leader::default_socket_path);
    let stream = goose::acp::leader::connect_or_start(&socket_path, Vec::new(), false, true)
        .await
        .context("connect to goose leader")?;
    let (read_half, write_half) = stream.into_split();
    let transport =
        agent_client_protocol::ByteStreams::new(write_half.compat_write(), read_half.compat());

    let (event_tx, event_rx) = mpsc::unbounded_channel::<UiEvent>();
    let (input_tx, input_rx) = mpsc::unbounded_channel::<Option<String>>();
    spawn_stdin_reader(input_tx);
    spawn_ctrl_c_listener(event_tx.clone());

    let notify_tx = event_tx.clone();
    let permission_tx = event_tx.clone();
    let result = Client
        .builder()
        .name("goose-attach")
        .on_receive_notification(
            async move |notification: SessionNotification, _cx| {
                let _ = notify_tx.send(UiEvent::Notification(notification));
                Ok(())
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .on_receive_request(
            async move |request: RequestPermissionRequest, responder, _cx| {
                let (reply, reply_rx) = oneshot::channel();
                if permission_tx
                    .send(UiEvent::Permission { request, reply })
                    .is_err()
                {
                    responder.respond(RequestPermissionResponse::new(
                        RequestPermissionOutcome::Cancelled,
                    ))?;
                    return Ok(());
                }
                let outcome = reply_rx
                    .await
                    .unwrap_or(RequestPermissionOutcome::Cancelled);
                responder.respond(RequestPermissionResponse::new(outcome))
            },
            agent_client_protocol::on_receive_request!(),
        )
        .connect_with(transport, async move |cx: ConnectionTo<Agent>| {
            run_attached_session(cx, request, event_rx, input_rx, event_tx)
                .await
                .map_err(|error| {
                    agent_client_protocol::Error::internal_error().data(error.to_string())
                })
        })
        .await;
    match result {
        Ok(()) => Ok(()),
        Err(error) => Err(anyhow::anyhow!("attached session ended: {error}")),
    }
}

async fn run_attached_session(
    cx: ConnectionTo<Agent>,
    request: AttachRequest,
    mut events: mpsc::UnboundedReceiver<UiEvent>,
    mut inputs: mpsc::UnboundedReceiver<Option<String>>,
    event_tx: mpsc::UnboundedSender<UiEvent>,
) -> Result<()> {
    cx.send_request(InitializeRequest::new(ProtocolVersion::LATEST))
        .block_task()
        .await
        .context("initialize ACP connection")?;
    let session = resolve_session(&cx, &request).await?;
    let session_id = session.session_id.clone();
    let cwd = session.cwd.clone();

    cx.send_request(LoadSessionRequest::new(session_id.clone(), cwd))
        .block_task()
        .await
        .context("load session")?;

    let mut renderer = AttachRenderer::new();
    let mut state = AttachState::new();
    println!(
        "{}",
        console::style(format!(
            "attached to {} ({}). Type a prompt, /quit to leave.",
            session_id.0,
            session.title.as_deref().unwrap_or("untitled session")
        ))
        .dim()
    );
    // Render anything already queued by the load replay before showing the
    // prompt.  Replay notifications normally arrive before the load response,
    // but yield once so their callbacks have a chance to enqueue them.
    tokio::task::yield_now().await;
    while let Ok(event) = events.try_recv() {
        if let UiEvent::Notification(notification) = event {
            render_notification(&notification.update, &mut renderer);
        }
    }
    if let Ok(info_response) = cx
        .send_request(goose::custom_requests::GetSessionInfoRequest {
            session_id: session_id.0.to_string(),
        })
        .block_task()
        .await
    {
        if active_run_id_from_meta(info_response.session.meta.as_ref()).is_some() {
            state.active_run = true;
            state.mark_working(&mut renderer);
        }
    }
    if !state.running() {
        program_status::report_idle();
    }
    renderer.show_prompt();

    loop {
        tokio::select! {
            event = events.recv() => {
                let Some(event) = event else { break; };
                match event {
                    UiEvent::Notification(notification) => {
                        let active = active_run_id_from_update(&notification.update);
                        render_notification(&notification.update, &mut renderer);
                        if let Some(active) = active {
                            if active {
                                state.active_run = true;
                                state.mark_working(&mut renderer);
                            } else {
                                state.active_run = false;
                            }
                            settle_if_idle(&cx, &session_id, &mut state, &mut renderer, &event_tx);
                        }
                    }
                    UiEvent::Permission { request, reply } => {
                        renderer.end_line();
                        if !state.running() {
                            state.active_run = true;
                            state.mark_working(&mut renderer);
                        }
                        let title = request
                            .tool_call
                            .fields
                            .title
                            .clone()
                            .unwrap_or_else(|| request.tool_call.tool_call_id.0.to_string());
                        program_status::report(ProgramStatus::Blocked(BlockedKind::Permission), Some(&title));
                        let outcome = ask_permission(&request, &mut inputs).await;
                        if state.running() {
                            program_status::report(ProgramStatus::Working, None);
                        } else {
                            program_status::report_idle();
                        }
                        let _ = reply.send(outcome);
                        if !state.running() {
                            renderer.show_prompt();
                        }
                    }
                    UiEvent::PromptFinished(result) => {
                        state.local_prompt_active = false;
                        if let Err(error) = result {
                            renderer.end_line();
                            eprintln!("turn failed: {error}");
                        }
                        settle_if_idle(&cx, &session_id, &mut state, &mut renderer, &event_tx);
                    }
                    UiEvent::Cancelled => {
                        if state.running() {
                            let _ = cx.send_notification(CancelNotification::new(session_id.clone()));
                            renderer.end_line();
                            println!("{}", console::style("cancelling…").dim());
                        } else {
                            renderer.end_line();
                            println!("{}", console::style("use /quit or Ctrl-D to exit").dim());
                        }
                    }
                }
                if !state.running() {
                    renderer.show_prompt();
                }
            }
            line = inputs.recv() => {
                let Some(Some(line)) = line else { break; };
                let line = line.trim();
                if line.is_empty() {
                    if !state.running() {
                        renderer.show_prompt();
                    }
                    continue;
                }
                if line == "/quit" || line == "/exit" {
                    break;
                }
                if line == "/help" {
                    if state.running() {
                        renderer.end_line();
                    }
                    println!("commands: <prompt>, /quit, /exit, /help. Ctrl-C cancels a running turn.");
                    if !state.running() {
                        renderer.show_prompt();
                    }
                    continue;
                }
                if state.running() {
                    state.queued.push_back(line.to_string());
                    continue;
                }
                start_prompt(
                    &cx,
                    &session_id,
                    line.to_string(),
                    &event_tx,
                    &mut state,
                    &mut renderer,
                );
            }
        }
    }
    renderer.end_line();
    Ok(())
}

async fn resolve_session(cx: &ConnectionTo<Agent>, request: &AttachRequest) -> Result<SessionInfo> {
    if let Some(id) = &request.session_id {
        if let Ok(response) = cx
            .send_request(goose::custom_requests::GetSessionInfoRequest {
                session_id: id.clone(),
            })
            .block_task()
            .await
        {
            if response.session.session_id.0.as_ref() == id.as_str() {
                return Ok(response.session);
            }
        }
    }

    let mut sessions = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let response = cx
            .send_request(ListSessionsRequest::new().cursor(cursor))
            .block_task()
            .await
            .context("list sessions from the leader")?;
        sessions.extend(response.sessions);
        match response.next_cursor {
            Some(next) if sessions.len() < 1000 => cursor = Some(next),
            _ => break,
        }
    }
    find_session(&sessions, request).cloned()
}

fn find_session<'a>(
    sessions: &'a [SessionInfo],
    request: &AttachRequest,
) -> Result<&'a SessionInfo> {
    if let Some(id) = &request.session_id {
        return sessions
            .iter()
            .find(|session| session.session_id.0.as_ref() == id.as_str())
            .with_context(|| format!("session not found on the leader: {id}"));
    }
    if let Some(name) = &request.session_name {
        return sessions
            .iter()
            .find(|session| session.title.as_deref() == Some(name.as_str()))
            .with_context(|| format!("no session titled {name:?} on the leader"));
    }
    bail!("--attach requires --session-id or --name")
}

fn start_prompt(
    cx: &ConnectionTo<Agent>,
    session_id: &SessionId,
    text: String,
    event_tx: &mpsc::UnboundedSender<UiEvent>,
    state: &mut AttachState,
    renderer: &mut AttachRenderer,
) {
    renderer.end_line();
    state.local_prompt_active = true;
    state.mark_working(renderer);
    let cx = cx.clone();
    let session_id = session_id.clone();
    let tx = event_tx.clone();
    tokio::spawn(async move {
        let result = cx
            .send_request(PromptRequest::new(
                session_id,
                vec![ContentBlock::Text(
                    agent_client_protocol::schema::v1::TextContent::new(text),
                )],
            ))
            .block_task()
            .await
            .map_err(|error| error.to_string());
        let _ = tx.send(UiEvent::PromptFinished(result));
    });
}

fn settle_if_idle(
    cx: &ConnectionTo<Agent>,
    session_id: &SessionId,
    state: &mut AttachState,
    renderer: &mut AttachRenderer,
    event_tx: &mpsc::UnboundedSender<UiEvent>,
) {
    if state.running() || !state.was_running {
        return;
    }
    state.was_running = false;
    renderer.end_line();
    program_status::report(ProgramStatus::Done, None);
    if let Some(next) = state.queued.pop_front() {
        start_prompt(cx, session_id, next, event_tx, state, renderer);
    } else {
        renderer.show_prompt();
    }
}

fn render_notification(update: &SessionUpdate, renderer: &mut AttachRenderer) {
    match update {
        SessionUpdate::UserMessageChunk(chunk) => {
            renderer.render_chunk(ChunkKind::User, &chunk.content)
        }
        SessionUpdate::AgentMessageChunk(chunk) => {
            renderer.render_chunk(ChunkKind::Agent, &chunk.content)
        }
        SessionUpdate::AgentThoughtChunk(chunk) => {
            renderer.render_chunk(ChunkKind::Thought, &chunk.content)
        }
        SessionUpdate::ToolCall(tool_call) => {
            renderer.render_tool_call(tool_call.tool_call_id.0.as_ref(), &tool_call.title);
        }
        SessionUpdate::ToolCallUpdate(update) => {
            if let Some(status) = &update.fields.status {
                renderer.render_tool_status(
                    update.tool_call_id.0.as_ref(),
                    update.fields.title.as_deref(),
                    status,
                );
            }
        }
        _ => {}
    }
}

fn active_run_id_from_update(update: &SessionUpdate) -> Option<bool> {
    match update {
        SessionUpdate::SessionInfoUpdate(info) => {
            Some(active_run_id_from_meta(info.meta.as_ref()).is_some())
        }
        _ => None,
    }
}

fn active_run_id_from_meta(
    meta: Option<&agent_client_protocol::schema::v1::Meta>,
) -> Option<String> {
    let meta = meta?;
    let goose = meta.get("goose")?;
    let value = goose.get("activeRunId")?;
    if value.is_null() {
        return None;
    }
    value.as_str().map(str::to_string)
}

fn content_text(content: &ContentBlock) -> Option<String> {
    match content {
        ContentBlock::Text(text) => Some(sanitize_terminal_text(&text.text)),
        ContentBlock::Image(_) => Some("[image]".to_string()),
        ContentBlock::ResourceLink(link) => Some(format!("[{}]({})", link.name, link.uri.as_str())),
        _ => None,
    }
}

fn sanitize_terminal_text(text: &str) -> String {
    text.chars()
        .filter(|c| *c == '\n' || *c == '\t' || !c.is_control())
        .collect()
}

fn spawn_stdin_reader(tx: mpsc::UnboundedSender<Option<String>>) {
    tokio::spawn(async move {
        let mut lines = BufReader::new(tokio::io::stdin()).lines();
        loop {
            match lines.next_line().await {
                Ok(Some(line)) => {
                    if tx.send(Some(line)).is_err() {
                        break;
                    }
                }
                _ => {
                    let _ = tx.send(None);
                    break;
                }
            }
        }
    });
}

fn spawn_ctrl_c_listener(tx: mpsc::UnboundedSender<UiEvent>) {
    tokio::spawn(async move {
        loop {
            if tokio::signal::ctrl_c().await.is_err() {
                break;
            }
            if tx.send(UiEvent::Cancelled).is_err() {
                break;
            }
        }
    });
}

async fn ask_permission(
    request: &RequestPermissionRequest,
    inputs: &mut mpsc::UnboundedReceiver<Option<String>>,
) -> RequestPermissionOutcome {
    let title = request
        .tool_call
        .fields
        .title
        .clone()
        .unwrap_or_else(|| request.tool_call.tool_call_id.0.to_string());
    eprintln!();
    eprintln!(
        "{} the agent requests permission for {}",
        console::style("⚠").yellow(),
        console::style(title).bold()
    );
    for (index, option) in request.options.iter().enumerate() {
        eprintln!("  {}) {}", index + 1, option.name);
    }
    eprint!("choose a number (anything else cancels): ");
    let _ = std::io::stderr().flush();
    let Some(Some(line)) = inputs.recv().await else {
        return RequestPermissionOutcome::Cancelled;
    };
    let Some(choice) = line.trim().parse::<usize>().ok() else {
        return RequestPermissionOutcome::Cancelled;
    };
    match choice
        .checked_sub(1)
        .and_then(|index| request.options.get(index))
    {
        Some(option) => RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new(
            option.option_id.clone(),
        )),
        None => RequestPermissionOutcome::Cancelled,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_session_by_id_and_title() {
        let sessions = vec![
            SessionInfo::new("20261215_23", "/tmp").title("first"),
            SessionInfo::new("20261215_24", "/Users/me/project").title("second"),
        ];
        let by_id = find_session(
            &sessions,
            &AttachRequest {
                session_id: Some("20261215_24".to_string()),
                session_name: None,
                socket: None,
            },
        )
        .unwrap();
        assert_eq!(by_id.session_id.0.as_ref(), "20261215_24");
        assert_eq!(by_id.cwd, PathBuf::from("/Users/me/project"));

        let by_name = find_session(
            &sessions,
            &AttachRequest {
                session_id: None,
                session_name: Some("first".to_string()),
                socket: None,
            },
        )
        .unwrap();
        assert_eq!(by_name.session_id.0.as_ref(), "20261215_23");
    }

    #[test]
    fn sanitizes_control_sequences_but_keeps_newlines_and_tabs() {
        assert_eq!(
            sanitize_terminal_text("hello\x1b]0;title\x07\n\tworld\r"),
            "hello]0;title\n\tworld"
        );
    }

    #[test]
    fn reads_active_run_id_from_session_info_meta() {
        let mut goose = serde_json::Map::new();
        goose.insert(
            "activeRunId".to_string(),
            serde_json::Value::String("run-1".to_string()),
        );
        let mut meta = serde_json::Map::new();
        meta.insert("goose".to_string(), serde_json::Value::Object(goose));
        assert_eq!(
            active_run_id_from_meta(Some(&meta)).as_deref(),
            Some("run-1")
        );

        let update = SessionUpdate::SessionInfoUpdate(
            agent_client_protocol::schema::v1::SessionInfoUpdate::new().meta(meta),
        );
        assert_eq!(active_run_id_from_update(&update), Some(true));

        let cleared = SessionUpdate::SessionInfoUpdate(
            agent_client_protocol::schema::v1::SessionInfoUpdate::new()
                .meta(serde_json::Map::new()),
        );
        assert_eq!(active_run_id_from_update(&cleared), Some(false));
    }
}
