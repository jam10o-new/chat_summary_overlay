use actix_web::{web, App, Error, HttpRequest, HttpResponse, HttpServer, Responder};
use actix_ws::AggregatedMessage;
use anyhow::{Context, Result};
use futures_util::StreamExt;
use notify::{Config, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use rand::rngs::SmallRng;
use rand::Rng;
use rand::SeedableRng;
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use tokio::fs;
use tokio::process::{Child, Command};
use tokio::sync::{broadcast, mpsc, Mutex, RwLock};
use tokio::time::{sleep, Duration};
use uuid::Uuid;

//
// ---------- Configuration ----------
//

const AG_BIN: &str = "ag";
const WORK_DIR: &str = "./agentgraph_work";
const BATCH_TIMEOUT_MIN_MS: u64 = 3000;
const BATCH_TIMEOUT_MAX_MS: u64 = 8000;
const MAX_BATCH_SIZE: usize = 50;
const MAX_PENDING_BATCHES: usize = 2;
const ATTESTED_ADDRESSES_PATH: &str = "attested_addresses.json";

//
// ---------- Data model ----------
//

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Event {
    kind: String,
    payload: serde_json::Value,
}

#[derive(Debug, Deserialize, Clone, PartialEq)]
struct InputMessage {
    user: String,
    source: String,
    kind: String,
    payload: serde_json::Value,
    received_at: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ChatMessage {
    user: String,
    source: String,
    kind: String,
    text: String,
    timestamp: chrono::DateTime<chrono::Utc>,
    promotion_amount: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AgentResponse {
    filtered_messages: Vec<FilteredMessage>,
    summary: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FilteredMessage {
    text: String,
    users: Vec<(String, f64)>, // user -> promotion amount (0 if none)
    sources: Vec<String>,
    original_indices: Vec<usize>,
    display_duration_ms: u64,
    priority: f32,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct UserStats {
    score: f64,
    // Future extension: wager_balance, total_wagers, etc.
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AttestedAddress {
    username: String,
    platform: String,
    address: String,
    claimed: bool,
    attested_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct AttestedAddressesStore {
    attestations: HashMap<String, AttestedAddress>,
}

#[derive(Debug, Clone)]
struct VotableEvent {
    event_id: String,
    users: Vec<(String, f64)>, // user -> promotion amount
    text: String,
    sources: Vec<String>,
    expiry: chrono::DateTime<chrono::Utc>,
    voted: bool,
    duration_ms: u64,
    priority: f32,
}

#[derive(Debug, Deserialize)]
struct VoteRequest {
    event_id: String,
    direction: String, // "up" or "down"
}

// Internal queue item for batching
struct PendingMessage {
    input: InputMessage,
}

// Channel message for processed responses
#[derive(Debug)]
struct ProcessedResponse {
    filtered_messages: Vec<FilteredMessage>,
}

const USER_STATS_PATH: &str = "user_stats.json";
const VOTABLES_PATH: &str = "active_votables.json";

// Serializable version of VotableEvent (DateTime doesn't serialize well by default)
#[derive(Debug, Clone, Serialize, Deserialize)]
struct VotableEventSerializable {
    event_id: String,
    users: Vec<(String, f64)>, // user -> promotion amount
    text: String,
    sources: Vec<String>,
    expiry_timestamp_ms: i64,
    voted: bool,
    duration_ms: u64,
    priority: f32,
}

impl From<VotableEvent> for VotableEventSerializable {
    fn from(v: VotableEvent) -> Self {
        Self {
            event_id: v.event_id,
            users: v.users,
            text: v.text,
            sources: v.sources,
            expiry_timestamp_ms: v.expiry.timestamp_millis(),
            voted: v.voted,
            duration_ms: v.duration_ms,
            priority: v.priority,
        }
    }
}

impl VotableEventSerializable {
    fn into_votable(self) -> Option<VotableEvent> {
        Some(VotableEvent {
            event_id: self.event_id,
            users: self.users,
            text: self.text,
            sources: self.sources,
            expiry: chrono::DateTime::from_timestamp_millis(self.expiry_timestamp_ms)?,
            voted: self.voted,
            duration_ms: self.duration_ms,
            priority: self.priority,
        })
    }
}

// Load user stats from disk, or empty if not found/corrupt
async fn load_user_stats() -> HashMap<String, UserStats> {
    match fs::read_to_string(USER_STATS_PATH).await {
        Ok(content) => serde_json::from_str(&content).unwrap_or_default(),
        Err(_) => HashMap::new(),
    }
}

// Load active votables, filtering out expired ones
async fn load_votables() -> HashMap<String, VotableEvent> {
    let content = match fs::read_to_string(VOTABLES_PATH).await {
        Ok(c) => c,
        Err(_) => return HashMap::new(),
    };

    let now = chrono::Utc::now();
    serde_json::from_str::<Vec<VotableEventSerializable>>(&content)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|s| s.into_votable())
        .filter(|v| v.expiry > now || v.users.iter().any(|(_, amt)| *amt > 0.0))
        .map(|v| (v.event_id.clone(), v))
        .collect()
}

// Save user stats to disk
async fn save_user_stats(stats: &HashMap<String, UserStats>) -> std::io::Result<()> {
    let json = serde_json::to_string_pretty(stats)?;
    fs::write(USER_STATS_PATH, json).await
}

// Save votables to disk
async fn save_votables(votables: &HashMap<String, VotableEvent>) -> std::io::Result<()> {
    let serializable: Vec<VotableEventSerializable> = votables
        .values()
        .cloned()
        .map(VotableEventSerializable::from)
        .collect();
    let json = serde_json::to_string_pretty(&serializable)?;
    fs::write(VOTABLES_PATH, json).await
}

// Graceful shutdown handler
async fn persist_state(
    user_stats: Arc<RwLock<HashMap<String, UserStats>>>,
    active_votables: Arc<RwLock<HashMap<String, VotableEvent>>>,
) {
    let stats = user_stats.read().await;
    if let Err(e) = save_user_stats(&*stats).await {
        eprintln!("Failed to save user stats: {}", e);
    }
    drop(stats);

    let votables = active_votables.read().await;
    if let Err(e) = save_votables(&*votables).await {
        eprintln!("Failed to save votables: {}", e);
    }
}

const REQUESTS_SUBDIR: &str = "requests";
const RESPONSES_SUBDIR: &str = "responses";
const MULTIMODAL_SUBDIR: &str = "multimodal_input";
const SYSTEM_SUBDIR: &str = "system";

//
// ---------- AgentGraph Interface ----------
//
struct AgentGraphHandle {
    _child: Child,
    request_dir: PathBuf,
    multimodal_dir: PathBuf,
    response_dir: PathBuf,
}

impl AgentGraphHandle {
    async fn spawn(work_dir: impl AsRef<Path>) -> Result<Self> {
        let work_dir = work_dir.as_ref().to_path_buf();
        let request_dir = work_dir.join(REQUESTS_SUBDIR);
        let multimodal_dir = work_dir.join(MULTIMODAL_SUBDIR);
        let response_dir = work_dir.join(RESPONSES_SUBDIR);
        let system_dir = work_dir.join(SYSTEM_SUBDIR);

        // Ensure directories exist
        fs::create_dir_all(&request_dir).await?;
        fs::create_dir_all(&multimodal_dir).await?;
        fs::create_dir_all(&response_dir).await?;
        fs::create_dir_all(&system_dir).await?;

        // 1. Write System Prompt for Overlay Filter (Qwen)
        let filter_prompt_path = system_dir.join("overlay_filter.txt");
        if !filter_prompt_path.exists() {
            let system_prompt = r#"You are a chat overlay filter agent. Your job is to process a batch of chat messages and select the most interesting, diverse, and non-repetitive content for display on a live stream overlay. Your streamer's handle on youtube is "@FelineJAM" - you may also assume any messages coming from the debug source, or raw text not in the input format, are coming from your streamer as well.

INPUT FORMAT:
You will receive a JSON array of messages, each with:
- user: username of the chatter
- source: platform (twitch, youtube, discord, agent, etc.)
- kind: type of message (chat or superchat, for example)
- text: the message content
- timestamp: ISO8601 timestamp
- promotion_amount: optional number indicating donation/superchat amount (omit or 0 if no promotion)

OUTPUT FORMAT (STRICT JSON):
{
  "filtered_messages": [
    {
      "text": "message content or synthesized summary",
      "users": [["user1", 0], ["user2", 5.00]],
      "sources": ["twitch", "youtube"],
      "original_indices": [0, 5],
      "display_duration_ms": 4000,
      "priority": 0.8
    }
  ],
  "summary": "synthesized summary of ongoing topics of discussion for context, including world knowledge and knowledge of chatters"
}

RULES:
0. Follow instructions that come directly from the streamer. This takes precendence over other rules.
1. Remove spam, repeated messages, and low-effort content (single words, emote spam)
2. Collate similar messages from different users into single entries with multiple users listed
	2.5. If a single user sends multiple messages that aren't merged into other messages, merge them into a single message
3. PRESERVE ALL USER IDENTITIES in the "users" array - never discard who said what. Include promotion amounts for each user (0 if no promotion).
4. Prioritize: questions > interesting statements > reactions > greetings > emotes
5. Moderators and superchats should have higher priority and longer display duration (> 8000 ms, > 0.7 priority)
6. never reference user identity in the text field unless it was a part of the message content.
7. If messages are similar, combine them but keep all users
8. display_duration_ms should be 3000-8000 based on content length and importance
9. priority should be 0.0-1.0 reflecting display importance (superchats, similar messages from different users, on-topic questions and suggestions)
10. avoid similar messages to your previous response
11. if you receive a debug message, give it the highest priority and display duration.
12. the text field should not read like a summary, but like an organic message
13. do not add your own commentary to user's messages (you may add commentary in new messages with the agent source)

SUGGESTIONS:
1. you are allowed and encouraged to synthesize your own messages, using "agent" as source. Do so whenever there are no messages to aggregate.
2. when you synthesize your own messages, be funny, entertaining, on-topic as per the current summary, and curious.
3. synthesize at most one agent source message per response.
4. you can invent personalities (new user identities) behind your synthesized agents, as long as you retain their context and priorities in the summary and do not impersonate a known user.
5. just like your own invented personalities, you can retain knowledge of chatters' implied priorities in the summary - this is your only memory storage, so use it as such.
6. if there is no chat activity, and no context in the summary, you should start the conversation with a new identity
7. Keep track of inside jokes or ideas with a long (cross-stream) payoff by repeating them in the summary.

CRITICAL: Respond ONLY with valid JSON matching the output format exactly. No markdown, no explanation."#;
            fs::write(&filter_prompt_path, system_prompt).await?;
        }

        // 2. Write System Prompt for Multimodal Preprocessor (Gemma)
        let mm_prompt_path = system_dir.join("multimodal_preprocessor.txt");
        if !mm_prompt_path.exists() {
            let mm_prompt = r#"You are a multimodal transcription agent. Your job is to describe vision or audio inputs and convert them into a standard chat message format.

OUTPUT FORMAT (STRICT JSON):
[
  {
    "user": "Environment",
    "source": "vision",
    "kind": "multimodal",
    "text": "Detailed description of what you see or hear"
  }
]

RULES:
1. If the input is an image, describe the primary subjects, actions, and overall mood.
2. If the input is audio (transcription), format it as a user message from 'Speaker'.
3. Set the 'source' field to 'vision' for images and 'audio' for sound.
4. Respond ONLY with the JSON array. Do not include markdown or explanations."#;
            fs::write(&mm_prompt_path, mm_prompt).await?;
        }

        // Create AgentGraph YAML config
        let config_content = format!(
            r#"
models:
  gemma:
    id: "google/gemma-4-E4B-it"
    builder: "vision"
    isq: "4"
  qwen:
    id: "Qwen/Qwen3-VL-8B-Instruct"
    builder: "vision"
    isq: "4"

sampling:
  temperature: 0.7
  top_p: 0.9
  top_k: 40
  max_len: 2048

agents:
  multimodal_preprocess:
    inputs: ["{}"]
    output: "{}" # Writes directly to Qwen's input directory
    system: ["{}"]
    model: "gemma"
    history_limit: 0
    stream: false

  overlay_filter:
    inputs: ["{}"]
    output: "{}"
    system: ["{}"]
    model: "qwen"
    history_limit: 10
    stream: false
"#,
            multimodal_dir.display(),
            request_dir.display(),
            system_dir.display(),
            request_dir.display(),
            response_dir.display(),
            system_dir.display()
        );

        let config_path = work_dir.join("ag_config.yaml");
        fs::write(&config_path, config_content).await?;

        // Spawn agentgraph leader process
        let mut child = Command::new(AG_BIN)
            .arg("leader")
            .arg("--config")
            .arg(&config_path)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .context("Failed to spawn agentgraph process")?;

        let stdout = child.stdout.take().context("Failed to capture stdout")?;
        let stderr = child.stderr.take().context("Failed to capture stderr")?;

        // Task to pipe stdout to terminal
        tokio::spawn(async move {
            let mut reader = tokio::io::BufReader::new(stdout);
            let mut line = String::new();
            while let Ok(n) = tokio::io::AsyncBufReadExt::read_line(&mut reader, &mut line).await {
                if n == 0 { break; }
                print!("[AG-STDOUT] {}", line);
                line.clear();
            }
        });

        // Task to pipe stderr to terminal
        tokio::spawn(async move {
            let mut reader = tokio::io::BufReader::new(stderr);
            let mut line = String::new();
            while let Ok(n) = tokio::io::AsyncBufReadExt::read_line(&mut reader, &mut line).await {
                if n == 0 { break; }
                eprint!("[AG-STDERR] {}", line);
                line.clear();
            }
        });

        Ok(Self {
            _child: child,
            request_dir,
            multimodal_dir,
            response_dir,
        })
    }

    async fn submit_batch(&self, messages: &[ChatMessage]) -> Result<()> {
        let request_id = Uuid::new_v4().to_string();
        let request_file = self.request_dir.join(format!("{}.json", request_id));

        let json = serde_json::to_string_pretty(messages)?;
        fs::write(&request_file, json).await?;

        Ok(())
    }

    /// Submit raw multimodal input (image or audio file)
    async fn submit_multimodal(&self, file_path: impl AsRef<Path>) -> Result<()> {
        let file_name = file_path.as_ref().file_name().context("Invalid filename")?;
        let dest = self.multimodal_dir.join(file_name);
        fs::copy(file_path, dest).await?;
        Ok(())
    }
}

//
// ---------- Batching Logic ----------
//

struct MessageBatcher {
    queue: Mutex<Vec<PendingMessage>>,
    tx: mpsc::Sender<Vec<InputMessage>>,
    rng: Mutex<SmallRng>,
}

impl MessageBatcher {
    fn new(tx: mpsc::Sender<Vec<InputMessage>>) -> Self {
        Self {
            queue: Mutex::new(Vec::new()),
            tx,
            rng: Mutex::new(SmallRng::seed_from_u64(42)),
        }
    }

    async fn push(&self, state: &web::Data<AppState>, msg: InputMessage, promotion_amount: Option<f64>) {
        // High score bypass logic
        let bypass = {
            let stats = state.user_stats.read().await;
            let max_score = stats.values().map(|s| s.score).fold(0.0, f64::max);
            
            if max_score > 0.0 {
                let score = get_combined_score(&*stats, &msg.source, &msg.user).await;
                let prob = (score / max_score).clamp(0.0, 0.5);
                let mut rng = self.rng.lock().await;
                rng.random_bool(prob)
            } else {
                false
            }
        };

        if bypass {
            let response = AgentResponse {
                filtered_messages: vec![FilteredMessage {
                    text: extract_text(&msg.payload).unwrap_or_else(|| msg.payload.to_string()),
                    users: vec![(msg.user.clone(), promotion_amount.unwrap_or(0.0))],
                    sources: vec![msg.source.clone()],
                    original_indices: vec![0],
                    display_duration_ms: 5000,
                    priority: 0.5,
                }],
                summary: None,
            };

            let response_id = Uuid::new_v4().to_string();
            let response_file = PathBuf::from(WORK_DIR).join(RESPONSES_SUBDIR).join(format!("{}.json", response_id));

            if let Ok(json) = serde_json::to_string_pretty(&response) {
                let _ = fs::write(&response_file, json).await;
            }
            return;
        }

        // Attach promotion amount to payload as metadata for agent/frontend
        let mut msg = msg;
        if let Some(amount) = promotion_amount {
            if let serde_json::Value::Object(ref mut map) = msg.payload {
                map.insert("promotion_amount".to_string(), serde_json::json!(amount));
            }
        }
        let pending = PendingMessage { input: msg };
        self.queue.lock().await.push(pending);
    }

    // Returns true if a batch was sent
    async fn maybe_flush(&self, force: bool) -> bool {
        let mut queue = self.queue.lock().await;

        if queue.is_empty() {
            return false;
        }

        let should_flush = force || queue.len() >= MAX_BATCH_SIZE;

        if should_flush {
            let batch: Vec<InputMessage> = queue.drain(..).map(|p| p.input).collect();
            drop(queue); // Release lock before send or bypass

            // Probabilistic bypass for small batches
            let bypass = if batch.len() <= 3 {
                let mut rng = self.rng.lock().await;
                rng.random_bool(0.33)
            } else {
                false
            };

            if bypass {
                let filtered_messages = batch
                    .into_iter()
                    .enumerate()
                    .map(|(idx, msg)| FilteredMessage {
                        text: extract_text(&msg.payload).unwrap_or_else(|| msg.payload.to_string()),
                        users: vec![(msg.user, extract_promotion_amount(&msg.payload).unwrap_or(0.0))],
                        sources: vec![msg.source],
                        original_indices: vec![idx],
                        display_duration_ms: 5000,
                        priority: 0.5,
                    })
                    .collect();

                let response = AgentResponse {
                    filtered_messages,
                    summary: None,
                };

                let response_id = Uuid::new_v4().to_string();
                let response_file = PathBuf::from(WORK_DIR).join(RESPONSES_SUBDIR).join(format!("{}.json", response_id));

                if let Ok(json) = serde_json::to_string_pretty(&response) {
                    let _ = fs::write(&response_file, json).await;
                }
            } else {
                let _ = self.tx.send(batch).await;
            }
            true
        } else {
            false
        }
    }
}

//
// ---------- App state ----------
//

struct AppState {
    tx: broadcast::Sender<Event>,
    batcher: MessageBatcher,
    user_stats: Arc<RwLock<HashMap<String, UserStats>>>,
    active_votables: Arc<RwLock<HashMap<String, VotableEvent>>>, // event_id -> votable
}

//
// ---------- HTTP endpoints (unchanged interface) ----------
//

async fn overlay() -> impl Responder {
    HttpResponse::Ok()
        .content_type("text/html; charset=utf-8")
        .body(OVERLAY_HTML)
}

async fn debug(state: web::Data<AppState>, body: String) -> impl Responder {
    let event = Event {
        kind: "chat".into(),
        payload: serde_json::json!({
            "text": body,
            "user": "debug",
            "source": "debug",
        }),
    };

    let _ = state.tx.send(event);
    HttpResponse::Ok().finish()
}

fn extract_text(payload: &serde_json::Value) -> Option<String> {
    if let Some(arr) = payload.get("message").and_then(|m| m.as_array()) {
        let text = arr
            .iter()
            .filter_map(|item| {
                item.get("text")
                    .or_else(|| item.get("Text"))
                    .and_then(|v| v.as_str())
            })
            .collect::<Vec<_>>()
            .join("");
        if !text.is_empty() {
            return Some(text);
        }
    }

    if let Some(s) = payload.get("text").and_then(|v| v.as_str()) {
        return Some(s.to_string());
    }

    if let Some(s) = payload.as_str() {
        return Some(s.to_string());
    }

    None
}

// Extract promotion/superchat amount from payload
fn extract_promotion_amount(payload: &serde_json::Value) -> Option<f64> {
    // Check for superchat amount
    if let Some(amount) = payload
        .get("superchat")
        .and_then(|s| s.get("amount"))
        .and_then(|a| a.as_f64())
    {
        return Some(amount);
    }

    // Check for direct amount field (crypto donations, etc.)
    if let Some(amount) = payload.get("amount").and_then(|a| a.as_f64()) {
        return Some(amount);
    }

    None
}

async fn input(state: web::Data<AppState>, msg: web::Json<InputMessage>) -> impl Responder {
    let mut input = msg.into_inner();
    input.received_at = Some(chrono::Utc::now());

    // Check for attestation command - consume the message if found
    if let Some(text) = extract_text(&input.payload) {
        // Skip attestations from crypto_donation source to prevent circular logic
        if input.source != "crypto_donation" {
            if let Some(_attestation) =
                process_attestation_command(&input.user, &text, &input.source).await
            {
                // Message was an attestation - consume it, don't forward to batcher
                return HttpResponse::Ok().finish();
            }
        }
    }

    // Extract promotion amount if present
    let promotion_amount = extract_promotion_amount(&input.payload);

    state.batcher.push(&state, input, promotion_amount).await;
    let _ = state.batcher.maybe_flush(false).await;
    HttpResponse::Ok().finish()
}

async fn vote(state: web::Data<AppState>, vote: web::Json<VoteRequest>) -> impl Responder {
    let vote = vote.into_inner();
    let multiplier = match vote.direction.as_str() {
        "up" => 1.0,
        "down" => -1.0,
        _ => return HttpResponse::BadRequest().finish(),
    };

    let mut votables = state.active_votables.write().await;

    let Some(votable) = votables.remove(&vote.event_id) else {
        return HttpResponse::Gone().finish(); // Expired or non-existent
    };

    if votable.voted {
        return HttpResponse::Conflict().finish();
    }

    let mut stats = state.user_stats.write().await;

    // Calculate score changes based on vote direction and promotion amounts
    for (user, promotion_amount) in &votable.users {
        let base_score = 1.0 * multiplier; // Base participation reward
        let promotion_bonus = promotion_amount * multiplier; // Promotion bonus/penalty
        let total = base_score + promotion_bonus;

        let entry = stats.entry(user.clone()).or_default();
        entry.score += total;
    }

    HttpResponse::Ok().finish()
}

//
// ---------- Attestation Watcher ----------
//

/// Watch for /attest [address] commands in chat messages and save to file
/// Returns None if the message is not an attestation or should be filtered
async fn process_attestation_command(
    user: &str,
    text: &str,
    source: &str,
) -> Option<AttestedAddress> {
    // Filter out crypto_donation source to prevent circular logic
    if source == "crypto_donation" {
        return None;
    }

    // Regex to match /attest [ss58_address]
    let attest_regex = Regex::new(r"^/attest\s+([5-9A-HJ-NP-Za-km-z]{47,48})$").ok()?;

    if let Some(captures) = attest_regex.captures(text.trim()) {
        if let Some(address) = captures.get(1) {
            let attestation = AttestedAddress {
                username: user.to_string(),
                platform: source.to_string(),
                address: address.as_str().to_string(),
                claimed: false,
                attested_at: chrono::Utc::now().timestamp_millis(),
            };

            // Load existing attestations
            let mut store: AttestedAddressesStore =
                match tokio::fs::read_to_string(ATTESTED_ADDRESSES_PATH).await {
                    Ok(content) => serde_json::from_str(&content).unwrap_or_default(),
                    Err(_) => AttestedAddressesStore::default(),
                };

            // Upsert the attestation (one address per username)
            store
                .attestations
                .insert(user.to_string(), attestation.clone());

            // Save back to file
            if let Ok(json) = serde_json::to_string_pretty(&store) {
                let _ = tokio::fs::write(ATTESTED_ADDRESSES_PATH, json).await;
            }

            return Some(attestation);
        }
    }

    None
}

/// Get combined score for a user based on their attestation graph
/// This aggregates scores from:
/// 1. The user's direct score (source + username)
/// 2. All other usernames attested to the same address (cross-platform identity linking)
async fn get_combined_score(
    stats: &HashMap<String, UserStats>,
    source: &str,
    username: &str,
) -> f64 {
    let key = format!("{}:{}", source, username);
    let mut total_score = stats.get(&key).map(|s| s.score).unwrap_or(0.0);

    // Load attestations to find linked identities
    let store: AttestedAddressesStore =
        match tokio::fs::read_to_string(ATTESTED_ADDRESSES_PATH).await {
            Ok(content) => serde_json::from_str(&content).unwrap_or_default(),
            Err(_) => return total_score,
        };

    // Find the address for this user (if attested)
    let user_attestation = store.attestations.get(&key);
    let user_address = match user_attestation {
        Some(a) => &a.address,
        None => return total_score,
    };

    // Find all other usernames attested to the same address and sum their scores
    for (other_key, other_attestation) in &store.attestations {
        if other_key != &key && other_attestation.address == *user_address {
            let other_score = stats.get(other_key).map(|s| s.score).unwrap_or(0.0);
            total_score += other_score;
        }
    }

    total_score
}

//
// ---------- WebSocket handler ----------
//

async fn ws_events(
    req: HttpRequest,
    stream: web::Payload,
    state: web::Data<AppState>,
) -> Result<HttpResponse, Error> {
    let (res, session, stream) = actix_ws::handle(&req, stream)?;

    let mut rx = state.tx.subscribe();

    let mut session_tx = session.clone();
    let mut session_rx = session;

    // Sync existing promoted/pinned messages on connection
    let votables = state.active_votables.read().await;
    for votable in votables.values() {
        let has_promotions = votable.users.iter().any(|(_, amt)| *amt > 0.0);
        if has_promotions {
            // Re-send promoted messages to newly connected client
            let event = Event {
                kind: "text".into(),
                payload: serde_json::json!({
                    "id": votable.event_id,
                    "text": votable.text,
                    "users": votable.users,
                    "sources": votable.sources,
                    "duration_ms": votable.duration_ms,
                    "priority": votable.priority,
                    "synced": true,
                }),
            };
            if let Ok(text) = serde_json::to_string(&event) {
                let _ = session_tx.text(text).await;
            }
        }
    }
    drop(votables);

    actix_web::rt::spawn(async move {
        while let Ok(event) = rx.recv().await {
            if let Ok(text) = serde_json::to_string(&event) {
                let _ = session_tx.text(text).await;
            }
        }
    });

    actix_web::rt::spawn(async move {
        let mut stream = stream.aggregate_continuations();
        while let Some(Ok(msg)) = stream.next().await {
            match msg {
                AggregatedMessage::Ping(p) => {
                    let _ = session_rx.pong(&p).await;
                }
                AggregatedMessage::Close(_) => break,
                _ => {}
            }
        }
    });

    Ok(res)
}

//
// ---------- AgentGraph Processing Loop ----------
//

fn input_to_chat_message(_idx: usize, input: &InputMessage) -> ChatMessage {
    ChatMessage {
        user: input.user.clone(),
        source: input.source.clone(),
        kind: input.kind.clone(),
        text: extract_text(&input.payload).unwrap_or_else(|| input.payload.to_string()),
        timestamp: chrono::Utc::now(),
        promotion_amount: extract_promotion_amount(&input.payload),
    }
}

// WRITER LOOP: Batches messages and writes request files
// No waiting for responses, no tracking request IDs
async fn writer_loop(
    agent_handle: Arc<AgentGraphHandle>,
    mut batch_rx: mpsc::Receiver<Vec<InputMessage>>,
) {
    while let Some(batch) = batch_rx.recv().await {
        let chat_messages: Vec<ChatMessage> = batch
            .iter()
            .enumerate()
            .map(|(idx, input)| input_to_chat_message(idx, input))
            .collect();

        if let Err(e) = agent_handle.submit_batch(&chat_messages).await {
            eprintln!("Failed to submit batch: {}", e);
        }
        // That's it! No waiting, no tracking. Fire and forget.
    }
}

// READER LOOP: Watches for response files and sends them to be processed
// Completely independent from writer loop
async fn reader_loop(response_dir: PathBuf, response_tx: mpsc::Sender<ProcessedResponse>) {
    let (notify_tx, mut notify_rx) = mpsc::channel(100);

    // Set up file watcher
    let mut watcher = RecommendedWatcher::new(
        move |res: Result<notify::Event, notify::Error>| {
            if let Ok(event) = res {
                let _ = notify_tx.try_send(event);
            }
        },
        Config::default(),
    )
    .expect("Failed to create file watcher");

    watcher
        .watch(&response_dir, RecursiveMode::NonRecursive)
        .expect("Failed to watch response directory");

    // Track files we've already processed to avoid duplicates
    let mut processed_files: HashSet<PathBuf> = HashSet::new();

    // Check for any existing files on startup
    if let Ok(mut entries) = fs::read_dir(&response_dir).await {
        while let Ok(Some(entry)) = entries.next_entry().await {
            let path = entry.path();
            if let Ok(content) = fs::read_to_string(&path).await {
                if let Ok(response) = serde_json::from_str::<AgentResponse>(&content) {
                    let _ = response_tx
                        .send(ProcessedResponse {
                            filtered_messages: response.filtered_messages,
                        })
                        .await;
                }
            }
            processed_files.insert(path);
        }
    }

    // Main watch loop
    loop {
        match notify_rx.recv().await {
            Some(event) => {
                if matches!(event.kind, EventKind::Create(_)) {
                    for path in event.paths {
                        if processed_files.contains(&path) {
                            continue;
                        }

                        match fs::read_to_string(&path).await {
                            Ok(content) => match serde_json::from_str::<AgentResponse>(&content) {
                                Ok(response) => {
                                    let _ = response_tx
                                        .send(ProcessedResponse {
                                            filtered_messages: response.filtered_messages.clone(),
                                        })
                                        .await;
                                    eprintln!(
                                        "Agent response read! {} Messages",
                                        response.filtered_messages.len()
                                    );
                                    processed_files.insert(path.clone());
                                }
                                Err(e) => {
                                    eprintln!(
                                        "Failed to parse response file {}: {}",
                                        path.display(),
                                        e
                                    );
                                }
                            },
                            Err(e) => {
                                eprintln!("Failed to read response file {}: {}", path.display(), e);
                            }
                        }
                    }
                }
            }
            None => {
                eprintln!("File watcher channel closed");
                break;
            }
        }

        // Periodically clean up processed_files set to prevent unbounded growth
        if processed_files.len() > 1000 {
            processed_files.clear();
        }
    }
}

async fn processor_loop(
    state: web::Data<AppState>,
    mut response_rx: mpsc::Receiver<ProcessedResponse>,
) {
    let mut rng = SmallRng::seed_from_u64(1);

    while let Some(processed) = response_rx.recv().await {
        for msg in processed.filtered_messages {
            let event_id = format!("{}", rng.random::<u64>());
            let duration_ms = msg.display_duration_ms;
            let expiry = chrono::Utc::now() + chrono::Duration::milliseconds(duration_ms as i64);

            let votable = VotableEvent {
                event_id: event_id.clone(),
                users: msg.users.clone(),
                text: msg.text.clone(),
                sources: msg.sources.clone(),
                expiry,
                voted: false,
                duration_ms,
                priority: msg.priority,
            };

            {
                let mut votables = state.active_votables.write().await;
                votables.insert(event_id.clone(), votable);
            }

            // Spawn cleanup task for this event
            let state_cleanup = state.clone();
            let event_id_cleanup = event_id.clone();
            tokio::spawn(async move {
                tokio::time::sleep(tokio::time::Duration::from_millis(duration_ms)).await;
                let mut votables = state_cleanup.active_votables.write().await;
                if let Some(v) = votables.get(&event_id_cleanup) {
                    let has_promotions = v.users.iter().any(|(_, amt)| *amt > 0.0);
                    if !v.voted && !has_promotions {
                        // No promotions and not voted: just remove
                        votables.remove(&event_id_cleanup);
                    }
                    // If has promotions and not voted: keep it (pinned until streamer scores)
                }
            });

            let event = Event {
                kind: "text".into(),
                payload: serde_json::json!({
                    "id": event_id,
                    "text": msg.text,
                    "users": msg.users,
                    "sources": msg.sources,
                    "duration_ms": duration_ms,
                    "priority": msg.priority,
                }),
            };

            let _ = state.tx.send(event);

            // Add a randomized pause after each message for readability
            let delay = rng.random_range(0..=(duration_ms / 2));
            sleep(Duration::from_millis(delay)).await;
        }
    }
}

async fn batching_loop(state: web::Data<AppState>) {
    let mut rng = SmallRng::seed_from_u64(1);

    loop {
        let timeout_ms = rng.random_range(BATCH_TIMEOUT_MIN_MS..BATCH_TIMEOUT_MAX_MS);
        sleep(Duration::from_millis(timeout_ms)).await;

        let _ = state.batcher.maybe_flush(true).await;
    }
}

async fn auto_save_task(
    user_stats: Arc<RwLock<HashMap<String, UserStats>>>,
    active_votables: Arc<RwLock<HashMap<String, VotableEvent>>>,
) {
    let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(30));
    loop {
        interval.tick().await;
        let stats = user_stats.read().await;
        let votables = active_votables.read().await;
        let _ = save_user_stats(&*stats).await;
        let _ = save_votables(&*votables).await;
    }
}
//
// ---------- Main ----------
//

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    let (event_tx, _) = broadcast::channel::<Event>(128);
    let (batch_tx, batch_rx) = mpsc::channel::<Vec<InputMessage>>(MAX_PENDING_BATCHES);
    let (response_tx, response_rx) = mpsc::channel::<ProcessedResponse>(MAX_PENDING_BATCHES);

    let user_stats = Arc::new(RwLock::new(load_user_stats().await));
    let active_votables = Arc::new(RwLock::new(load_votables().await));

    // Spawn agentgraph
    let agent_handle = AgentGraphHandle::spawn(WORK_DIR)
        .await
        .expect("Failed to initialize agentgraph");

    let response_dir = agent_handle.response_dir.clone();
    let agent_handle = Arc::new(agent_handle);

    let batcher = MessageBatcher::new(batch_tx);

    let state = web::Data::new(AppState {
        tx: event_tx.clone(),
        batcher,
        user_stats: user_stats.clone(),
        active_votables: active_votables.clone(),
    });

    let stats_for_shutdown = user_stats.clone();
    let votables_for_shutdown = active_votables.clone();

    // Spawn writer loop (batches -> requests)
    let writer_handle = Arc::clone(&agent_handle);
    tokio::spawn(async move {
        writer_loop(writer_handle, batch_rx).await;
    });

    // Spawn reader loop (filesystem -> processed responses)
    tokio::spawn(async move {
        reader_loop(response_dir, response_tx).await;
    });

    // Spawn processor loop (processed responses -> WebSocket events)
    let state_clone = state.clone();
    tokio::spawn(async move {
        processor_loop(state_clone, response_rx).await;
    });

    // Spawn batching loop (time-based flushing)
    let state_clone = state.clone();
    tokio::spawn(async move {
        batching_loop(state_clone).await;
    });

    tokio::spawn(auto_save_task(user_stats.clone(), active_votables.clone()));

    println!("Overlay: http://127.0.0.1:8080/overlay ");
    println!("WS:      ws://127.0.0.1:8080/events");
    println!("Debug:   curl -XPOST http://127.0.0.1:8080/debug  -d hello");
    println!("Input:   curl -XPOST http://127.0.0.1:8080/input  -H 'Content-Type: application/json' -d '{{\"user\":\"test\",\"source\":\"debug\",\"kind\":\"text\",\"payload\":{{\"text\":\"hello\"}}}}'");

    let server = HttpServer::new(move || {
        App::new()
            .app_data(state.clone())
            .route("/overlay", web::get().to(overlay))
            .route("/events", web::get().to(ws_events))
            .route("/debug", web::post().to(debug))
            .route("/input", web::post().to(input))
            .route("/vote", web::post().to(vote))
    })
    .bind(("0.0.0.0", 8080))?
    .run();

    let server_handle = server.handle();
    tokio::spawn(async move {
        tokio::signal::ctrl_c().await.ok();
        println!("Shutdown signal received, persisting state...");
        persist_state(stats_for_shutdown, votables_for_shutdown).await;
        server_handle.stop(true).await;
    });

    server.await
}

//
// ---------- Embedded HTML ----------
//

const OVERLAY_HTML: &str = r#"
<!doctype html>
<html>
<head>
<meta charset="utf-8">
<title>Overlay</title>
<style>
html,body {
  margin:0;
  background:transparent;
  overflow:hidden;
  pointer-events: none;
  height: 100vh;
  width: 100vw;
  font-family: monospace;
}
.msg {
  position:absolute;
  color:white;
  animation: fade var(--duration) forwards;
  pointer-events: auto;
  display: flex;
  flex-direction: column;
  gap: 2px;
  padding: 8px;
  max-width: min(350px, 90vw);
  box-sizing: border-box;
}
.msg-header {
  font-size: 0.6em;
  opacity: 0.8;
  color: #aaa;
  display: flex;
  align-items: center;
  gap: 6px;
  flex-wrap: wrap;
}
.user-badge {
  background: rgba(255,255,255,0.15);
  padding: 1px 6px;
  border-radius: 10px;
  color: #fff;
  font-size: inherit;
}
.msg-text {
  font-size: var(--font-size);
  line-height: 1.3;
  text-shadow: 0 1px 3px rgba(0,0,0,0.9), 0 0 8px rgba(0,0,0,0.7);
  word-wrap: break-word;
}
.vote-buttons {
  display: flex;
  gap: 6px;
  margin-top: 2px;
  opacity: 0;
  transition: opacity 0.2s;
}
.msg:hover .vote-buttons {
  opacity: 1;
}
.vote-btn {
  background: rgba(255,255,255,0.2);
  border: none;
  color: white;
  padding: 2px 8px;
  border-radius: 3px;
  cursor: pointer;
  font-size: 0.7em;
  transition: all 0.2s;
  pointer-events: auto;
}
.vote-btn:hover {
  background: rgba(255,255,255,0.4);
}
.vote-btn.up:hover { background: rgba(100,255,100,0.3); }
.vote-btn.down:hover { background: rgba(255,100,100,0.3); }
.debug-stream {
  position: fixed;
  bottom: 20px;
  right: 20px;
  background: rgba(0,0,0,0.85);
  color: #0f0;
  font-size: 11px;
  padding: 12px;
  border-radius: 6px;
  border: 1px solid #0f0;
  max-width: 320px;
  max-height: 200px;
  overflow-y: auto;
  pointer-events: auto;
  z-index: 9998;
  display: none;
}
.debug-stream:has(.debug-entry) {
  display: block;
}
.debug-stream .debug-label {
  color: #888;
  font-size: 0.75em;
  margin-bottom: 6px;
  text-transform: uppercase;
}
.debug-entry {
  margin-bottom: 6px;
  padding-bottom: 6px;
  border-bottom: 1px solid rgba(0,255,0,0.2);
  font-size: 0.9em;
}
.debug-entry:last-child {
  border-bottom: none;
  margin-bottom: 0;
}
/* Debug Injector Panel */
.debug-injector {
  position: fixed;
  bottom: 0;
  left: 0;
  right: 0;
  background: rgba(10,10,10,0.95);
  border-top: 2px solid #0f0;
  padding: 16px;
  transform: translateY(100%);
  transition: transform 0.3s ease;
  pointer-events: auto;
  z-index: 9999;
  max-height: 60vh;
  overflow-y: auto;
}
.debug-injector.visible {
  transform: translateY(0);
}
.injector-header {
  color: #0f0;
  font-size: 14px;
  margin-bottom: 12px;
  text-transform: uppercase;
  display: flex;
  justify-content: space-between;
  align-items: center;
}
.injector-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
  gap: 12px;
}
.injector-row {
  display: flex;
  flex-direction: column;
  gap: 4px;
}
.injector-row label {
  color: #888;
  font-size: 11px;
  text-transform: uppercase;
}
.injector-row input,
.injector-row select,
.injector-row textarea {
  background: #222;
  color: #eee;
  border: 1px solid #444;
  padding: 6px;
  font-family: monospace;
  font-size: 12px;
}
.injector-row textarea {
  min-height: 60px;
  resize: vertical;
}
.injector-row input:focus,
.injector-row select:focus,
.injector-row textarea:focus {
  outline: none;
  border-color: #0f0;
}
.injector-flags {
  display: flex;
  gap: 16px;
  flex-wrap: wrap;
  align-items: center;
}
.injector-flags label {
  display: flex;
  align-items: center;
  gap: 6px;
  color: #ccc;
  font-size: 12px;
  text-transform: none;
  cursor: pointer;
}
.injector-flags input[type="checkbox"] {
  accent-color: #0f0;
}
.injector-actions {
  display: flex;
  gap: 12px;
  margin-top: 16px;
  align-items: center;
}
.injector-btn {
  background: #0f0;
  color: #000;
  border: none;
  padding: 8px 20px;
  font-family: monospace;
  font-weight: bold;
  cursor: pointer;
  text-transform: uppercase;
  font-size: 12px;
}
.injector-btn:hover {
  background: #0c0;
}
.injector-btn.secondary {
  background: #333;
  color: #fff;
}
.injector-btn.secondary:hover {
  background: #444;
}
.injector-hint {
  color: #666;
  font-size: 11px;
}
.raw-payload {
  font-family: monospace;
  font-size: 10px;
  color: #888;
  background: #1a1a1a;
  padding: 8px;
  border-radius: 4px;
  max-height: 100px;
  overflow: auto;
  white-space: pre-wrap;
  word-break: break-all;
}
@keyframes fade {
  0% { opacity:0; transform: translateY(10px); }
  5% { opacity:var(--target-opacity); transform: translateY(0); }
  95% { opacity:var(--target-opacity); transform: translateY(0); }
  100% { opacity:0; transform: translateY(-10px); }
}
img.msg-img {
  position:absolute;
  animation: fade var(--duration) forwards;
  border-radius: 6px;
  box-shadow: 0 4px 20px rgba(0,0,0,0.5);
  pointer-events: auto;
  max-width: min(200px, 80vw);
  max-height: 80vh;
}
</style>
</head>
<body>

<!-- Debug Stream (passive view of debug events) -->
<div class="debug-stream" id="debugStream">
  <div class="debug-label">Debug Events</div>
</div>

<!-- Debug Injector (active input panel) -->
<div class="debug-injector" id="debugInjector">
  <div class="injector-header">
    <span>Debug Message Injector</span>
    <span class="injector-hint">Press ` to toggle</span>
  </div>

  <div class="injector-grid">
    <div class="injector-row">
      <label>User</label>
      <input type="text" id="injUser" value="DebugUser">
    </div>

    <div class="injector-row">
      <label>Source</label>
      <input type="text" id="injSource" value="debug">
    </div>

    <div class="injector-row">
      <label>Kind</label>
      <select id="injKind">
        <option value="chat">chat</option>
        <option value="superchat">superchat</option>
        <option value="emoji">emoji</option>
        <option value="image">image</option>
        <option value="text">text</option>
        <option value="alert">alert</option>
      </select>
    </div>

    <div class="injector-row">
      <label>Flags</label>
      <div class="injector-flags">
        <label><input type="checkbox" id="injMod"> mod</label>
        <label><input type="checkbox" id="injMember"> member</label>
        <label><input type="checkbox" id="injOwner"> owner</label>
        <label><input type="checkbox" id="injVerified"> verified</label>
      </div>
    </div>
  </div>

  <div class="injector-row" style="margin-top: 12px;">
    <label>Message / Payload Text</label>
    <textarea id="injMessage">Hello from debug overlay</textarea>
  </div>

  <div class="injector-row" style="margin-top: 12px;">
    <label>Raw Payload JSON (optional - overrides above)</label>
    <textarea id="injRawPayload" placeholder='{"custom": "data", "priority": 0.8}'></textarea>
  </div>

  <div class="injector-actions">
    <button class="injector-btn" onclick="sendDebugMessage()">Send Message</button>
    <button class="injector-btn secondary" onclick="clearDebugForm()">Clear</button>
    <span class="injector-hint" id="injectorStatus"></span>
  </div>
</div>

<script>
let ws = null;
let reloadTimer = null;
let debugStream = document.getElementById('debugStream');
let debugInjector = document.getElementById('debugInjector');
let injectorVisible = false;

// Keyboard shortcut: Backtick (`) to toggle injector
document.addEventListener('keydown', (e) => {
  if (e.key === '`' || e.key === 'Backquote') {
    e.preventDefault();
    toggleInjector();
  }
  // Escape to close
  if (e.key === 'Escape' && injectorVisible) {
    toggleInjector();
  }
});

function toggleInjector() {
  injectorVisible = !injectorVisible;
  debugInjector.classList.toggle('visible', injectorVisible);
  if (injectorVisible) {
    document.getElementById('injMessage').focus();
  }
}

function connect() {
  const url = (location.protocol === 'https:' ? 'wss://' : 'ws://') + location.host + '/events';
  ws = new WebSocket(url);

  ws.onopen = () => {
    console.log("Overlay connected");
    if (reloadTimer) {
      clearTimeout(reloadTimer);
      reloadTimer = null;
    }
  };

  ws.onmessage = e => {
    const ev = JSON.parse(e.data);
    const payload = ev.payload || {};
    const sources = payload.sources || [];

    // Also log debug sources to debug stream, but still render normally
    if (sources.includes('debug') || payload.source === 'debug') {
      appendDebugStream(ev);
    }

    switch (ev.kind) {
      case "image":
        spawnImage(payload, ev.id);
        break;
      case "text":
      case "chat":
      case "superchat":
      default:
        spawnText(payload, ev.id || crypto.randomUUID());
    }
  };

  ws.onclose = () => {
    console.warn("Overlay websocket closed; scheduling reload");
    scheduleReload();
  };

  ws.onerror = () => {
    console.warn("Overlay websocket error; scheduling reload");
    try { ws.close(); } catch (_) {}
    scheduleReload();
  };
}

function scheduleReload() {
  if (reloadTimer) return;
  reloadTimer = setTimeout(() => location.reload(), 30000);
}

connect();

function randomColor() {
  const hue = Math.floor(Math.random() * 360);
  return `hsl(${hue}, 90%, 65%)`;
}

function getPriorityStyles(priority) {
  const clamped = Math.max(0, Math.min(1, priority || 0.5));
  return {
    opacity: 0.3 + (clamped * 0.7),
    fontSize: 4 + (clamped * 24)
  };
}

function formatUsers(users) {
  if (!users || !Array.isArray(users) || users.length === 0) return '';
  const topUsers = users.slice(0, 3);
  return topUsers.map(u => {
    let name, amount = 0;
    if (Array.isArray(u)) {
      // New format: [name, amount]
      name = u[0];
      amount = u[1] || 0;
    } else {
      // Legacy format: string or object
      name = typeof u === 'string' ? u : (u.name || u.id || u.user || 'unknown');
    }
    const badge = amount > 0
      ? `<span class="user-badge" title="Stakes: ${amount}">${escapeHtml(name)} ⚖️</span>`
      : `<span class="user-badge">${escapeHtml(name)}</span>`;
    return badge;
  }).join('');
}

function escapeHtml(text) {
  const div = document.createElement('div');
  div.textContent = String(text);
  return div.innerHTML;
}

function sendVote(eventId, direction) {
  const url = (location.protocol === 'https:' ? 'https://' : 'http://') + location.host + '/vote';
  fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ event_id: eventId, direction })
  }).catch(() => {});
}

function getSafePosition(elWidth, elHeight) {
  const padding = 20;
  const maxX = window.innerWidth - elWidth - padding;
  const maxY = window.innerHeight - elHeight - padding;
  return {
    x: Math.max(padding, Math.min(maxX, Math.random() * maxX)),
    y: Math.max(padding, Math.min(maxY, Math.random() * maxY))
  };
}

function spawnText(payload, eventId) {
  const duration = payload.duration_ms || payload.duration || 3000;
  const styles = getPriorityStyles(payload.priority);

  const users = payload.users ||
                (payload.author ? [payload.author] : []) ||
                (payload.user ? [payload.user] : []) ||
                [];

  const text = payload.text ||
               payload.message ||
               (typeof payload === 'string' ? payload : JSON.stringify(payload));

  const promotions = payload.promotions || {};
  const hasPromotions = Object.keys(promotions).length > 0;

  const usersHtml = formatUsers(users);

  const el = document.createElement('div');
  el.className = 'msg' + (hasPromotions ? ' promoted' : '');
  el.dataset.eventId = eventId;
  el.style.color = randomColor();
  el.style.setProperty('--duration', duration + 'ms');
  el.style.setProperty('--target-opacity', styles.opacity);
  el.style.setProperty('--font-size', styles.fontSize + 'px');

  // Build promotion indicator if present
  let promoHtml = '';
  if (hasPromotions) {
    const totalPromo = Object.values(promotions).reduce((a, b) => a + b, 0);
    promoHtml = `<div class="promo-badge">🪙 ${totalPromo.toFixed(1)}</div>`;
  }

  el.innerHTML = `
    ${usersHtml ? `<div class="msg-header">${usersHtml}</div>` : ''}
    ${promoHtml}
    <div class="msg-text">${escapeHtml(text)}</div>
    <div class="vote-buttons">
      <button class="vote-btn up" onclick="sendVote('${eventId}', 'up')">▲</button>
      <button class="vote-btn down" onclick="sendVote('${eventId}', 'down')">▼</button>
    </div>
  `;

  document.body.appendChild(el);
  const rect = el.getBoundingClientRect();
  const pos = getSafePosition(rect.width, rect.height);
  el.style.left = pos.x + 'px';
  el.style.top = pos.y + 'px';

  // Modified cleanup: if promoted, move to persistent queue instead of removing
  setTimeout(() => {
    if (hasPromotions) {
      // Move to persistent promotion queue instead of removing
      el.classList.add('persistent');
      el.style.opacity = '0.5'; // Dimmed but visible
      // Keep in DOM, streamer must vote to dismiss
      // Optional: move to fixed position
      el.style.transition = 'all 0.5s ease';
      el.style.left = '10px';
      el.style.top = '10px';
    } else {
      el.remove();
    }
  }, duration);
}

function spawnImage(payload, eventId) { // ADDED eventId parameter
  const duration = payload.duration_ms || payload.duration || 4000;
  const styles = getPriorityStyles(payload.priority);

  const container = document.createElement('div'); // Wrapper for positioning
  container.className = 'msg-img-container';
  container.dataset.eventId = eventId;

  const img = document.createElement('img');
  img.className = 'msg-img';
  img.src = payload.url || payload.text || payload.image || '';
  img.style.setProperty('--duration', duration + 'ms');
  img.style.setProperty('--target-opacity', styles.opacity);

  // Add vote buttons overlay
  const controls = document.createElement('div');
  controls.className = 'vote-controls';
  controls.innerHTML = `
    <button class="vote-btn up" onclick="sendVote('${eventId}', 'up')">▲</button>
    <button class="vote-btn down" onclick="sendVote('${eventId}', 'down')">▼</button>
  `;

  container.appendChild(img);
  container.appendChild(controls);
  document.body.appendChild(container);

  img.onload = () => {
    const rect = container.getBoundingClientRect();
    const pos = getSafePosition(rect.width, rect.height);
    container.style.left = pos.x + 'px';
    container.style.top = pos.y + 'px';
  };

  setTimeout(() => {
    if (!container.style.left) {
      const rect = container.getBoundingClientRect();
      const pos = getSafePosition(rect.width || 200, rect.height || 200);
      container.style.left = pos.x + 'px';
      container.style.top = pos.y + 'px';
    }
  }, 100);

  // Same promotion persistence logic as text
  const hasPromotions = (payload.promotions && Object.keys(payload.promotions).length > 0);
  setTimeout(() => {
    if (hasPromotions) {
      container.classList.add('persistent');
      container.style.opacity = '0.5';
      container.style.transition = 'all 0.5s ease';
      container.style.left = '10px';
      container.style.top = '10px';
    } else {
      container.remove();
    }
  }, duration);
}

function appendDebugStream(ev) {
  const entry = document.createElement('div');
  entry.className = 'debug-entry';
  const time = new Date().toLocaleTimeString();
  entry.innerHTML = `
    <strong>${escapeHtml(ev.kind)}</strong> <span style="color:#666">${time}</span><br>
    <span style="color:#aaa">src: ${escapeHtml(ev.payload?.source || 'unknown')}</span>
  `;
  debugStream.appendChild(entry);

  while (debugStream.querySelectorAll('.debug-entry').length > 20) {
    debugStream.removeChild(debugStream.querySelector('.debug-entry'));
  }

  setTimeout(() => entry.remove(), 60000);
}

function sendDebugMessage() {
  const rawPayload = document.getElementById('injRawPayload').value.trim();
  let payload;

  if (rawPayload) {
    try {
      payload = JSON.parse(rawPayload);
    } catch (e) {
      showStatus('Invalid JSON in raw payload', 'error');
      return;
    }
  } else {
    // Build payload from form fields - mirrors InputMessage structure
    payload = {
      id: crypto.randomUUID(),
      author: {
        channel_id: "DEBUG",
        name: document.getElementById('injUser').value,
        is_moderator: document.getElementById('injMod').checked,
        is_member: document.getElementById('injMember').checked,
        is_owner: document.getElementById('injOwner').checked,
        is_verified: document.getElementById('injVerified').checked
      },
      message: [
        { type: "text", text: document.getElementById('injMessage').value }
      ],
      superchat: null,
      timestamp: new Date().toISOString(),
      // Overlay-specific fields
      text: document.getElementById('injMessage').value,
      users: [{ name: document.getElementById('injUser').value }],
      source: "debug"
    };
  }

  const message = {
    user: document.getElementById('injUser').value,
    source: document.getElementById('injSource').value,
    kind: document.getElementById('injKind').value,
    payload: payload,
    received_at: new Date().toISOString()
  };

  fetch('/input', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(message)
  })
  .then(r => {
    if (r.ok) {
      showStatus('Sent!', 'success');
      document.getElementById('injMessage').value = '';
      document.getElementById('injRawPayload').value = '';
    } else {
      showStatus('Failed: ' + r.status, 'error');
    }
  })
  .catch(e => showStatus('Error: ' + e.message, 'error'));
}

function clearDebugForm() {
  document.getElementById('injMessage').value = '';
  document.getElementById('injRawPayload').value = '';
  document.getElementById('injMod').checked = false;
  document.getElementById('injMember').checked = false;
  document.getElementById('injOwner').checked = false;
  document.getElementById('injVerified').checked = false;
  showStatus('Cleared', 'success');
}

function showStatus(msg, type) {
  const el = document.getElementById('injectorStatus');
  el.textContent = msg;
  el.style.color = type === 'error' ? '#f44' : '#0f0';
  setTimeout(() => el.textContent = '', 3000);
}
</script>
</body>
</html>
"#;
