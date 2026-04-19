use actix_web::{web, App, HttpServer, HttpResponse, Responder};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use uuid::Uuid;
use subxt::{OnlineClient, PolkadotConfig};
use sp_core::{sr25519, Pair, crypto::Ss58Codec, DeriveJunction, blake2_256};
use std::env;
use std::path::PathBuf;

// ==========================
// Configuration
// ==========================

const INPUT_ENDPOINT: &str = "http://127.0.0.1:8080/input";
const POLKADOT_RPC_URL: &str = "wss://rpc.polkadot.io:443";
const ATTESTED_ADDRESSES_PATH: &str = "attested_addresses.json";
const DONATION_LEDGER_PATH: &str = "donation_ledger.json";
const SWEEP_OUTPUT_DIR: &str = "./sweep_output";
const STREAMER_CONFIG_PATH: &str = "streamer_config.json";
const USER_STATS_PATH: &str = "user_stats.json";

// ==========================
// Data structures
// ==========================

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StreamerConfig {
    payout_address: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RootKeypair {
    seed: String,
    address: String,
    generated_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct UserStats {
    score: f64,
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

#[derive(Debug, Clone, Copy, PartialEq)]
enum DonationType {
    Streamer,
    CommunityPot,
}

#[derive(Clone)]
struct DonationSession {
    session_id: String,
    user_message: String,
    donation_type: DonationType,
    derived_address: String,
    amount: Option<f64>,
    confirmed: bool,
    tx_hash: Option<String>,
}

/// Tracks a single donation session with its derived addresses and amounts
#[derive(Debug, Clone, Serialize, Deserialize)]
struct DonationRecord {
    session_id: String,
    streamer_address: String,
    community_pot_address: String,
    donation_type: String, // "streamer" or "community_pot"
    amount: f64,           // Total donation amount
    streamer_amount: f64,  // Amount credited to streamer
    pot_amount: f64,       // Amount credited to community pot (virtual)
    confirmed: bool,
    swept: bool,           // Whether this donation has been included in a sweep
    timestamp: i64,
    message: String,
}

/// The donation ledger tracks all donations and their sweep status
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct DonationLedger {
    donations: Vec<DonationRecord>,
    community_pot_accumulated: f64, // Virtual pot total
    last_pot_reset: i64,
}

#[derive(Clone)]
struct AppStateInner {
    sessions: HashMap<String, DonationSession>,
    main_address: String,
    main_pair: sr25519::Pair,
    ledger: DonationLedger,
    attested_addresses: AttestedAddressesStore,
    streamer_config: StreamerConfig,
}

struct AppState {
    inner: Arc<RwLock<AppStateInner>>,
}

// ==========================
// Input API schema
// ==========================

#[derive(Debug, Serialize)]
struct InputMessage {
    user: String,
    source: String,
    kind: String,
    payload: serde_json::Value,
}

// ==========================
// Request/Response types
// ==========================

#[derive(Debug, Deserialize)]
struct CreateDonationRequest {
    message: String,
    donation_type: String,
}

#[derive(Debug, Serialize)]
struct CreateDonationResponse {
    session_id: String,
    streamer_address: String,
    community_pot_address: String,
}

#[derive(Debug, Serialize)]
struct DonationStatus {
    session_id: String,
    state: String,
    amount: Option<f64>,
    donation_type: String,
}

#[derive(Debug, Serialize)]
struct CommunityPotStatus {
    pot_accumulated: f64,
    total_streamer_donations: f64,
    total_pot_donations: f64,
    last_reset_timestamp: i64,
    unswept_streamer_balance: f64,
}

#[derive(Debug, Deserialize)]
struct AttestUsernameRequest {
    username: String,
    platform: String,
    address: String,
    signature: Option<String>,
    message_to_sign: Option<String>,
}

#[derive(Debug, Serialize)]
struct AttestUsernameResponse {
    success: bool,
    message: String,
    attestation: Option<AttestedAddress>,
}

#[derive(Debug, Serialize)]
struct UsernameListResponse {
    usernames: Vec<AttestedAddress>,
}

#[derive(Debug, Deserialize)]
struct PromoteWithScoreRequest {
    username: String,
    signature: String,
    message: String,
}

#[derive(Debug, Serialize)]
struct PromoteWithScoreResponse {
    success: bool,
    message: String,
    score_consumed: Option<f64>,
}

// ==========================
// Sweep file structures
// ==========================

/// Output format for sweep files - consumed by external secure tool
#[derive(Debug, Clone, Serialize, Deserialize)]
struct SweepFile {
    version: String,
    generated_at: i64,
    sweep_type: String, // "streamer" or "community_pot"
    total_amount: f64,
    inputs: Vec<SweepInput>,
    destinations: Vec<SweepDestination>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SweepDestination {
    address: String,
    amount: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SweepInput {
    session_id: String,
    source_address: String,
    derivation_path: String, // For reproducibility
    amount: f64,
    message: String,
}

#[derive(Debug, Serialize)]
struct SweepResponse {
    success: bool,
    message: String,
    sweep_file: Option<String>,
    total_amount: f64,
    input_count: usize,
    destination_count: usize,
}

// ==========================
// Polkadot helpers
// ==========================

fn derive_donation_address(main_pair: &sr25519::Pair, session_id: &str, donation_type: DonationType) -> sr25519::Pair {
    let seed = blake2_256(format!("{}:{}", session_id, match donation_type {
        DonationType::Streamer => "streamer",
        DonationType::CommunityPot => "community_pot",
    }).as_bytes());

    let junction = DeriveJunction::soft(&seed);
    main_pair.derive(std::iter::once(junction), None)
        .map(|(pair, _)| pair)
        .unwrap_or_else(|_| main_pair.clone())
}

fn get_ss58_address(pair: &sr25519::Pair) -> String {
    pair.public().to_ss58check()
}

fn verify_signature(address: &str, message: &str, signature: &str) -> bool {
    let public_key = match sp_core::crypto::Ss58Codec::from_ss58check(address) {
        Ok(pk) => pk,
        Err(_) => return false,
    };

    let sig_bytes = match hex::decode(signature.trim_start_matches("0x")) {
        Ok(b) => b,
        Err(_) => return false,
    };

    if sig_bytes.len() != 64 {
        return false;
    }

    let sig = sr25519::Signature::from_raw(sig_bytes.try_into().unwrap());
    
    // Use the Pair trait's verify method
    sr25519::Pair::verify(&sig, message.as_bytes(), &public_key)
}

async fn load_attested_addresses() -> AttestedAddressesStore {
    match tokio::fs::read_to_string(ATTESTED_ADDRESSES_PATH).await {
        Ok(content) => serde_json::from_str(&content).unwrap_or_default(),
        Err(_) => AttestedAddressesStore::default(),
    }
}

async fn save_attested_addresses(store: &AttestedAddressesStore) -> std::io::Result<()> {
    let json = serde_json::to_string_pretty(store)?;
    tokio::fs::write(ATTESTED_ADDRESSES_PATH, json).await
}

async fn load_donation_ledger() -> DonationLedger {
    match tokio::fs::read_to_string(DONATION_LEDGER_PATH).await {
        Ok(content) => serde_json::from_str(&content).unwrap_or_default(),
        Err(_) => DonationLedger::default(),
    }
}

async fn save_donation_ledger(ledger: &DonationLedger) -> std::io::Result<()> {
    let json = serde_json::to_string_pretty(ledger)?;
    tokio::fs::write(DONATION_LEDGER_PATH, json).await
}

async fn load_streamer_config() -> StreamerConfig {
    match tokio::fs::read_to_string(STREAMER_CONFIG_PATH).await {
        Ok(content) => serde_json::from_str(&content).unwrap_or(StreamerConfig {
            payout_address: "5GrwvaEF5zXb26Fz9rcQpDWS57CtERHpNehXCPcNoHGKutQY".to_string(), // Default to Alice for demo
        }),
        Err(_) => StreamerConfig {
            payout_address: "5GrwvaEF5zXb26Fz9rcQpDWS57CtERHpNehXCPcNoHGKutQY".to_string(),
        },
    }
}

async fn load_user_stats() -> HashMap<String, UserStats> {
    match tokio::fs::read_to_string(USER_STATS_PATH).await {
        Ok(content) => serde_json::from_str(&content).unwrap_or_default(),
        Err(_) => HashMap::new(),
    }
}

async fn watch_transactions_scaffold(
    _api: OnlineClient<PolkadotConfig>,
    _state: Arc<RwLock<AppStateInner>>,
) -> anyhow::Result<()> {
    loop {
        tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
    }
}

// ==========================
// Sweep file generation
// ==========================

/// Generate sweep file for streamer donations
/// Marks included donations as swept in the ledger
async fn generate_streamer_sweep(
    ledger: &mut DonationLedger,
    destination_address: &str,
    target_amount: Option<f64>,
) -> Result<SweepFile, String> {
    let now = chrono::Utc::now().timestamp_millis();
    
    // Find unswept streamer donations
    let mut unswept: Vec<&mut DonationRecord> = ledger.donations
        .iter_mut()
        .filter(|d| d.donation_type == "streamer" && !d.swept && d.confirmed)
        .collect();

    if unswept.is_empty() {
        return Err("No unswept streamer donations found".to_string());
    }

    // Sort by timestamp (oldest first)
    unswept.sort_by(|a, b| a.timestamp.cmp(&b.timestamp));

    // Select donations to sweep
    let mut inputs = Vec::new();
    let mut total = 0.0;
    let mut remaining_needed = target_amount;

    for record in unswept {
        // If we have a target amount and we've reached it, stop
        if let Some(target) = remaining_needed {
            if total >= target {
                break;
            }
            // Check if adding this would exceed target (allow small overage for "change")
            if total + record.streamer_amount > target * 1.01 {
                // Skip this one - we're close enough
                continue;
            }
        }

        inputs.push(SweepInput {
            session_id: record.session_id.clone(),
            source_address: record.streamer_address.clone(),
            derivation_path: format!("m/44'/354'/0'/0'/{}", record.session_id),
            amount: record.streamer_amount,
            message: record.message.clone(),
        });

        total += record.streamer_amount;
        record.swept = true; // Mark as swept

        if let Some(target) = remaining_needed {
            remaining_needed = Some(target - record.streamer_amount);
        }
    }

    if inputs.is_empty() {
        return Err("No donations selected for sweep".to_string());
    }

    let sweep_file = SweepFile {
        version: "1.0".to_string(),
        generated_at: now,
        sweep_type: "streamer".to_string(),
        total_amount: total,
        inputs,
        destinations: vec![SweepDestination {
            address: destination_address.to_string(),
            amount: total,
        }],
    };

    Ok(sweep_file)
}

/// Generate sweep file for community pot donations
async fn generate_pot_sweep(
    ledger: &mut DonationLedger,
    attestations: &AttestedAddressesStore,
    target_amount: Option<f64>,
) -> Result<SweepFile, String> {
    let now = chrono::Utc::now().timestamp_millis();
    let stats = load_user_stats().await;
    
    // 1. Calculate pro-rata distribution basis
    let mut address_scores: HashMap<String, f64> = HashMap::new();
    for (username, user_stat) in &stats {
        if user_stat.score > 0.0 {
            if let Some(attestation) = attestations.attestations.get(username) {
                *address_scores.entry(attestation.address.clone()).or_insert(0.0) += user_stat.score;
            }
        }
    }

    let total_positive_score: f64 = address_scores.values().sum();
    if total_positive_score <= 0.0 {
        return Err("No positive scores found for community pot distribution".to_string());
    }

    // 2. Select donations to sweep
    let mut unswept: Vec<&mut DonationRecord> = ledger.donations
        .iter_mut()
        .filter(|d| !d.swept && d.confirmed && d.pot_amount > 0.0)
        .collect();

    if unswept.is_empty() {
        return Err("No unswept community pot donations found".to_string());
    }

    unswept.sort_by(|a, b| a.timestamp.cmp(&b.timestamp));

    let mut inputs = Vec::new();
    let mut total_to_sweep = 0.0;

    for record in unswept {
        if let Some(target) = target_amount {
            if total_to_sweep >= target {
                break;
            }
            if total_to_sweep + record.pot_amount > target * 1.01 {
                continue;
            }
        }

        inputs.push(SweepInput {
            session_id: record.session_id.clone(),
            source_address: record.community_pot_address.clone(),
            derivation_path: format!("m/44'/354'/0'/1'/{}", record.session_id),
            amount: record.pot_amount,
            message: record.message.clone(),
        });

        total_to_sweep += record.pot_amount;
        record.swept = true;

        if let Some(target) = target_amount {
            if total_to_sweep >= target {
                break;
            }
        }
    }

    if inputs.is_empty() {
        return Err("No donations selected for sweep".to_string());
    }

    // 3. Create destinations based on pro-rata scores
    let mut destinations = Vec::new();
    for (address, score) in address_scores {
        let share = score / total_positive_score;
        let amount = share * total_to_sweep;
        if amount > 0.0001 { // Minimum payout threshold
            destinations.push(SweepDestination {
                address,
                amount,
            });
        }
    }

    // Adjust total if rounding caused issues (simplified)
    let actual_payout_total: f64 = destinations.iter().map(|d| d.amount).sum();
    
    let sweep_file = SweepFile {
        version: "1.0".to_string(),
        generated_at: now,
        sweep_type: "community_pot".to_string(),
        total_amount: actual_payout_total,
        inputs,
        destinations,
    };

    Ok(sweep_file)
}


async fn write_sweep_file(sweep: &SweepFile) -> std::io::Result<PathBuf> {
    // Ensure output directory exists
    tokio::fs::create_dir_all(SWEEP_OUTPUT_DIR).await?;

    let timestamp = chrono::Utc::now().format("%Y%m%d_%H%M%S");
    let filename = format!("sweep_{}_{}.json", sweep.sweep_type, timestamp);
    let path = PathBuf::from(SWEEP_OUTPUT_DIR).join(&filename);

    let json = serde_json::to_string_pretty(sweep)?;
    tokio::fs::write(&path, json).await?;

    Ok(path)
}

// ==========================
// HTTP handlers
// ==========================

async fn donation_page(state: web::Data<AppState>) -> impl Responder {
    let inner = state.inner.read().await;
    let unswept_streamer: f64 = inner.ledger.donations
        .iter()
        .filter(|d| d.donation_type == "streamer" && !d.swept && d.confirmed)
        .map(|d| d.streamer_amount)
        .sum();

    let pot_status = CommunityPotStatus {
        pot_accumulated: inner.ledger.community_pot_accumulated,
        total_streamer_donations: inner.ledger.donations
            .iter()
            .filter(|d| d.donation_type == "streamer")
            .map(|d| d.amount)
            .sum(),
        total_pot_donations: inner.ledger.donations
            .iter()
            .map(|d| d.pot_amount)
            .sum(),
        last_reset_timestamp: inner.ledger.last_pot_reset,
        unswept_streamer_balance: unswept_streamer,
    };
    drop(inner);

    let html = format!(r#"
<!DOCTYPE html>
<html>
<head>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>Crypto Donation</title>
    <style>
        * {{ box-sizing: border-box; }}
        body {{
            font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
            background: linear-gradient(135deg, #1a1a2e 0%, #16213e 100%);
            min-height: 100vh;
            display: flex;
            flex-direction: column;
            align-items: center;
            padding: 20px;
            color: #fff;
        }}
        .container {{
            background: rgba(255,255,255,0.1);
            backdrop-filter: blur(10px);
            border-radius: 16px;
            padding: 40px;
            max-width: 700px;
            width: 100%;
            box-shadow: 0 8px 32px rgba(0,0,0,0.3);
            margin-bottom: 20px;
        }}
        h1 {{ margin: 0 0 10px; font-size: 24px; text-align: center; }}
        .subtitle {{ color: #aaa; font-size: 14px; text-align: center; margin-bottom: 30px; }}
        .form-group {{ margin-bottom: 20px; }}
        label {{ display: block; margin-bottom: 8px; font-size: 14px; color: #ccc; }}
        textarea, input, select {{
            width: 100%; padding: 12px;
            border: 2px solid rgba(255,255,255,0.2);
            border-radius: 8px;
            background: rgba(0,0,0,0.3);
            color: #fff; font-size: 16px;
            transition: border-color 0.3s;
        }}
        textarea:focus, input:focus, select:focus {{ outline: none; border-color: #4CAF50; }}
        .address-box {{
            background: rgba(0,0,0,0.4);
            border: 1px solid rgba(255,255,255,0.2);
            border-radius: 8px;
            padding: 12px;
            font-family: monospace; font-size: 12px;
            word-break: break-all; color: #4CAF50;
            margin-top: 8px;
        }}
        .status {{
            text-align: center; padding: 16px;
            border-radius: 8px; margin-top: 20px;
            font-weight: 500;
        }}
        .status.waiting {{ background: rgba(255,193,7,0.2); color: #ffc107; }}
        .status.confirmed {{ background: rgba(76,175,80,0.2); color: #4caf50; }}
        .hidden {{ display: none; }}
        .copy-btn {{
            background: rgba(255,255,255,0.2); border: none;
            color: #fff; padding: 4px 8px; border-radius: 4px;
            cursor: pointer; font-size: 11px; margin-top: 4px;
        }}
        .pot-display {{
            background: linear-gradient(135deg, rgba(76,175,80,0.2), rgba(33,150,243,0.2));
            border: 2px solid rgba(76,175,80,0.5);
            border-radius: 12px;
            padding: 20px;
            text-align: center;
            margin-bottom: 20px;
        }}
        .pot-amount {{
            font-size: 32px;
            font-weight: bold;
            color: #4caf50;
            margin: 10px 0;
        }}
        .donation-type-selector {{
            display: flex;
            gap: 16px;
            margin: 20px 0;
        }}
        .donation-type-option {{
            flex: 1;
            background: rgba(255,255,255,0.1);
            border: 2px solid rgba(255,255,255,0.2);
            border-radius: 12px;
            padding: 20px;
            text-align: center;
            cursor: pointer;
            transition: all 0.3s;
        }}
        .donation-type-option.selected {{
            background: rgba(76,175,80,0.3);
            border-color: #4caf50;
        }}
        .warning-box {{
            background: rgba(255, 152, 0, 0.1);
            border: 1px solid #ff9800;
            color: #ff9800;
            padding: 12px;
            border-radius: 8px;
            font-size: 13px;
            margin-bottom: 20px;
            text-align: center;
        }}
        .attest-section {{
            margin-top: 30px;
            padding-top: 20px;
            border-top: 1px solid rgba(255,255,255,0.2);
        }}
        .btn {{
            background: #4CAF50;
            color: white;
            border: none;
            padding: 12px 24px;
            border-radius: 8px;
            cursor: pointer;
            font-size: 14px;
            width: 100%;
            margin-top: 10px;
        }}
    </style>
</head>
<body>
    <div class="container">
        <h1>💎 Crypto Donation</h1>
        <p class="subtitle">Support the streamer or the community!</p>

        <div class="warning-box">
            ⚠️ <b>IMPORTANT:</b> Donation addresses are session-based. 
            Do <b>NOT</b> save or reuse this address for future streams.
        </div>

        <div class="pot-display">
            <div>🍲 Community Pot</div>
            <div class="pot-amount" id="potAmount">{pot_accumulated:.4} DOT</div>
            <div style="font-size: 12px; color: #aaa;">
                Streamer donations: {total_streamer:.4} | Pot donations: {total_pot:.4}
            </div>
        </div>

        <div class="form-group">
            <label for="message">Your Message</label>
            <textarea id="message" placeholder="Type your message..." maxlength="200"></textarea>
        </div>

        <label>Choose Donation Type:</label>
        <div class="donation-type-selector">
            <div class="donation-type-option" id="streamerOption" onclick="selectDonationType('streamer')">
                <h3>🎯 Support Streamer</h3>
                <p>30% to Community Pot</p>
            </div>
            <div class="donation-type-option" id="potOption" onclick="selectDonationType('community_pot')">
                <h3>🍲 Community Pot</h3>
                <p>90% to Community Pot</p>
            </div>
        </div>

        <div id="addressSection" class="hidden">
            <label>Send to this address:</label>
            <div class="address-box" id="address"></div>
            <button class="copy-btn" onclick="copyAddress()">📋 Copy</button>
        </div>
        <div id="status" class="status waiting hidden"></div>
    </div>

    <div class="container attest-section">
        <h2>🔐 Attest Username</h2>
        <div class="form-group">
            <label for="attestUsername">Username</label>
            <input type="text" id="attestUsername" list="usernameList">
            <datalist id="usernameList"></datalist>
        </div>
        <div class="form-group">
            <label for="attestAddress">Address</label>
            <input type="text" id="attestAddress">
        </div>
        <div class="form-group hidden" id="signatureSection">
            <label>Signature</label>
            <textarea id="signature" rows="2"></textarea>
            <div id="messageToSign" style="font-size: 11px; color: #aaa; margin-top: 8px; font-family: monospace;"></div>
        </div>
        <button class="btn" onclick="submitAttestation()">Submit</button>
        <div id="attestStatus" style="margin-top: 12px; text-align: center;"></div>
    </div>

    <script>
        let sessionId = null, selectedDonationType = null;
        const statusEl = document.getElementById('status');
        const addressSection = document.getElementById('addressSection');
        const addressEl = document.getElementById('address');
        const messageEl = document.getElementById('message');

        loadPotStatus();
        setInterval(loadPotStatus, 5000);
        loadUsernames();

        async function loadPotStatus() {{
            try {{
                const res = await fetch('/community_pot_status');
                const data = await res.json();
                document.getElementById('potAmount').textContent = data.pot_accumulated.toFixed(4) + ' DOT';
            }} catch (e) {{}}
        }}

        async function loadUsernames() {{
            try {{
                const res = await fetch('/attested_usernames');
                const data = await res.json();
                document.getElementById('usernameList').innerHTML = data.usernames.map(u => 
                    '<option value="' + u.username + '" data-address="' + u.address + '">'
                ).join('');
            }} catch (e) {{}}
        }}

        messageEl.addEventListener('input', () => {{
            clearTimeout(submitTimeout);
            submitTimeout = setTimeout(createDonation, 500);
        }});

        function selectDonationType(type) {{
            selectedDonationType = type;
            document.getElementById('streamerOption').classList.toggle('selected', type === 'streamer');
            document.getElementById('potOption').classList.toggle('selected', type === 'community_pot');
            if (messageEl.value.trim()) createDonation();
        }}

        async function createDonation() {{
            const message = messageEl.value.trim();
            if (!message || !selectedDonationType) return;
            try {{
                const res = await fetch('/create_donation', {{
                    method: 'POST',
                    headers: {{ 'Content-Type': 'application/json' }},
                    body: JSON.stringify({{ message, donation_type: selectedDonationType }})
                }});
                const data = await res.json();
                sessionId = data.session_id;
                addressEl.textContent = selectedDonationType === 'streamer' 
                    ? data.streamer_address : data.community_pot_address;
                addressSection.classList.remove('hidden');
                messageEl.disabled = true;
                updateStatus('waiting', 'Waiting for transaction...');
                pollStatus();
            }} catch (e) {{ console.error(e); }}
        }}

        async function pollStatus() {{
            if (!sessionId) return;
            try {{
                const res = await fetch(`/status/${{sessionId}}`);
                const data = await res.json();
                if (data.state === 'confirmed') {{
                    updateStatus('confirmed', '✅ Donation confirmed!');
                    setTimeout(() => {{
                        messageEl.disabled = false;
                        messageEl.value = '';
                        addressSection.classList.add('hidden');
                        statusEl.classList.add('hidden');
                        sessionId = null;
                        loadPotStatus();
                    }}, 5000);
                }}
            }} catch (e) {{}}
            setTimeout(pollStatus, 2000);
        }}

        function updateStatus(cls, text) {{
            statusEl.className = 'status ' + cls;
            statusEl.textContent = text;
            statusEl.classList.remove('hidden');
        }}

        function copyAddress() {{
            navigator.clipboard.writeText(addressEl.textContent);
        }}

        async function submitAttestation() {{
            const username = document.getElementById('attestUsername').value.trim();
            const address = document.getElementById('attestAddress').value.trim();
            const signature = document.getElementById('signature').value.trim();
            if (!username || !address) return;
            const payload = {{ username, platform: 'youtube', address, signature: signature || null }};
            try {{
                const res = await fetch('/attest_username', {{
                    method: 'POST',
                    headers: {{ 'Content-Type': 'application/json' }},
                    body: JSON.stringify(payload)
                }});
                const data = await res.json();
                document.getElementById('attestStatus').textContent = (data.success ? '✅ ' : '❌ ') + data.message;
                if (data.success) loadUsernames();
            }} catch (e) {{}}
        }}
    </script>
</body>
</html>
"#,
        pot_accumulated = pot_status.pot_accumulated,
        total_streamer = pot_status.total_streamer_donations,
        total_pot = pot_status.total_pot_donations,
    );

    HttpResponse::Ok().content_type("text/html; charset=utf-8").body(html)
}

async fn create_donation(
    state: web::Data<AppState>,
    req: web::Json<CreateDonationRequest>,
) -> impl Responder {
    let session_id = Uuid::new_v4().to_string();
    let donation_type = match req.donation_type.as_str() {
        "community_pot" => DonationType::CommunityPot,
        _ => DonationType::Streamer,
    };

    let inner = state.inner.read().await;
    let streamer_pair = derive_donation_address(&inner.main_pair, &session_id, DonationType::Streamer);
    let pot_pair = derive_donation_address(&inner.main_pair, &session_id, DonationType::CommunityPot);
    let streamer_address = get_ss58_address(&streamer_pair);
    let pot_address = get_ss58_address(&pot_pair);

    let selected_address = match donation_type {
        DonationType::Streamer => &streamer_address,
        DonationType::CommunityPot => &pot_address,
    };

    let session = DonationSession {
        session_id: session_id.clone(),
        user_message: req.message.clone(),
        donation_type,
        derived_address: selected_address.clone(),
        amount: None,
        confirmed: false,
        tx_hash: None,
    };

    drop(inner);

    let mut inner = state.inner.write().await;
    inner.sessions.insert(session_id.clone(), session);

    HttpResponse::Ok().json(CreateDonationResponse {
        session_id,
        streamer_address,
        community_pot_address: pot_address,
    })
}

async fn get_status(
    state: web::Data<AppState>,
    path: web::Path<String>,
) -> impl Responder {
    let session_id = path.into_inner();
    let inner = state.inner.read().await;

    if let Some(session) = inner.sessions.get(&session_id) {
        let state_str = if session.confirmed {
            "confirmed"
        } else if session.amount.is_some() {
            "transaction_detected"
        } else {
            "waiting"
        };

        HttpResponse::Ok().json(DonationStatus {
            session_id: session.session_id.clone(),
            state: state_str.to_string(),
            amount: session.amount,
            donation_type: match session.donation_type {
                DonationType::Streamer => "streamer".to_string(),
                DonationType::CommunityPot => "community_pot".to_string(),
            },
        })
    } else {
        HttpResponse::NotFound().finish()
    }
}

async fn get_community_pot_status(state: web::Data<AppState>) -> impl Responder {
    let inner = state.inner.read().await;
    let unswept: f64 = inner.ledger.donations
        .iter()
        .filter(|d| !d.swept && d.confirmed)
        .map(|d| d.pot_amount)
        .sum();

    HttpResponse::Ok().json(CommunityPotStatus {
        pot_accumulated: inner.ledger.community_pot_accumulated,
        total_streamer_donations: inner.ledger.donations
            .iter()
            .filter(|d| d.donation_type == "streamer")
            .map(|d| d.amount)
            .sum(),
        total_pot_donations: inner.ledger.donations
            .iter()
            .map(|d| d.pot_amount)
            .sum(),
        last_reset_timestamp: inner.ledger.last_pot_reset,
        unswept_streamer_balance: unswept,
    })
}

async fn get_attested_usernames(state: web::Data<AppState>) -> impl Responder {
    let inner = state.inner.read().await;
    let usernames: Vec<AttestedAddress> = inner.attested_addresses.attestations.values().cloned().collect();
    HttpResponse::Ok().json(UsernameListResponse { usernames })
}

async fn attest_username(
    state: web::Data<AppState>,
    req: web::Json<AttestUsernameRequest>,
) -> impl Responder {
    let mut inner = state.inner.write().await;

    let existing = inner.attested_addresses.attestations.get(&req.username).cloned();
    if let Some(existing) = existing {
        if let (Some(sig), Some(msg)) = (&req.signature, &req.message_to_sign) {
            if verify_signature(&existing.address, msg, sig) {
                if let Some(entry) = inner.attested_addresses.attestations.get_mut(&req.username) {
                    entry.claimed = true;
                }
                let _ = save_attested_addresses(&inner.attested_addresses).await;
                return HttpResponse::Ok().json(AttestUsernameResponse {
                    success: true,
                    message: "Username claimed!".to_string(),
                    attestation: Some(existing),
                });
            }
        }
        return HttpResponse::Ok().json(AttestUsernameResponse {
            success: true,
            message: "Already attested (sign to claim)".to_string(),
            attestation: Some(existing),
        });
    }

    let attestation = AttestedAddress {
        username: req.username.clone(),
        platform: req.platform.clone(),
        address: req.address.clone(),
        claimed: false,
        attested_at: chrono::Utc::now().timestamp_millis(),
    };

    inner.attested_addresses.attestations.insert(req.username.clone(), attestation.clone());
    let _ = save_attested_addresses(&inner.attested_addresses).await;

    HttpResponse::Ok().json(AttestUsernameResponse {
        success: true,
        message: "Attested! Sign to claim.".to_string(),
        attestation: Some(attestation),
    })
}

async fn promote_with_score(
    state: web::Data<AppState>,
    req: web::Json<PromoteWithScoreRequest>,
) -> impl Responder {
    let inner = state.inner.read().await;

    let attestation = match inner.attested_addresses.attestations.get(&req.username) {
        Some(a) => a.clone(),
        None => return HttpResponse::NotFound().json(PromoteWithScoreResponse {
            success: false,
            message: "Username not found".to_string(),
            score_consumed: None,
        }),
    };

    if !attestation.claimed {
        return HttpResponse::BadRequest().json(PromoteWithScoreResponse {
            success: false,
            message: "Not claimed yet".to_string(),
            score_consumed: None,
        });
    }

    if !verify_signature(&attestation.address, &req.message, &req.signature) {
        return HttpResponse::BadRequest().json(PromoteWithScoreResponse {
            success: false,
            message: "Invalid signature".to_string(),
            score_consumed: None,
        });
    }

    HttpResponse::Ok().json(PromoteWithScoreResponse {
        success: true,
        message: "Promotion submitted!".to_string(),
        score_consumed: None,
    })
}

//
// ---------- Sweep Endpoints ----------
//

async fn generate_sweep_streamer(
    state: web::Data<AppState>,
    path: web::Path<String>,
    query: Option<web::Query<HashMap<String, String>>>,
) -> impl Responder {
    let destination = path.into_inner();
    let target_amount = query
        .and_then(|q| q.get("amount").and_then(|s| s.parse::<f64>().ok()));

    let mut inner = state.inner.write().await;

    match generate_streamer_sweep(&mut inner.ledger, &destination, target_amount).await {
        Ok(sweep) => {
            match write_sweep_file(&sweep).await {
                Ok(filepath) => {
                    let _ = save_donation_ledger(&inner.ledger).await;
                    HttpResponse::Ok().json(SweepResponse {
                        success: true,
                        message: format!("Sweep file generated: {}", filepath.display()),
                        sweep_file: Some(filepath.to_string_lossy().to_string()),
                        total_amount: sweep.total_amount,
                        input_count: sweep.inputs.len(),
                        destination_count: sweep.destinations.len(),
                    })
                }
                Err(e) => HttpResponse::InternalServerError().json(SweepResponse {
                    success: false,
                    message: format!("Failed to write sweep file: {}", e),
                    sweep_file: None,
                    total_amount: 0.0,
                    input_count: 0,
                    destination_count: 0,
                }),
            }
        }
        Err(e) => HttpResponse::BadRequest().json(SweepResponse {
            success: false,
            message: e,
            sweep_file: None,
            total_amount: 0.0,
            input_count: 0,
            destination_count: 0,
        }),
    }
}

async fn generate_sweep_pot(
    state: web::Data<AppState>,
    query: Option<web::Query<HashMap<String, String>>>,
) -> impl Responder {
    let target_amount = query
        .and_then(|q| q.get("amount").and_then(|s| s.parse::<f64>().ok()));

    let attestations = state.inner.read().await.attested_addresses.clone();
    let mut inner = state.inner.write().await;

    match generate_pot_sweep(&mut inner.ledger, &attestations, target_amount).await {
        Ok(sweep) => {
            match write_sweep_file(&sweep).await {
                Ok(filepath) => {
                    let _ = save_donation_ledger(&inner.ledger).await;
                    HttpResponse::Ok().json(SweepResponse {
                        success: true,
                        message: format!("Sweep file generated: {}", filepath.display()),
                        sweep_file: Some(filepath.to_string_lossy().to_string()),
                        total_amount: sweep.total_amount,
                        input_count: sweep.inputs.len(),
                        destination_count: sweep.destinations.len(),
                    })
                }
                Err(e) => HttpResponse::InternalServerError().json(SweepResponse {
                    success: false,
                    message: format!("Failed to write sweep file: {}", e),
                    sweep_file: None,
                    total_amount: 0.0,
                    input_count: 0,
                    destination_count: 0,
                }),
            }
        }
        Err(e) => HttpResponse::BadRequest().json(SweepResponse {
            success: false,
            message: e,
            sweep_file: None,
            total_amount: 0.0,
            input_count: 0,
            destination_count: 0,
        }),
    }
}

async fn reset_community_pot(state: web::Data<AppState>) -> impl Responder {
    let mut inner = state.inner.write().await;
    let was = inner.ledger.community_pot_accumulated;
    
    inner.ledger.community_pot_accumulated = 0.0;
    inner.ledger.last_pot_reset = chrono::Utc::now().timestamp_millis();
    let _ = save_donation_ledger(&inner.ledger).await;

    HttpResponse::Ok().json(SweepResponse {
        success: true,
        message: format!("Community pot reset (was {:.4} DOT)", was),
        sweep_file: None,
        total_amount: 0.0,
        input_count: 0,
        destination_count: 0,
    })
}

async fn send_to_pipeline(message: &str, amount: f64, _donation_type: DonationType, pot_contribution: f64) -> Result<(), reqwest::Error> {
    let input_msg = InputMessage {
        user: "donator".to_string(),
        source: "crypto_donation".to_string(),
        kind: "donation".to_string(),
        payload: serde_json::json!({
            "text": message,
            "amount": amount,
            "promotion_amount": amount,
            "pot_contribution": pot_contribution,
        }),
    };

    let client = reqwest::Client::new();
    let res = client.post(INPUT_ENDPOINT).json(&input_msg).send().await?;
    if res.status().is_success() {
        Ok(())
    } else {
        Err(reqwest::Error::from(res.error_for_status().unwrap_err()))
    }
}

fn print_usage() {
    println!("Crypto Donation Server");
    println!();
    println!("Usage: crypto_donation [command] [args]");
    println!();
    println!("Commands:");
    println!("  (none)              Run the donation server (default)");
    println!("  sweep-streamer <destination> [--amount N]  Generate streamer sweep file");
    println!("  sweep-pot <destination> [--amount N]       Generate community pot sweep file");
    println!("  reset-pot            Reset community pot counter");
    println!("  status               Show ledger status");
    println!();
    println!("Sweep files are written to ./sweep_output/");
    println!("Use a separate secure tool to execute sweeps from generated files.");
}

async fn show_status() {
    let ledger = load_donation_ledger().await;
    let unswept_streamer: f64 = ledger.donations
        .iter()
        .filter(|d| d.donation_type == "streamer" && !d.swept && d.confirmed)
        .map(|d| d.streamer_amount)
        .sum();
    let unswept_pot: f64 = ledger.donations
        .iter()
        .filter(|d| !d.swept && d.confirmed)
        .map(|d| d.pot_amount)
        .sum();

    println!("\n=== Donation Ledger Status ===");
    println!("Community Pot:        {:.4} DOT", ledger.community_pot_accumulated);
    println!("Unswept Streamer:     {:.4} DOT", unswept_streamer);
    println!("Unswept Pot:          {:.4} DOT", unswept_pot);
    println!("Total Donations:      {}", ledger.donations.len());
    println!("Last Pot Reset:       {}", chrono::DateTime::from_timestamp_millis(ledger.last_pot_reset)
        .map(|d| d.to_rfc3339()).unwrap_or_else(|| "Never".to_string()));
    println!();
}

async fn run_server() -> std::io::Result<()> {
    let (main_pair, seed) = sr25519::Pair::generate();
    let main_address = get_ss58_address(&main_pair);
    
    // Save emergency recovery file
    let timestamp = chrono::Utc::now().format("%Y%m%d_%H%M%S");
    let recovery_file = format!("emergency_root_key_{}.json", timestamp);
    let recovery_data = RootKeypair {
        seed: hex::encode(seed),
        address: main_address.clone(),
        generated_at: chrono::Utc::now().timestamp(),
    };
    if let Ok(json) = serde_json::to_string_pretty(&recovery_data) {
        let _ = tokio::fs::write(&recovery_file, json).await;
        println!("⚠️ EMERGENCY RECOVERY FILE CREATED: {}", recovery_file);
        println!("⚠️ THIS FILE CONTAINS THE PRIVATE SEED. KEEP IT SECURE OR DELETE IT AFTER THE STREAM.");
    }

    println!("Main root address: {}", main_address);
    println!("⚠️ WARNING: Users MUST be informed NOT to reuse donation addresses in future streams.");

    let attested_addresses = load_attested_addresses().await;
    let ledger = load_donation_ledger().await;
    let streamer_config = load_streamer_config().await;

    let state = web::Data::new(AppState {
        inner: Arc::new(RwLock::new(AppStateInner {
            sessions: HashMap::new(),
            main_address: main_address.clone(),
            main_pair,
            ledger,
            attested_addresses,
            streamer_config,
        })),
    });

    let watcher_state = Arc::clone(&state.inner);
    tokio::spawn(async move {
        match OnlineClient::<PolkadotConfig>::from_url(POLKADOT_RPC_URL).await {
            Ok(api) => {
                println!("Connected to Polkadot RPC");
                if let Err(e) = watch_transactions_scaffold(api, watcher_state).await {
                    eprintln!("Transaction watcher error: {}", e);
                }
            }
            Err(e) => eprintln!("Failed to connect to Polkadot RPC: {}", e),
        }
    });

    println!("\nCrypto Donation Server");
    println!("Page:  http://127.0.0.1:8081/");
    println!("\nSweep commands:");
    println!("  POST /sweep/streamer/<address>[?amount=N]");
    println!("  POST /sweep/pot[?amount=N]");
    println!("  POST /reset/pot");

    HttpServer::new(move || {
        App::new()
            .app_data(state.clone())
            .route("/", web::get().to(donation_page))
            .route("/create_donation", web::post().to(create_donation))
            .route("/status/{session_id}", web::get().to(get_status))
            .route("/community_pot_status", web::get().to(get_community_pot_status))
            .route("/attested_usernames", web::get().to(get_attested_usernames))
            .route("/attest_username", web::post().to(attest_username))
            .route("/promote_with_score", web::post().to(promote_with_score))
            .route("/sweep/streamer/{address}", web::post().to(generate_sweep_streamer))
            .route("/sweep/pot", web::post().to(generate_sweep_pot))
            .route("/reset/pot", web::post().to(reset_community_pot))
    })
    .bind(("0.0.0.0", 8081))?
    .run()
    .await
}

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    let args: Vec<String> = env::args().collect();
    
    if args.len() < 2 {
        return run_server().await;
    }

    match args[1].as_str() {
        "server" | "" => run_server().await,
        "sweep-streamer" => {
            if args.len() < 3 {
                eprintln!("Usage: crypto_donation sweep-streamer <destination> [--amount N]");
                std::process::exit(1);
            }
            // CLI sweep generation (same logic as HTTP endpoint)
            let dest = &args[2];
            let target = if args.len() >= 5 && args[3] == "--amount" {
                args[4].parse::<f64>().ok()
            } else {
                None
            };
            let mut ledger = load_donation_ledger().await;
            match generate_streamer_sweep(&mut ledger, dest, target).await {
                Ok(sweep) => {
                    match write_sweep_file(&sweep).await {
                        Ok(path) => {
                            let _ = save_donation_ledger(&ledger).await;
                            println!("✅ Sweep file: {}", path.display());
                            println!("   Total: {:.4} DOT from {} inputs to 1 destination", sweep.total_amount, sweep.inputs.len());
                        }
                        Err(e) => {
                            eprintln!("Failed to write sweep file: {}", e);
                            std::process::exit(1);
                        }
                    }
                }
                Err(e) => {
                    eprintln!("Failed to generate sweep: {}", e);
                    std::process::exit(1);
                }
            }
            Ok(())
        }
        "sweep-pot" => {
            let target = if args.len() >= 4 && args[2] == "--amount" {
                args[3].parse::<f64>().ok()
            } else {
                None
            };
            let mut ledger = load_donation_ledger().await;
            let attestations = load_attested_addresses().await;
            match generate_pot_sweep(&mut ledger, &attestations, target).await {
                Ok(sweep) => {
                    match write_sweep_file(&sweep).await {
                        Ok(path) => {
                            let _ = save_donation_ledger(&ledger).await;
                            println!("✅ Sweep file: {}", path.display());
                            println!("   Total: {:.4} DOT from {} inputs to {} destinations", 
                                sweep.total_amount, sweep.inputs.len(), sweep.destinations.len());
                        }
                        Err(e) => {
                            eprintln!("Failed to write sweep file: {}", e);
                            std::process::exit(1);
                        }
                    }
                }
                Err(e) => {
                    eprintln!("Failed to generate sweep: {}", e);
                    std::process::exit(1);
                }
            }
            Ok(())
        }
        "cleanup" => {
            println!("🔄 Performing end-of-stream cleanup...");
            let mut ledger = load_donation_ledger().await;
            let attestations = load_attested_addresses().await;
            let config = load_streamer_config().await;

            // 1. Streamer sweep
            match generate_streamer_sweep(&mut ledger, &config.payout_address, None).await {
                Ok(sweep) => {
                    if let Ok(path) = write_sweep_file(&sweep).await {
                        println!("✅ Streamer sweep: {} ({} inputs)", path.display(), sweep.inputs.len());
                    }
                }
                Err(e) => println!("ℹ️ Streamer sweep skipped: {}", e),
            }

            // 2. Community pot sweep
            match generate_pot_sweep(&mut ledger, &attestations, None).await {
                Ok(sweep) => {
                    if let Ok(path) = write_sweep_file(&sweep).await {
                        println!("✅ Community pot sweep: {} ({} inputs to {} destinations)", 
                            path.display(), sweep.inputs.len(), sweep.destinations.len());
                    }
                }
                Err(e) => println!("ℹ️ Community pot sweep skipped: {}", e),
            }

            let _ = save_donation_ledger(&ledger).await;
            println!("✨ Cleanup complete.");
            Ok(())
        }
        "reset-pot" => {
            let mut ledger = load_donation_ledger().await;
            let was = ledger.community_pot_accumulated;
            ledger.community_pot_accumulated = 0.0;
            ledger.last_pot_reset = chrono::Utc::now().timestamp_millis();
            let _ = save_donation_ledger(&ledger).await;
            println!("✅ Community pot reset (was {:.4} DOT)", was);
            Ok(())
        }
        "status" => {
            show_status().await;
            Ok(())
        }
        "--help" | "-h" => {
            print_usage();
            Ok(())
        }
        _ => {
            eprintln!("Unknown command: {}", args[1]);
            print_usage();
            std::process::exit(1);
        }
    }
}
