use std::time::Duration;

use serde::Serialize;
use serde_json::json;
use tokio::{task, time};
use std::env;
use futures_util::StreamExt;
use std::fmt::Write;
use brainrot::youtube::{self, ChatEvent, MembershipRedemption, RequestExecutor, Run, StreamChatMode, StreamContext, StreamStatus};

// ==========================
// Input API schema (mirror)
// ==========================

#[derive(Debug, Serialize)]
struct InputMessage {
    user: String,
    source: String,
    kind: String,
    payload: serde_json::Value,
}

// ==========================
// brainrot RequestExecutor
// ==========================

#[derive(Debug, Default)]
struct ReqwestExecutor(reqwest::Client);

impl RequestExecutor for ReqwestExecutor {
    type Response = ReqwestResponse;
    type Error = reqwest::Error;

    async fn make_request(&self, req: http::Request<bytes::Bytes>) -> Result<Self::Response, Self::Error> {
        self.0.execute(req.try_into().unwrap()).await.map(ReqwestResponse)
    }

    async fn sleep(dur: std::time::Duration) {
        tokio::time::sleep(dur).await
    }
}

#[derive(Debug)]
struct ReqwestResponse(reqwest::Response);

impl youtube::Response for ReqwestResponse {
    type Error = reqwest::Error;

    fn status_code(&self) -> u16 {
        self.0.status().as_u16()
    }

    async fn recv_chunk(&mut self) -> Result<Option<bytes::Bytes>, Self::Error> {
        self.0.chunk().await
    }
}

// ==========================
// Configuration
// ==========================

const INPUT_ENDPOINT: &str = "http://127.0.0.1:8080/input ";
const POLL_INTERVAL_MS: u64 = 1000;

// ==========================
// Helper functions
// ==========================

fn stringify_runs(runs: &[Run]) -> String {
    let mut s = String::new();
    for run in runs {
        write!(&mut s, "{run}").unwrap();
    }
    s
}

// ==========================
// Main
// ==========================

#[tokio::main]
async fn main() {
    let http = reqwest::Client::new();
    let channel_id = env::args()
        .nth(1)
        .unwrap_or_else(|| {
            eprintln!("usage: youtube <CHANNEL_ID>");
            std::process::exit(1);
        });

    let client = youtube::Client::<ReqwestExecutor>::default();
    
    let streams = match youtube::query_channel(&channel_id, &client).await {
        Ok(s) => s,
        Err(e) => {
            eprintln!("Failed to query channel: {:?}", e);
            std::process::exit(1);
        }
    };

    let stream = match streams.iter().find(|stream| stream.status() == StreamStatus::Live) {
        Some(s) => s,
        None => {
            eprintln!("Channel has no live streams right now");
            std::process::exit(1);
        }
    };

    println!("YouTube live chat started: {}", stream.id());

    let context = match StreamContext::new(client, stream.id(), StreamChatMode::Live).await {
        Ok(c) => c,
        Err(e) => {
            eprintln!("Failed to create stream context: {:?}", e);
            std::process::exit(1);
        }
    };

    let mut chat = match youtube::Chat::new(context).await {
        Ok(c) => c,
        Err(e) => {
            eprintln!("Failed to create chat: {:?}", e);
            std::process::exit(1);
        }
    };

    // Process initial events
    for event in chat.initial_events() {
        process_event(event, &http).await;
    }

    let mut interval = time::interval(Duration::from_millis(POLL_INTERVAL_MS));

    loop {
        interval.tick().await;
        
        // Process all available events
        while let Some(Ok(event)) = chat.next().await {
            process_event(event, &http).await;
        }
    }
}

async fn process_event(event: ChatEvent, http: &reqwest::Client) {
    let (user, kind, payload) = match event {
        ChatEvent::Message { author, contents, superchat, id, timestamp_ms, .. } => {
            let user = author.name.clone().unwrap_or_else(|| author.id.clone());
            let text = stringify_runs(&contents);
            
            let kind = if superchat.is_some() {
                "superchat".to_string()
            } else {
                "chat".to_string()
            };

            // Extract badge information
            let is_verified = author.badges.iter().any(|b| b.name == "verified");
            let is_owner = author.badges.iter().any(|b| b.name == "owner");
            let is_moderator = author.badges.iter().any(|b| b.name == "moderator");
            let is_member = author.badges.iter().any(|b| b.name == "member");

            let payload = json!({
                "id": id,
                "author": {
                    "channel_id": author.id,
                    "name": author.name,
                    "is_verified": is_verified,
                    "is_owner": is_owner,
                    "is_moderator": is_moderator,
                    "is_member": is_member
                },
                "message": text,
                "superchat": superchat.map(|s| json!({
                    "amount": s.amount
                })),
                "timestamp": timestamp_ms
            });

            (user, kind, payload)
        }
        ChatEvent::Membership { user, contents, redemption_type, .. } => {
            let user_name = user.name.clone().unwrap_or_else(|| user.id.clone());
            let text = stringify_runs(&contents);
            
            let kind = "membership".to_string();
            
            let payload = json!({
                "id": format!("membership_{}", user.id),
                "author": {
                    "channel_id": user.id,
                    "name": user.name,
                    "is_verified": false,
                    "is_owner": false,
                    "is_moderator": false,
                    "is_member": true
                },
                "message": format!("{}{}", 
                    text,
                    if redemption_type == MembershipRedemption::Gift { " (gifted)" } else { "" }
                ),
                "superchat": null,
                "timestamp": chrono::Utc::now().timestamp_millis(),
                "redemption_type": if redemption_type == MembershipRedemption::Gift { "gift" } else { "purchase" }
            });

            (user_name, kind, payload)
        }
        ChatEvent::MembershipGift { gifter, contents, .. } => {
            let gifter_name = gifter.name.clone().unwrap_or_else(|| gifter.id.clone());
            let text = stringify_runs(&contents);
            
            let kind = "membership_gift".to_string();
            
            let payload = json!({
                "id": format!("gift_{}", gifter.id),
                "author": {
                    "channel_id": gifter.id,
                    "name": gifter.name,
                    "is_verified": false,
                    "is_owner": false,
                    "is_moderator": false,
                    "is_member": false
                },
                "message": text,
                "superchat": null,
                "timestamp": chrono::Utc::now().timestamp_millis()
            });

            (gifter_name, kind, payload)
        }
        _ => {
            // Handle any other event types that might be added in the future
            return;
        }
    };

    let msg = InputMessage {
        user,
        source: "youtube".to_string(),
        kind,
        payload,
    };

    let http = http.clone();
    task::spawn(async move {
        if let Err(e) = http
            .post(INPUT_ENDPOINT)
            .json(&msg)
            .send()
            .await
        {
            eprintln!("input send error: {:?}", e);
        }
    });
}
