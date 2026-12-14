use prost::Message;
use rand::Rng;
use serde_json::json;
use std::collections::HashMap;
use std::env;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use tonic::Request;

pub mod geyser {
    tonic::include_proto!("geyser");
}
pub mod solana {
    pub mod storage {
        pub mod confirmed_block {
            tonic::include_proto!("solana.storage.confirmed_block");
        }
    }
}

const DEFAULT_PUMPFUN_PROGRAM: &str = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P";
const MAX_SAMPLES: usize = 2048;
const WINDOW_SECONDS: u64 = 60;
const MAX_BACKOFF_SECONDS: u64 = 30;

#[derive(Clone)]
struct Config {
    endpoint: String,
    token: String,
    programs: Vec<String>,
    program_bytes: Vec<Vec<u8>>,
    stale_seconds: u64,
}

impl Config {
    fn from_env() -> Result<Self, String> {
        let endpoint = env::var("COLLECTOR_PUBLICNODE_GRPC_ENDPOINT")
            .unwrap_or_else(|_| "solana-yellowstone-grpc.publicnode.com:443".to_string());
        if endpoint != "solana-yellowstone-grpc.publicnode.com:443" {
            return Err("yellowstone_endpoint_provider_binding_invalid".into());
        }
        let token = env::var("COLLECTOR_PUBLICNODE_GRPC_TOKEN")
            .map_err(|_| "yellowstone_token_required".to_string())?;
        let token = token.trim().to_string();
        if token.is_empty() {
            return Err("yellowstone_token_required".into());
        }
        let mut programs = vec![DEFAULT_PUMPFUN_PROGRAM.to_string()];
        if let Ok(extra) = env::var("PUMPPILOT_YELLOWSTONE_EXTRA_PROGRAM_IDS") {
            programs.extend(
                extra
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string),
            );
        }
        programs.sort();
        programs.dedup();
        let mut program_bytes = Vec::with_capacity(programs.len());
        for program in &programs {
            let bytes = bs58::decode(program)
                .into_vec()
                .map_err(|_| "yellowstone_program_id_invalid_base58".to_string())?;
            if bytes.len() != 32 {
                return Err("yellowstone_program_id_invalid_length".into());
            }
            program_bytes.push(bytes);
        }
        let stale_seconds = match env::var("COLLECTOR_PUBLICNODE_GRPC_STALE_SECONDS") {
            Ok(value) => value
                .parse::<u64>()
                .map_err(|_| "yellowstone_stale_seconds_invalid".to_string())?,
            Err(env::VarError::NotPresent) => 45,
            Err(_) => return Err("yellowstone_stale_seconds_invalid".into()),
        };
        if !(15..=300).contains(&stale_seconds) {
            return Err("yellowstone_stale_seconds_out_of_range".into());
        }
        Ok(Self {
            endpoint,
            token,
            programs,
            program_bytes,
            stale_seconds,
        })
    }
}

struct Window {
    started: Instant,
    received: u64,
    complete: u64,
    incomplete: u64,
    program_identity_confirmed: u64,
    slots_seen: u64,
    last_slot: u64,
    slot_regressions: u64,
    bytes: u64,
    latency_ms: Vec<f64>,
}

impl Window {
    fn new() -> Self {
        Self {
            started: Instant::now(),
            received: 0,
            complete: 0,
            incomplete: 0,
            program_identity_confirmed: 0,
            slots_seen: 0,
            last_slot: 0,
            slot_regressions: 0,
            bytes: 0,
            latency_ms: Vec::new(),
        }
    }

    fn record_latency(&mut self, value: f64) {
        if value.is_finite() && value >= 0.0 {
            self.latency_ms.push(value);
            if self.latency_ms.len() > MAX_SAMPLES {
                let excess = self.latency_ms.len() - MAX_SAMPLES;
                self.latency_ms.drain(0..excess);
            }
        }
    }

    fn percentile(sorted: &[f64], quantile: f64) -> f64 {
        if sorted.is_empty() {
            return 0.0;
        }
        let index = ((sorted.len() as f64 * quantile).ceil() as usize).saturating_sub(1);
        sorted[index.min(sorted.len() - 1)]
    }

    fn emit_if_due(&mut self) {
        let elapsed = self.started.elapsed();
        if elapsed < Duration::from_secs(WINDOW_SECONDS) {
            return;
        }
        let mut sorted = self.latency_ms.clone();
        sorted.sort_by(|a, b| a.total_cmp(b));
        let p50 = Self::percentile(&sorted, 0.50);
        let p95 = Self::percentile(&sorted, 0.95);
        let p99 = Self::percentile(&sorted, 0.99);
        let max = sorted.last().copied().unwrap_or(0.0);
        let bytes = self.bytes;
        let elapsed_seconds = elapsed.as_secs_f64().max(0.001);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        println!(
            "{}",
            json!({
            "service": "pumppilot-yellowstone-shadow-observer",
            "provider": "publicnode",
            "commitment": "confirmed",
            "window_started_at_unix": now.saturating_sub(elapsed.as_secs()),
            "window_seconds": elapsed.as_secs_f64(),
            "transactions_received": self.received,
            "transactions_complete": self.complete,
            "transactions_incomplete": self.incomplete,
            "program_identity_confirmed": self.program_identity_confirmed,
            "slot_updates": self.slots_seen,
            "last_slot": self.last_slot,
            "slot_regressions": self.slot_regressions,
            "protobuf_bytes": bytes,
            "protobuf_bytes_per_second": bytes as f64 / elapsed_seconds,
            "post_receive_identity_check_ms": {
                "p50": p50, "p95": p95, "p99": p99, "max": max,
                "samples": sorted.len()
            },
            "authority": "provisional_read_only_no_quorum_no_execution"
        }));
        *self = Self::new();
    }
}

fn program_identity_confirmed(
    transaction: &geyser::SubscribeUpdateTransactionInfo,
    program_bytes: &[Vec<u8>],
) -> bool {
    let Some(tx) = transaction.transaction.as_ref() else {
        return false;
    };
    let Some(meta) = transaction.meta.as_ref() else {
        return false;
    };
    let Some(message) = tx.message.as_ref() else {
        return false;
    };
    let mut keys = message.account_keys.clone();
    keys.extend(meta.loaded_writable_addresses.iter().cloned());
    keys.extend(meta.loaded_readonly_addresses.iter().cloned());
    message.instructions.iter().any(|ix| {
        keys.get(ix.program_id_index as usize)
            .map(|key| program_bytes.iter().any(|program| program == key))
            .unwrap_or(false)
    })
}

async fn connect(config: &Config) -> Result<Channel, Box<dyn std::error::Error + Send + Sync>> {
    let host = config.endpoint.trim_end_matches(":443");
    let endpoint = Endpoint::from_shared(format!("https://{}", config.endpoint))?
        .connect_timeout(Duration::from_secs(10))
        .tcp_keepalive(Some(Duration::from_secs(30)))
        .http2_keep_alive_interval(Duration::from_secs(15))
        .keep_alive_timeout(Duration::from_secs(10))
        .keep_alive_while_idle(true)
        .tls_config(ClientTlsConfig::new().domain_name(host.to_string()))?;
    Ok(endpoint.connect().await?)
}

async fn stream_once(
    config: &Config,
    window: &mut Window,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let channel = connect(config).await?;
    let mut client = geyser::geyser_client::GeyserClient::new(channel)
        .max_decoding_message_size(16 * 1024 * 1024);
    let (tx, rx) = mpsc::channel(16);
    let mut transactions = HashMap::new();
    transactions.insert("pumppilot-programs".to_string(),
        geyser::SubscribeRequestFilterTransactions {
            vote: Some(false),
            failed: None,
            signature: None,
            account_include: config.programs.clone(),
            account_exclude: Vec::new(),
            account_required: Vec::new(),
            cuckoo_account_include: None,
            token_accounts: None,
        });
    let mut slots = HashMap::new();
    slots.insert("confirmed-slots".to_string(), geyser::SubscribeRequestFilterSlots {
        filter_by_commitment: Some(true),
        interslot_updates: Some(false),
    });
    let subscribe = geyser::SubscribeRequest {
        slots,
        transactions,
        commitment: Some(geyser::CommitmentLevel::Confirmed as i32),
        ..Default::default()
    };
    tx.send(subscribe)
        .await
        .map_err(|_| "yellowstone_request_stream_closed")?;
    let mut request = Request::new(ReceiverStream::new(rx));
    request.metadata_mut().insert(
        "x-token",
        MetadataValue::try_from(config.token.as_str())?,
    );
    let response = client.subscribe(request).await?;
    let mut inbound = response.into_inner();
    let mut ping_id = 0i32;
    loop {
        let update = tokio::time::timeout(
            Duration::from_secs(config.stale_seconds),
            inbound.message(),
        ).await.map_err(|_| "yellowstone_stream_stale_timeout")??;
        let Some(update) = update else { return Err("yellowstone_stream_eof".into()); };
        match update.update_oneof {
            Some(geyser::subscribe_update::UpdateOneof::Ping(_)) => {
                ping_id = ping_id.saturating_add(1);
                tx.send(geyser::SubscribeRequest {
                    ping: Some(geyser::SubscribeRequestPing { id: ping_id }),
                    ..Default::default()
                })
                .await
                .map_err(|_| "yellowstone_ping_send_failed")?;
            }
            Some(geyser::subscribe_update::UpdateOneof::Pong(_)) => {}
            Some(geyser::subscribe_update::UpdateOneof::Slot(slot)) => {
                window.slots_seen = window.slots_seen.saturating_add(1);
                let current = slot.slot;
                if window.last_slot > 0 && current < window.last_slot {
                    window.slot_regressions = window.slot_regressions.saturating_add(1);
                }
                window.last_slot = window.last_slot.max(current);
            }
            Some(geyser::subscribe_update::UpdateOneof::Transaction(update)) => {
                let received = Instant::now();
                window.received = window.received.saturating_add(1);
                window.bytes = window.bytes.saturating_add(update.encoded_len() as u64);
                let complete = update.transaction.as_ref()
                    .map(|tx| tx.transaction.is_some() && tx.meta.is_some() && tx.signature.len() == 64)
                    .unwrap_or(false);
                if complete { window.complete = window.complete.saturating_add(1); }
                else { window.incomplete = window.incomplete.saturating_add(1); }
                if let Some(info) = update.transaction.as_ref() {
                    if program_identity_confirmed(info, &config.program_bytes) {
                        window.program_identity_confirmed =
                            window.program_identity_confirmed.saturating_add(1);
                    }
                }
                window.record_latency(received.elapsed().as_secs_f64() * 1000.0);
            }
            _ => {}
        }
        // Flush on any stream activity, including slot/ping updates, so quiet
        // Pump.fun windows still produce bounded zero-activity telemetry.
        window.emit_if_due();
    }
}

#[tokio::main]
async fn main() {
    let config = match Config::from_env() {
        Ok(config) => config,
        Err(error) => {
            eprintln!(
                "{}",
                json!({"service":"pumppilot-yellowstone-shadow-observer","status":"configuration_error","reason":error})
            );
            std::process::exit(2);
        }
    };
    let mut window = Window::new();
    let mut backoff = 1u64;
    loop {
        match stream_once(&config, &mut window).await {
            Ok(()) => backoff = 1,
            Err(error) => {
                eprintln!("{}", json!({
                    "service":"pumppilot-yellowstone-shadow-observer",
                    "status":"disconnected",
                    "reason":error.to_string(),
                    "retry_in_seconds":backoff
                }));
                let jitter_ms = rand::thread_rng().gen_range(0..=250);
                tokio::time::sleep(Duration::from_millis(backoff * 1000 + jitter_ms)).await;
                backoff = (backoff * 2).min(MAX_BACKOFF_SECONDS);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::solana::storage::confirmed_block::{
        CompiledInstruction, Message, Transaction, TransactionStatusMeta,
    };

    #[test]
    fn percentile_uses_nearest_rank_for_small_samples() {
        let values = [1.0, 2.0, 3.0, 4.0, 100.0];
        assert_eq!(Window::percentile(&values, 0.50), 3.0);
        assert_eq!(Window::percentile(&values, 0.95), 100.0);
        assert_eq!(Window::percentile(&[], 0.99), 0.0);
    }

    #[test]
    fn program_identity_resolves_loaded_address_table_keys() {
        let program = bs58::decode(DEFAULT_PUMPFUN_PROGRAM).into_vec().unwrap();
        let info = geyser::SubscribeUpdateTransactionInfo {
            transaction: Some(Transaction {
                message: Some(Message {
                    instructions: vec![CompiledInstruction {
                        program_id_index: 0,
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            }),
            meta: Some(TransactionStatusMeta {
                loaded_writable_addresses: vec![program.clone()],
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(program_identity_confirmed(&info, &[program]));
    }

    #[test]
    fn program_identity_rejects_missing_meta_or_unreferenced_program() {
        let program = bs58::decode(DEFAULT_PUMPFUN_PROGRAM).into_vec().unwrap();
        let no_meta = geyser::SubscribeUpdateTransactionInfo {
            transaction: Some(Transaction {
                message: Some(Message::default()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(!program_identity_confirmed(&no_meta, &[program.clone()]));

        let unreferenced = geyser::SubscribeUpdateTransactionInfo {
            transaction: Some(Transaction {
                message: Some(Message {
                    account_keys: vec![program.clone()],
                    instructions: vec![CompiledInstruction {
                        program_id_index: 1,
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            }),
            meta: Some(TransactionStatusMeta::default()),
            ..Default::default()
        };
        assert!(!program_identity_confirmed(&unreferenced, &[program]));
    }
}
