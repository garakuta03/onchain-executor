use crate::{
    abi::{self, AavePool, VToken, VenusComptroller, read},
    rpc::{Rpc, RpcError},
    store::{Protocol, Store},
};
use alloy::{
    primitives::{Address, B256, Bytes, U256},
    rpc::types::Log,
    sol_types::SolEvent,
};
use anyhow::{Context, Result, bail, ensure};
use futures_util::{StreamExt, stream::FuturesOrdered};
use serde_json::{Value, json};
use std::{future::Future, time::Duration};

mod accounts;
pub(crate) mod multicall;
pub use accounts::{Account, Health, Position, load_accounts, load_health, load_prices};
pub(crate) use accounts::{
    Screen, load_accounts_at, load_accounts_until, load_market_assets, load_prices_until,
    load_venus_markets, screen_accounts,
};

#[cfg(test)]
mod tests;

const CHUNK: u64 = 50_000;
const MAX_IN_FLIGHT: usize = 6;
const SMALL_RESULT: usize = 5_000;
const CANARY_WINDOW: u64 = 1_000_000;
const CANARY_MAX_BLOCKS: u64 = 5 * CANARY_WINDOW;
const BACKFILL_HEAD_DELAY: u64 = 20;
const CATCH_UP_OVERLAP: u64 = 50;
const RETRY_DELAYS_MS: [u64; 3] = [200, 400, 800];

pub fn ranges(from: u64, to: u64, chunk: u64) -> Vec<(u64, u64)> {
    assert!(chunk > 0, "chunk must be positive");
    let mut next = from;
    let mut ranges = Vec::new();
    while next <= to {
        let end = next.saturating_add(chunk - 1).min(to);
        ranges.push((next, end));
        if end == to {
            break;
        }
        next = end + 1;
    }
    ranges
}

pub fn decode_borrow(protocol: Protocol, log: &Log) -> Option<Address> {
    if log.removed {
        return None;
    }
    match protocol {
        Protocol::Venus => VToken::Borrow::decode_log_validate(&log.inner)
            .ok()
            .map(|event| event.data.borrower),
        Protocol::Aave => AavePool::Borrow::decode_log_validate(&log.inner)
            .ok()
            .map(|event| event.data.onBehalfOf),
    }
}

pub(crate) fn cursor_name(protocol: Protocol) -> &'static str {
    match protocol {
        Protocol::Venus => "borrowers:venus",
        Protocol::Aave => "borrowers:aave",
    }
}

fn quantity(value: &Value) -> Result<u64> {
    let digits = value
        .as_str()
        .and_then(|value| value.strip_prefix("0x"))
        .context("invalid RPC quantity")?;
    Ok(u64::from_str_radix(digits, 16)?)
}

async fn markets(rpc: &Rpc, protocol: Protocol, block: u64) -> Result<Vec<Address>> {
    match protocol {
        Protocol::Aave => Ok(vec![abi::AAVE_POOL]),
        Protocol::Venus => {
            let markets = read(
                rpc,
                abi::COMPTROLLER,
                block,
                VenusComptroller::getAllMarketsCall {},
            )
            .await?;
            ensure!(!markets.is_empty(), "no Venus markets");
            Ok(markets)
        }
    }
}

async fn deployment(rpc: &Rpc, address: Address, head: u64) -> Result<u64> {
    let has_code = async |block| -> Result<bool> {
        let code: Bytes = serde_json::from_value(
            rpc.call("eth_getCode", json!([address, format!("{block:#x}")]))
                .await?,
        )
        .context("invalid eth_getCode result")?;
        Ok(!code.is_empty())
    };
    ensure!(has_code(head).await?, "missing deployed code for {address}");
    let (mut low, mut high) = (0, head);
    while low < high {
        let mid = low + (high - low) / 2;
        if has_code(mid).await? {
            high = mid;
        } else {
            low = mid + 1;
        }
    }
    Ok(low)
}

#[derive(Debug, Default)]
struct BorrowChunk {
    borrowers: Vec<Address>,
    events: Vec<(u64, Address)>,
    split_size: Option<u64>,
}

struct ChunkSize {
    blocks: u64,
    small_chunks: usize,
}

impl Default for ChunkSize {
    fn default() -> Self {
        Self {
            blocks: CHUNK,
            small_chunks: 0,
        }
    }
}

impl ChunkSize {
    fn observe(&mut self, blocks: u64, chunk: &BorrowChunk) {
        if let Some(smaller) = chunk.split_size {
            self.blocks = self.blocks.min(smaller);
            self.small_chunks = 0;
        } else if blocks == self.blocks && self.blocks < CHUNK {
            if chunk.borrowers.len() < SMALL_RESULT {
                self.small_chunks += 1;
                if self.small_chunks == MAX_IN_FLIGHT {
                    self.blocks = (self.blocks * 2).min(CHUNK);
                    self.small_chunks = 0;
                }
            } else {
                self.small_chunks = 0;
            }
        }
    }
}

struct Scan<'a> {
    rpc: &'a Rpc,
    protocol: Protocol,
    addresses: Vec<Address>,
    topic: B256,
}

impl<'a> Scan<'a> {
    async fn new(rpc: &'a Rpc, protocol: Protocol, head: u64) -> Result<Self> {
        Ok(Self {
            rpc,
            protocol,
            addresses: markets(rpc, protocol, head).await?,
            topic: match protocol {
                Protocol::Venus => VToken::Borrow::SIGNATURE_HASH,
                Protocol::Aave => AavePool::Borrow::SIGNATURE_HASH,
            },
        })
    }

    async fn borrow_logs(&self, from: u64, to: u64) -> Result<BorrowChunk> {
        self.fetch_borrow_logs(from, to, false).await
    }

    async fn fetch_borrow_logs(&self, from: u64, to: u64, live: bool) -> Result<BorrowChunk> {
        self.borrow_logs_with(from, to, async |from, to| {
            let mut filter = json!({
                "topics": [self.topic],
                "fromBlock": format!("{from:#x}"), "toBlock": format!("{to:#x}"),
            });
            if !live || self.protocol == Protocol::Aave {
                filter["address"] = json!(self.addresses);
            }
            self.rpc.call("eth_getLogs", json!([filter])).await
        })
        .await
    }

    async fn borrow_logs_with(
        &self,
        from: u64,
        to: u64,
        mut fetch: impl AsyncFnMut(u64, u64) -> Result<Value, RpcError>,
    ) -> Result<BorrowChunk> {
        let mut pending = vec![(from, to)];
        let mut chunk = BorrowChunk::default();
        while let Some((from, to)) = pending.pop() {
            // Archive log calls already retry transport and rate failures in Rpc.
            let archive = self.rpc.is_archive();
            let mut retry_delays = RETRY_DELAYS_MS.into_iter();
            let mut transport_failures = 0;
            let result = loop {
                let result = fetch(from, to).await;
                transport_failures += usize::from(matches!(result, Err(RpcError::Transport)));
                if !archive
                    && matches!(result, Err(RpcError::Rate | RpcError::Transport))
                    && let Some(ms) = retry_delays.next()
                {
                    tokio::time::sleep(Duration::from_millis(ms)).await;
                } else {
                    break result;
                }
            };
            let value = match result {
                Err(error)
                    if from < to
                        && (error == RpcError::Range
                            || (error == RpcError::Transport
                                && (archive || transport_failures > 1))) =>
                {
                    let mid = from + (to - from) / 2;
                    let half = (mid - from + 1).max(to - mid);
                    chunk.split_size = Some(chunk.split_size.unwrap_or(half).min(half));
                    pending.extend([(mid + 1, to), (from, mid)]);
                    continue;
                }
                result => result.with_context(|| format!("Borrow logs for blocks {from}–{to}"))?,
            };
            let logs: Vec<Log> = serde_json::from_value(value).context("invalid Borrow logs")?;
            if logs.is_empty() {
                self.rpc
                    .record_empty_log_chunk(self.protocol.as_str(), from, to);
            }
            for log in logs {
                if !self.addresses.contains(&log.address()) || log.removed {
                    continue;
                }
                let block = log
                    .block_number
                    .filter(|block| (from..=to).contains(block))
                    .context("Borrow log outside requested range")?;
                let borrower =
                    decode_borrow(self.protocol, &log).context("invalid Borrow event")?;
                chunk.borrowers.push(borrower);
                chunk.events.push((block, borrower));
            }
        }
        Ok(chunk)
    }

    async fn scan(
        &self,
        store: &Store,
        from: u64,
        to: u64,
        progress: bool,
        size: ChunkSize,
    ) -> Result<()> {
        self.scan_with(store, from, to, progress, size, |from, to| {
            self.borrow_logs(from, to)
        })
        .await
    }

    async fn scan_with<F: Future<Output = Result<BorrowChunk>>>(
        &self,
        store: &Store,
        from: u64,
        to: u64,
        progress: bool,
        size: ChunkSize,
        fetch: impl Fn(u64, u64) -> F,
    ) -> Result<()> {
        self.scan_observed(store, from..=to, progress, size, fetch, |_, _| {})
            .await
    }

    async fn scan_observed<F: Future<Output = Result<BorrowChunk>>>(
        &self,
        store: &Store,
        range: std::ops::RangeInclusive<u64>,
        progress: bool,
        mut size: ChunkSize,
        fetch: impl Fn(u64, u64) -> F,
        mut observe: impl FnMut(u64, &[Address]),
    ) -> Result<()> {
        let (from, to) = (*range.start(), *range.end());
        let mut next = (from <= to).then_some(from);
        let mut pending = FuturesOrdered::new();
        loop {
            // Completed responses waiting on earlier blocks also count against the limit.
            while pending.len() < MAX_IN_FLIGHT
                && let Some(from) = next
            {
                let through = from.saturating_add(size.blocks - 1).min(to);
                next = (through < to).then(|| through + 1);
                let result = fetch(from, through);
                pending.push_back(async move { (from, through, result.await) });
            }
            let Some((from, through, result)) = pending.next().await else {
                return Ok(());
            };
            let chunk = result?;
            self.save(store, from, through, &chunk.borrowers, progress)?;
            observe(through, &chunk.borrowers);
            size.observe(through - from + 1, &chunk);
        }
    }

    fn save(
        &self,
        store: &Store,
        from: u64,
        to: u64,
        borrowers: &[Address],
        progress: bool,
    ) -> Result<()> {
        store.save_borrowers(self.protocol, borrowers, cursor_name(self.protocol), to)?;
        if progress {
            println!(
                "{} blocks {from}–{to}, {} Borrow events",
                self.protocol.as_str(),
                borrowers.len()
            );
        }
        Ok(())
    }

    async fn canary(
        &self,
        store: &Store,
        start: u64,
        head: u64,
        size: &mut ChunkSize,
    ) -> Result<u64> {
        self.canary_with(store, start, head, size, async |from, to| {
            self.borrow_logs(from, to).await
        })
        .await
    }

    async fn canary_with(
        &self,
        store: &Store,
        start: u64,
        head: u64,
        size: &mut ChunkSize,
        mut fetch: impl AsyncFnMut(u64, u64) -> Result<BorrowChunk>,
    ) -> Result<u64> {
        let end = start.saturating_add(CANARY_MAX_BLOCKS - 1).min(head);
        for (mut from, window_end) in ranges(start, end, CANARY_WINDOW) {
            loop {
                let to = from.saturating_add(size.blocks - 1).min(window_end);
                let chunk = fetch(from, to).await?;
                size.observe(to - from + 1, &chunk);
                if !chunk.borrowers.is_empty() {
                    // Every prior block from deployment has been checked in order.
                    self.save(store, start, to, &chunk.borrowers, true)?;
                    return Ok(to);
                }
                if to == window_end {
                    break;
                }
                from = to + 1;
            }
        }
        bail!(
            "{} Borrow canary returned no events in blocks {start}–{end}",
            self.protocol.as_str()
        )
    }
}

fn backfill_target(head: u64, cursor: Option<u64>) -> Option<u64> {
    head.checked_sub(BACKFILL_HEAD_DELAY)
        .filter(|target| cursor.is_none_or(|cursor| cursor < *target))
}

/// Return the total number of unique borrowers stored for this protocol.
pub async fn backfill(archive: &Rpc, store: &Store, protocol: Protocol) -> Result<usize> {
    let head = quantity(&archive.call("eth_blockNumber", json!([])).await?)?;
    let cursor = store.cursor(cursor_name(protocol))?;
    let Some(head) = backfill_target(head, cursor) else {
        return store.borrower_count(protocol);
    };
    let scan = Scan::new(archive, protocol, head).await?;
    let mut size = ChunkSize::default();
    let through = match cursor {
        Some(cursor) => cursor,
        None => {
            let mut start = head;
            for &address in &scan.addresses {
                start = start.min(deployment(archive, address, head).await?);
            }
            println!(
                "{} checking Borrow canary from block {start}",
                protocol.as_str()
            );
            scan.canary(store, start, head, &mut size).await?
        }
    };
    if through < head {
        println!(
            "{} scanning blocks {}–{head}",
            protocol.as_str(),
            through + 1
        );
        scan.scan(store, through + 1, head, true, size).await?;
    }
    store.borrower_count(protocol)
}

pub async fn catch_up(rpc: &Rpc, store: &Store, protocol: Protocol, head: u64) -> Result<()> {
    catch_up_observed(rpc, store, protocol, head, |_, _| {}).await
}

pub(crate) async fn catch_up_observed(
    rpc: &Rpc,
    store: &Store,
    protocol: Protocol,
    head: u64,
    observe: impl FnMut(u64, &[Address]),
) -> Result<()> {
    let through = store
        .cursor(cursor_name(protocol))?
        .context("borrowers need an archive backfill first")?;
    if through <= head {
        let from = through.saturating_sub(CATCH_UP_OVERLAP - 1);
        let scan = Scan::new(rpc, protocol, head).await?;
        scan.scan_observed(
            store,
            from..=head,
            false,
            ChunkSize::default(),
            |from, to| scan.borrow_logs(from, to),
            observe,
        )
        .await?;
    }
    Ok(())
}

// Advance a contiguous live cursor and return every borrower in the logs,
// including borrowers already present in the backfill.
pub(crate) async fn follow_borrows(
    rpc: &Rpc,
    store: &Store,
    protocol: Protocol,
    assets: &[Address],
    from: u64,
    to: u64,
) -> Result<Vec<(u64, Address)>> {
    let scan = Scan {
        rpc,
        protocol,
        addresses: if protocol == Protocol::Venus {
            assets.to_vec()
        } else {
            vec![abi::AAVE_POOL]
        },
        topic: match protocol {
            Protocol::Venus => VToken::Borrow::SIGNATURE_HASH,
            Protocol::Aave => AavePool::Borrow::SIGNATURE_HASH,
        },
    };
    ensure!(!scan.addresses.is_empty(), "no Borrow log markets");
    let chunk = scan.fetch_borrow_logs(from, to, true).await?;
    scan.save(store, from, to, &chunk.borrowers, false)?;
    Ok(chunk.events)
}
