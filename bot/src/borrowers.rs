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
use serde_json::{Value, json};

mod accounts;
pub use accounts::{Account, Position, load_accounts};

#[cfg(test)]
mod tests;

const CHUNK: u64 = 50_000;
const CANARY_BLOCKS: u64 = 1_000_000;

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

fn cursor_name(protocol: Protocol) -> &'static str {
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

    async fn borrow_logs(&self, from: u64, to: u64) -> Result<Vec<Address>> {
        let mut pending = vec![(from, to)];
        let mut borrowers = Vec::new();
        while let Some((from, to)) = pending.pop() {
            let result = self
                .rpc
                .call(
                    "eth_getLogs",
                    json!([{
                        "address": self.addresses, "topics": [self.topic],
                        "fromBlock": format!("{from:#x}"), "toBlock": format!("{to:#x}"),
                    }]),
                )
                .await;
            let value = match result {
                Err(RpcError::Range) if from < to => {
                    let mid = from + (to - from) / 2;
                    pending.extend([(mid + 1, to), (from, mid)]);
                    continue;
                }
                result => result.with_context(|| format!("Borrow logs for blocks {from}–{to}"))?,
            };
            let logs: Vec<Log> = serde_json::from_value(value).context("invalid Borrow logs")?;
            for log in logs {
                ensure!(
                    self.addresses.contains(&log.address())
                        && log
                            .block_number
                            .is_some_and(|block| (from..=to).contains(&block)),
                    "Borrow log outside requested filter"
                );
                borrowers.push(decode_borrow(self.protocol, &log).context("invalid Borrow event")?);
            }
        }
        Ok(borrowers)
    }

    async fn scan(&self, store: &Store, from: u64, to: u64, progress: bool) -> Result<()> {
        for (from, to) in ranges(from, to, CHUNK) {
            let borrowers = self.borrow_logs(from, to).await?;
            self.save(store, from, to, &borrowers, progress)?;
        }
        Ok(())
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

    async fn canary(&self, store: &Store, start: u64, head: u64) -> Result<u64> {
        let end = start.saturating_add(CANARY_BLOCKS - 1).min(head);
        for (from, to) in ranges(start, end, CHUNK) {
            let borrowers = self.borrow_logs(from, to).await?;
            if !borrowers.is_empty() {
                self.save(store, start, to, &borrowers, true)?;
                return Ok(to);
            }
        }
        bail!(
            "{} Borrow canary returned no events in blocks {start}–{end}",
            self.protocol.as_str()
        )
    }
}

/// Return the total number of unique borrowers stored for this protocol.
pub async fn backfill(archive: &Rpc, store: &Store, protocol: Protocol) -> Result<usize> {
    let head = quantity(&archive.call("eth_blockNumber", json!([])).await?)?;
    let cursor = store.cursor(cursor_name(protocol))?;
    if cursor.is_some_and(|cursor| cursor >= head) {
        ensure!(
            cursor == Some(head),
            "archive head is behind the borrower cursor"
        );
        return store.borrower_count(protocol);
    }
    let scan = Scan::new(archive, protocol, head).await?;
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
            scan.canary(store, start, head).await?
        }
    };
    if through < head {
        println!(
            "{} scanning blocks {}–{head}",
            protocol.as_str(),
            through + 1
        );
        scan.scan(store, through + 1, head, true).await?;
    }
    store.borrower_count(protocol)
}

pub async fn catch_up(rpc: &Rpc, store: &Store, protocol: Protocol, head: u64) -> Result<()> {
    let through = store
        .cursor(cursor_name(protocol))?
        .context("borrowers need an archive backfill first")?;
    if through < head {
        Scan::new(rpc, protocol, head)
            .await?
            .scan(store, through + 1, head, false)
            .await?;
    }
    Ok(())
}
