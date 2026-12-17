use super::*;
mod live;
use crate::{
    abi::{AaveV3Liquidator, VenusLiquidator},
    log::Logger,
    notify::{Kind, Notifier},
    stats::now_ms,
};
use alloy::{
    consensus::{SignableTransaction, TxLegacy},
    eips::eip2718::Encodable2718,
    primitives::{B256, U512, keccak256},
    signers::{SignerSync, local::PrivateKeySigner},
    sol,
    sol_types::{SolCall, SolEvent},
};
use anyhow::{Context as _, bail, ensure};
pub(crate) use live::LiveConfig;
use live::{Live, SigningKey};
pub use live::{rebaseline, release_live};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::time::{self, Instant};

sol! {
    event LiquidationExecuted(
        address indexed borrower, address debtAsset, address collateralAsset,
        uint256 repayAmount, uint256 collateralReceived, uint256 flashFee, uint256 profit
    );
}
#[derive(Debug, PartialEq, Eq)]
pub enum Submitted {
    Skipped(Skip),
    Shadow,
    Sent { id: i64, tx_hash: B256 },
}
pub struct Sender {
    pub(crate) logger: Logger,
    notifier: Notifier,
    db: PathBuf,
    stop: PathBuf,
    limits: Limits,
    chain: Option<Chain>,
    live: Option<Live>,
}
#[cfg(test)]
tokio::task_local! {
    static BROADCAST_SEEN: std::cell::Cell<bool>;
}

enum Transport {
    Http(reqwest::Client, reqwest::Url),
    #[cfg(test)]
    Fake(Box<dyn Fn(Value) -> Result<Value> + Send + Sync>),
}
struct Chain {
    transport: Transport,
    key: SigningKey,
    venus: Address,
    aave: Address,
    chain_id: u64,
}

impl Transport {
    fn http(url: reqwest::Url) -> Result<Self> {
        let client = reqwest::Client::builder()
            .no_proxy()
            .retry(reqwest::retry::never())
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(5))
            .build()?;
        Ok(Self::Http(client, url))
    }
    async fn call(&self, method: &str, params: Value) -> Result<Value> {
        #[cfg(test)]
        if method == "eth_sendRawTransaction" {
            // Count across all transports, including any newly constructed endpoint.
            let _ = BROADCAST_SEEN.try_with(|seen| {
                assert!(!seen.replace(true), "second broadcast attempt");
            });
        }
        let body = json!({"jsonrpc":"2.0","id":1,"method":method,"params":params});
        let reply: Value = match self {
            #[cfg(test)]
            Transport::Fake(reply) => {
                let response = reply(body);
                if method == "eth_sendRawTransaction" {
                    // Allow cancellation after delivery but before the reply.
                    tokio::task::yield_now().await;
                }
                response?
            }
            Transport::Http(client, url) => client
                .post(url.clone())
                .json(&body)
                .send()
                .await
                .and_then(|r| r.error_for_status())
                .map_err(|_| anyhow::anyhow!("send transport failed"))?
                .json()
                .await
                .map_err(|_| anyhow::anyhow!("invalid send response"))?,
        };
        ensure!(
            reply["id"] == 1 && reply.get("error").is_none(),
            "send RPC failed"
        );
        reply.get("result").cloned().context("missing send result")
    }
}
impl Chain {
    async fn call(&self, method: &str, params: Value) -> Result<Value> {
        self.transport.call(method, params).await
    }
    async fn nonce(&self) -> Result<u64> {
        quantity(
            &self
                .call(
                    "eth_getTransactionCount",
                    json!([self.key.0.address(), "latest"]),
                )
                .await?,
        )
    }
    fn transaction(&self, c: &Candidate, nonce: u64) -> Result<(Address, TxLegacy)> {
        ensure!(c.debt != crate::trial::VAI, "VAI is record only");
        let min = minimum(c)?;
        let (to, input) = match c.protocol {
            Protocol::Venus => (
                self.venus,
                VenusLiquidator::liquidateCall {
                    vDebt: c.debt,
                    borrower: c.borrower,
                    repayAmount: c.repay,
                    vCollateral: c.collateral,
                    minProfit: min,
                    path: c.path.clone(),
                }
                .abi_encode(),
            ),
            Protocol::Aave => (
                self.aave,
                AaveV3Liquidator::liquidateCall {
                    collateralAsset: c.collateral,
                    debtAsset: c.debt,
                    borrower: c.borrower,
                    repayAmount: c.repay,
                    minProfit: min,
                    path: c.path.clone(),
                }
                .abi_encode(),
            ),
        };
        let tx = TxLegacy {
            chain_id: Some(self.chain_id),
            nonce,
            gas_price: c.gas_price,
            gas_limit: gas_limit(c.gas_used)?,
            to: to.into(),
            input: input.into(),
            ..Default::default()
        };
        Ok((to, tx))
    }
    fn sign(&self, tx: TxLegacy) -> Result<Bytes> {
        let signature = self
            .key
            .0
            .sign_hash_sync(&tx.signature_hash())
            .map_err(|_| anyhow::anyhow!("signing failed"))?;
        Ok(tx.into_signed(signature).encoded_2718().into())
    }
}

pub(super) fn gas_limit(estimate: u64) -> Result<u64> {
    Ok(estimate.checked_mul(6).context("gas overflow")?.div_ceil(5))
}

fn quantity(v: &Value) -> Result<u64> {
    Ok(u64::from_str_radix(
        v.as_str()
            .and_then(|s| s.strip_prefix("0x"))
            .context("invalid quantity")?,
        16,
    )?)
}

// Keep the token amount integral even above the exact range of f64.
pub(super) fn minimum(c: &Candidate) -> Result<U256> {
    let (n, d) = scaled_amount(c.profit, c.gas_usd, c.gross_usd)?;
    // A successful transaction can consume more than its estimate. Cover
    // every gas unit allowed by the transaction, rounding up in token units.
    ensure!(c.gas_used > 0, "zero gas estimate");
    let n = n
        .checked_mul(U512::from(gas_limit(c.gas_used)?))
        .context("minimum profit overflow")?;
    let d = d
        .checked_mul(U512::from(c.gas_used))
        .context("minimum profit denominator overflow")?;
    let result = n.div_ceil(d);
    ensure!(result <= U512::from(U256::MAX), "minimum profit overflow");
    Ok(result.to())
}

pub(super) fn scaled_amount(
    amount: U256,
    numerator: f64,
    denominator: f64,
) -> Result<(U512, U512)> {
    ensure!(
        denominator > 0. && denominator.is_finite() && numerator >= 0. && numerator.is_finite(),
        "invalid ratio"
    );
    fn decimal(value: f64) -> Result<(U512, i32)> {
        let scientific = format!("{value:e}");
        let (digits, exp) = scientific.split_once('e').context("invalid amount")?;
        let fraction = digits.split_once('.').map_or(0, |(_, s)| s.len());
        Ok((
            digits.replace('.', "").parse()?,
            exp.parse::<i32>()? - fraction as i32,
        ))
    }
    let (factor, g) = decimal(numerator)?;
    let (mut d, p) = decimal(denominator)?;
    let scale = U512::from(10)
        .checked_pow(U512::from(g.abs_diff(p)))
        .context("price out of range")?;
    let mut n = U512::from(amount) * factor;
    if g > p {
        n = n.checked_mul(scale).context("numerator out of range")?
    } else {
        d = d.checked_mul(scale).context("denominator out of range")?
    }
    Ok((n, d))
}

impl Sender {
    /// The largest repayment this sender would broadcast; only live sends are capped.
    pub(crate) fn repay_cap_usd(&self) -> Option<f64> {
        self.live.is_some().then_some(self.limits.max_repay_usd)
    }

    pub(crate) fn with_notifier(mut self, notifier: Notifier) -> Self {
        self.notifier = notifier;
        self
    }

    fn report(&self, kind: Kind, id: i64, borrower: Address) {
        if self.notifier.enabled() {
            self.notifier.notify(
                kind,
                &format!("Send {id} {kind:?} borrower {}", records::short(borrower)),
            );
        }
    }

    pub fn shadow(db: &Path, stop_file: &Path, limits: Limits) -> Result<Self> {
        Store::open(db)?;
        Ok(Self {
            logger: Logger::new(&db.with_file_name("logs"), vec![]),
            db: db.into(),
            stop: stop_file.into(),
            limits,
            chain: None,
            live: None,
            notifier: Notifier::default(),
        })
    }
    pub async fn fork(
        url: &str,
        key: PrivateKeySigner,
        venus: Address,
        aave: Address,
        db: &Path,
        stop_file: &Path,
        limits: Limits,
    ) -> Result<Self> {
        let url = reqwest::Url::parse(url).map_err(|_| anyhow::anyhow!("invalid fork endpoint"))?;
        ensure!(
            matches!(url.scheme(), "http" | "https")
                && url
                    .host_str()
                    .and_then(|s| s.trim_matches(['[', ']']).parse::<std::net::IpAddr>().ok())
                    .is_some_and(|ip| ip.is_loopback()),
            "fork requires loopback"
        );
        let transport = Transport::http(url)?;
        Self::connect(
            Chain {
                transport,
                key: SigningKey(key),
                venus,
                aave,
                chain_id: 0,
            },
            db,
            stop_file,
            limits,
        )
        .await
    }
    #[cfg(test)]
    pub(super) async fn fake(
        reply: impl Fn(Value) -> Value + Send + Sync + 'static,
        key: PrivateKeySigner,
        db: &Path,
        stop: &Path,
        limits: Limits,
    ) -> Result<Self> {
        Self::connect(
            Chain {
                transport: Transport::Fake(Box::new(move |body| Ok(reply(body)))),
                key: SigningKey(key),
                venus: Address::ZERO,
                aave: Address::ZERO,
                chain_id: 0,
            },
            db,
            stop,
            limits,
        )
        .await
    }
    async fn connect(mut f: Chain, db: &Path, stop_file: &Path, limits: Limits) -> Result<Self> {
        ensure!(
            f.call("web3_clientVersion", json!([]))
                .await?
                .as_str()
                .is_some_and(|s| s.starts_with("anvil")),
            "fork requires anvil"
        );
        f.chain_id = quantity(&f.call("eth_chainId", json!([])).await?)?;
        let mut sender = Self::shadow(db, stop_file, limits)?;
        sender.chain = Some(f);
        sender.recover().await?;
        Ok(sender)
    }

    fn decide(
        &self,
        db: &Connection,
        c: &mut Candidate,
        head_block: u64,
        now: u64,
        prepared: Option<(&Chain, u64)>,
    ) -> Result<Result<(), Skip>> {
        if self.stop.try_exists()? {
            return Ok(Err(Skip::Stop));
        }
        if let Some(live) = &self.live {
            if live.disabled {
                return Ok(Err(Skip::Disabled));
            }
            if !live.armed(&self.notifier) {
                return Ok(Err(Skip::NotArmed));
            }
        }
        let mut ctx = context(db, now, c.borrower, c.debt)?;
        ctx.head_block = head_block;
        if let Some((chain, nonce)) = prepared {
            let previous = db
                .query_row(
                    "SELECT gas_price, status FROM sends WHERE signer=? AND nonce=?
                 ORDER BY id DESC LIMIT 1",
                    params![chain.key.0.address().as_slice(), i64::try_from(nonce)?],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
                )
                .optional()?;
            if let Some((price, status)) = previous {
                if status == "Released" {
                    let old = price.parse::<u128>()?;
                    let floor = old
                        .checked_add(old.div_ceil(10))
                        .context("price overflow")?;
                    let price = c.gas_price.max(floor);
                    c.gas_usd *= price as f64 / c.gas_price as f64;
                    c.gas_price = price;
                } else if !ctx.in_flight {
                    // A concurrent settlement may have consumed our sampled nonce.
                    return Ok(Err(Skip::Unavailable));
                }
            }
        }
        Ok(gate(&self.limits, c, &ctx).and_then(|()| {
            if self.live.is_some() {
                live_caps(&self.limits, c)?;
            }
            Ok(())
        }))
    }

    fn log_decision(
        &self,
        c: &Candidate,
        mode: SendMode,
        id: Option<i64>,
        skip: Option<Skip>,
        tx: Option<(u64, B256)>,
    ) {
        // A zero id means the INSERT suppressed a duplicate decision.
        if id == Some(0) {
            return;
        }
        self.logger.log(
            "send",
            "decision",
            json!({
                "id": id,
                "mode": mode.as_str(),
                "block": c.state_block,
                "protocol": c.protocol.as_str(),
                "borrower": records::short(c.borrower),
                "status": format!("{:?}", records::decision_status(mode, skip)),
                "reason": skip.map(Skip::as_str),
                "nonce": tx.map(|t| t.0),
                "tx_hash": tx.map(|t| t.1),
                "gas_used": null,
                "estimated_gas": c.gas_used,
                "gross_usd": c.gross_usd,
                "gas_usd": c.gas_usd,
                "failed_gas_usd": null,
            }),
            None,
        );
    }

    /// VAI has no deployed contract yet: gate and record it, never touch the chain.
    fn record_only(&self, db: &Connection, c: &Candidate, head_block: u64) -> Result<Submitted> {
        let now = now_ms();
        let decision = if self.stop.try_exists()? {
            Err(Skip::Stop)
        } else {
            let mut ctx = context(db, now, c.borrower, c.debt)?;
            ctx.head_block = head_block;
            gate(&self.limits, c, &ctx)
        };
        let id = record(db, c, now, SendMode::Shadow, decision.err())?;
        self.log_decision(c, SendMode::Shadow, Some(id), decision.err(), None);
        Ok(match decision {
            Ok(()) => Submitted::Shadow,
            Err(reason) => Submitted::Skipped(reason),
        })
    }

    pub async fn submit(&self, c: Candidate, head_block: u64) -> Result<Submitted> {
        self.submit_with_head(c, || head_block).await
    }

    pub(crate) async fn submit_with_head(
        &self,
        mut c: Candidate,
        head: impl Fn() -> u64,
    ) -> Result<Submitted> {
        let head_block = head();
        let start = Instant::now();
        let mode = if self.live.is_some() {
            SendMode::Live
        } else if self.chain.is_some() {
            SendMode::Fork
        } else {
            SendMode::Shadow
        };
        let unavailable = |c: &Candidate| {
            self.log_decision(c, mode, None, Some(Skip::Unavailable), None);
            Ok(Submitted::Skipped(Skip::Unavailable))
        };
        let mut db = match Connection::open_with_flags(
            &self.db,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
        ) {
            Ok(db) => db,
            Err(_) => return unavailable(&c),
        };
        db.busy_timeout(Duration::from_millis(200))?;
        if c.debt == crate::trial::VAI {
            return self.record_only(&db, &c, head_block);
        }
        // Never hold a SQLite writer lock across RPC. Repeat the gate in the
        // reservation transaction, including STOP, expiry and replacement price.
        let mut simulation = None;
        let prepared = if let (Some(_), Some(f)) = (&self.live, &self.chain) {
            if self
                .decide(&db, &mut c, head_block, now_ms(), None)?
                .is_ok()
            {
                let nonce = f.nonce().await?;
                let mut priced = c.clone();
                let prepared = Some((f, nonce));
                if self
                    .decide(&db, &mut priced, head_block, now_ms(), prepared)?
                    .is_ok()
                {
                    let (to, tx) = f.transaction(&priced, nonce)?;
                    if f.simulate(to, &tx).await {
                        simulation = Some((to, tx));
                    }
                }
                prepared
            } else {
                None
            }
        } else if let Some(f) = &self.chain {
            let nonce = f.nonce().await?;
            let balance = f
                .call("eth_getBalance", json!([f.key.0.address(), "latest"]))
                .await?;
            let balance = balance
                .as_str()
                .and_then(|s| s.parse::<U256>().ok())
                .context("invalid balance")?;
            if f64::from(balance) * c.gas_usd / (c.gas_used as f64 * c.gas_price as f64) > 200. {
                Logger::new(&self.db.with_file_name("logs"), vec![]).log(
                    "send",
                    "balance_above_200_usd",
                    json!({}),
                    None,
                );
            }
            Some((f, nonce))
        } else {
            None
        };
        // Refresh after simulation, before acquiring the writer lock. A lagging
        // send endpoint must never lower the already observed head.
        let head_block = match prepared {
            Some((chain, _)) if simulation.is_some() => {
                head_block.max(quantity(&chain.call("eth_blockNumber", json!([])).await?)?)
            }
            _ => head_block,
        };
        let (chain, id, raw, tx_hash) = {
            let tx = match db.transaction_with_behavior(TransactionBehavior::Immediate) {
                Ok(t) => t,
                Err(_) => return unavailable(&c),
            };
            let now = now_ms();
            // Keep the final gate read and reservation in one writer transaction.
            let decision = self
                .decide(&tx, &mut c, head_block.max(head()), now, prepared)
                .unwrap_or(Err(Skip::Unavailable));
            let decision = decision.and_then(|()| {
                if self.live.is_some()
                    && simulation
                        .as_ref()
                        .is_none_or(|(_, tx)| tx.gas_price != c.gas_price)
                {
                    return Err(Skip::Simulation);
                }
                Ok(())
            });
            let id = match record(&tx, &c, now, mode, decision.err()) {
                Ok(id) => id,
                Err(_) if decision == Err(Skip::Unavailable) => {
                    return unavailable(&c);
                }
                Err(err) => return Err(err),
            };
            if let Err(reason) = decision {
                tx.commit()?;
                self.log_decision(&c, mode, Some(id), Some(reason), None);
                match reason {
                    Skip::Stop => self.notifier.notify(Kind::Stop, "STOP file present"),
                    Skip::DailyLoss => self.notifier.notify(Kind::DailyLoss, "Daily loss limit"),
                    Skip::Failures => self
                        .notifier
                        .notify(Kind::Failures, "Consecutive failure limit"),
                    _ => {}
                }
                if matches!(reason, Skip::NotArmed | Skip::Disabled) {
                    return Ok(Submitted::Shadow);
                }
                return Ok(Submitted::Skipped(reason));
            }
            let Some((f, nonce)) = prepared else {
                tx.commit()?;
                self.log_decision(&c, mode, Some(id), None, None);
                return Ok(Submitted::Shadow);
            };
            // Sign the exact transaction checked by eth_call. Fork tests keep
            // their original path, including intentional on-chain reverts.
            let (to, unsigned) = match simulation {
                Some(checked) => checked,
                None => f.transaction(&c, nonce)?,
            };
            let raw = f.sign(unsigned)?;
            let hash = keccak256(&raw);
            tx.execute(
                "UPDATE sends SET nonce=?,tx_hash=?,signer=?,target=?,latency_ms=? WHERE id=?",
                params![
                    i64::try_from(nonce)?,
                    hash.as_slice(),
                    f.key.0.address().as_slice(),
                    to.as_slice(),
                    i64::try_from(start.elapsed().as_millis())?,
                    id
                ],
            )?;
            tx.commit()?;
            self.log_decision(&c, mode, Some(id), None, Some((nonce, hash)));
            (f, id, raw, hash)
        };
        let result = chain
            .call("eth_sendRawTransaction", json!([raw]))
            .await
            .and_then(|hash| {
                ensure!(hash == json!(tx_hash), "unexpected transaction hash");
                Ok(())
            });
        // A transport error cannot establish whether the node accepted the send.
        self.report(
            if result.is_ok() {
                Kind::Sent
            } else {
                Kind::Unknown
            },
            id,
            c.borrower,
        );
        if self.live.is_some() && result.is_err() {
            records::unknown(&db, &self.logger, id)?;
        }
        result?;
        Ok(Submitted::Sent { id, tx_hash })
    }
    async fn check(&self, id: i64, recover: bool) -> Result<Option<Status>> {
        let f = self.chain.as_ref().context("signing transport required")?;
        let db = Connection::open(&self.db)?;
        let signer = f.key.0.address();
        let passed = if recover {
            let (_, _, nonce) = stuck(&db)?.context("no unresolved send")?;
            f.nonce().await? > nonce
        } else {
            false
        };
        let Some((status, borrower)) =
            resolve(&db, &self.logger, &f.transport, id, signer, false).await?
        else {
            if passed {
                release(&db, id)?;
                return Ok(Some(Status::Released));
            }
            return Ok(None);
        };
        self.report(
            if status == Status::Success {
                Kind::Success
            } else {
                Kind::Failed
            },
            id,
            borrower,
        );
        Ok(Some(status))
    }
    /// Settle a send that timed out as `Unknown`, once its receipt appears. This only
    /// reads the chain. Sends left over from before a restart stay with the operator.
    pub(crate) async fn recheck(&self) -> Result<Option<Status>> {
        if self.live.as_ref().is_none_or(|live| live.disabled) {
            return Ok(None);
        }
        let unknown = Connection::open(&self.db)?
            .query_row("SELECT id FROM sends WHERE status='Unknown'", [], |r| {
                r.get(0)
            })
            .optional()?;
        match unknown {
            Some(id) => self.check(id, false).await,
            None => Ok(None),
        }
    }
    pub async fn settle(&self, id: i64) -> Result<Status> {
        let poll = async {
            loop {
                match self.check(id, false).await {
                    Ok(Some(status)) => return Ok(status),
                    Ok(None) => {}
                    Err(err) if self.live.is_none() => return Err(err),
                    Err(_) => {} // Read-only retry. Never repeat a broadcast.
                }
                time::sleep(Duration::from_millis(250)).await;
            }
        };
        match time::timeout(Duration::from_millis(self.limits.receipt_timeout_ms), poll).await {
            Ok(result) => result,
            _ => {
                ensure!(self.chain.is_some(), "signing transport required");
                records::unknown(&Connection::open(&self.db)?, &self.logger, id)?;
                self.notifier
                    .notify(Kind::Unknown, &format!("Send {id} Unknown"));
                Ok(Status::Unknown)
            }
        }
    }
    pub async fn recover(&self) -> Result<()> {
        if let Some((id, _, _)) = stuck(&Connection::open(&self.db)?)? {
            self.check(id, self.live.is_none()).await?;
        }
        Ok(())
    }
}

// A missing receipt can be charged only after manual confirmation of a consumed nonce.
async fn resolve(
    db: &Connection,
    logger: &Logger,
    rpc: &Transport,
    id: i64,
    signer: Address,
    manual: bool,
) -> Result<Option<(Status, Address)>> {
    let (hash, target, borrower, gas, estimate, live) = db.query_row(
        "SELECT tx_hash,target,borrower,gas_usd,estimated_gas,mode='live' FROM sends
             WHERE id=? AND signer=? AND status IN ('Pending','Unknown')",
        params![id, signer.as_slice()],
        |r| {
            Ok((
                B256::new(r.get(0)?),
                Address::new(r.get(1)?),
                Address::new(r.get(2)?),
                r.get::<_, f64>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, bool>(5)?,
            ))
        },
    )?;
    let receipt = rpc.call("eth_getTransactionReceipt", json!([hash])).await?;
    let missing = receipt.is_null();
    if missing && !manual {
        return Ok(None);
    }
    ensure!(
        gas.is_finite() && gas > 0. && estimate > 0,
        "invalid gas estimate"
    );
    let limit = gas_limit(estimate.try_into()?)?;
    let (used, code) = if missing {
        println!(
            "Send {id}: nonce consumed without receipt (replacement or unknown). Counting a failure at maximum gas ({limit} units, {:.6} USD).",
            gas * limit as f64 / estimate as f64
        );
        (limit, 0)
    } else {
        if live || receipt.get("transactionHash").is_some() {
            ensure!(
                receipt["transactionHash"] == json!(hash),
                "receipt hash mismatch"
            );
        }
        (
            quantity(&receipt["gasUsed"])?,
            quantity(&receipt["status"])?,
        )
    };
    ensure!(used > 0 && used <= limit, "invalid gas used");
    let (status, profit, loss) = match code {
        0 => (
            Status::Reverted,
            None,
            Some(gas * used as f64 / estimate as f64),
        ),
        1 => {
            let event = receipt["logs"]
                .as_array()
                .context("missing logs")?
                .iter()
                .find_map(|log| {
                    if serde_json::from_value::<Address>(log["address"].clone()).ok()? != target {
                        return None;
                    }
                    let topics: Vec<B256> = serde_json::from_value(log["topics"].clone()).ok()?;
                    let data: Bytes = serde_json::from_value(log["data"].clone()).ok()?;
                    LiquidationExecuted::decode_raw_log_validate(topics, &data)
                        .ok()
                        .filter(|e| e.borrower == borrower)
                })
                .context("missing liquidation event")?;
            (Status::Success, Some(event.profit.to_string()), None)
        }
        _ => bail!("invalid receipt status"),
    };
    let changed = db.execute(
        "UPDATE sends SET status=?,gas_used=?,profit=?,failed_gas_usd=?,reason=?
             WHERE id=? AND status IN ('Pending','Unknown')",
        params![
            format!("{status:?}"),
            (!missing).then_some(i64::try_from(used)?),
            profit,
            loss,
            missing.then_some("nonce consumed without receipt; maximum gas charged"),
            id
        ],
    )?;
    ensure!(changed == 1, "send already resolved");
    records::outcome(db, logger, id, status);
    Ok(Some((status, borrower)))
}
