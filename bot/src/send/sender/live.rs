use super::*;
use crate::{
    abi::{AAVE_POOL, AaveAddressesProvider, AaveOracle, AavePool, WBNB},
    config::{REPO_ROOT, env_file, server_setting},
};
use std::{fmt, fs, io::Read, os::unix::fs::MetadataExt, sync::Mutex};

sol! {
    function owner() external view returns(address);
    function profitReceiver() external view returns(address);
}

pub(super) struct SigningKey(pub(super) PrivateKeySigner);
impl fmt::Debug for SigningKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SigningKey([redacted])")
    }
}

impl SigningKey {
    fn load(path: &Path) -> Result<Self> {
        // Linux procfs reports the effective uid even under sudo or a service manager.
        let status = fs::read_to_string("/proc/self/status")?;
        let uid = status
            .lines()
            .find(|l| l.starts_with("Uid:"))
            .and_then(|l| l.split_whitespace().nth(2))
            .context("cannot determine effective uid")?
            .parse()?;
        Self::read(path, uid)
    }
    fn read(path: &Path, uid: u32) -> Result<Self> {
        use std::os::fd::AsRawFd;
        ensure!(path.is_file(), "SEND_KEY_FILE must be a regular file");
        let file = fs::File::open(path).context("cannot open SEND_KEY_FILE")?;
        let meta = file.metadata()?;
        ensure!(
            meta.is_file() && meta.nlink() == 1,
            "SEND_KEY_FILE must be a regular file without hard links"
        );
        let actual = fs::read_link(format!("/proc/self/fd/{}", file.as_raw_fd()))?;
        let repo = Path::new(REPO_ROOT).canonicalize()?;
        for root in repo.ancestors() {
            if root == repo || root.join(".git").exists() {
                ensure!(
                    !actual.starts_with(root),
                    "SEND_KEY_FILE must be outside the repository"
                );
            }
        }
        ensure!(
            meta.uid() == uid,
            "SEND_KEY_FILE owner must be the current user"
        );
        ensure!(
            meta.mode() & 0o7177 == 0,
            "SEND_KEY_FILE permissions must be 0600 or stricter"
        );
        let mut bytes = Vec::new();
        file.take(69).read_to_end(&mut bytes)?;
        let line = bytes
            .strip_suffix(b"\r\n")
            .or_else(|| bytes.strip_suffix(b"\n"))
            .unwrap_or(&bytes);
        let hex = line.strip_prefix(b"0x").unwrap_or(line);
        ensure!(
            hex.len() == 64 && hex.iter().all(u8::is_ascii_hexdigit),
            "SEND_KEY_FILE must contain one 32-byte hex key"
        );
        let key = std::str::from_utf8(hex)
            .ok()
            .and_then(|s| s.parse().ok())
            .context("invalid SEND_KEY_FILE key")?;
        Ok(Self(key))
    }
}

fn required<T: std::str::FromStr>(env: &str, name: &str) -> Result<T> {
    server_setting(env, name)?
        .filter(|s| !s.is_empty())
        .and_then(|s| s.parse().ok())
        .with_context(|| format!("missing or invalid {name}"))
}

fn endpoint(env: &str) -> Result<Transport> {
    let raw: String = required(env, "SEND_RPC_URL")?;
    parse_endpoint(&raw)
}
fn parse_endpoint(raw: &str) -> Result<Transport> {
    let url = reqwest::Url::parse(raw).map_err(|_| anyhow::anyhow!("invalid SEND_RPC_URL"))?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host().is_some()
            && !raw.contains(char::is_whitespace)
            && !raw.contains(',')
            && !raw
                .split_once("://")
                .is_some_and(|(_, s)| s.contains("://")),
        "invalid SEND_RPC_URL (one HTTP endpoint required)"
    );
    Transport::http(url)
}

impl Transport {
    async fn verify_chain(&self) -> Result<()> {
        ensure!(
            quantity(&self.call("eth_chainId", json!([])).await?)? == 56,
            "SEND_RPC_URL must serve chain ID 56"
        );
        Ok(())
    }
}

impl Transport {
    async fn count(&self, signer: Address, tag: &str) -> Result<u64> {
        quantity(
            &self
                .call("eth_getTransactionCount", json!([signer, tag]))
                .await?,
        )
    }

    async fn release(&self, db: &Connection, confirm: bool) -> Result<()> {
        self.verify_chain().await?;
        let (id, signer, nonce) = stuck(db)?.context("no unresolved send")?;
        ensure!(
            db.query_row("SELECT mode='live' FROM sends WHERE id=?", [id], |r| r
                .get::<_, bool>(0))?,
            "expected live send"
        );
        let latest = self.count(signer, "latest").await?;
        println!("Send {id}, stored nonce {nonce}, chain nonce {latest}");
        ensure!(latest > nonce, "nonce not consumed");
        ensure!(confirm, "review the nonces and pass --confirm to release");
        let logger = Logger::new(
            &Path::new(db.path().context("missing database path")?).with_file_name("logs"),
            vec![],
        );
        let (status, _) = resolve(db, &logger, self, id, signer, true)
            .await?
            .context("missing outcome")?;
        println!("Send {id} recorded as {status:?}");
        Ok(())
    }

    async fn rebaseline(&self, db: &Connection, signer: Address, confirm: bool) -> Result<()> {
        ensure!(stuck(db)?.is_none(), "unresolved send");
        let old = expected_nonce(db, signer)?.context("no live send for signer")?;
        self.verify_chain().await?;
        let latest = self.count(signer, "latest").await?;
        println!(
            "Signer {signer}, expected nonce {}, chain nonce {latest}",
            old.1
        );
        ensure!(
            self.count(signer, "pending").await? == latest,
            "pending nonce mismatch"
        );
        ensure!(latest > old.1, "expected a forward nonce gap");
        ensure!(
            confirm,
            "review the nonces and pass --confirm to rebaseline"
        );
        let tx = rusqlite::Transaction::new_unchecked(db, TransactionBehavior::Immediate)?;
        ensure!(
            stuck(&tx)?.is_none() && expected_nonce(&tx, signer)? == Some(old),
            "send history changed"
        );
        tx.execute(
            "INSERT OR REPLACE INTO send_baseline(signer,last_id,nonce) VALUES(?,?,?)",
            params![signer.as_slice(), old.0, i64::try_from(latest)?],
        )?;
        tx.commit()?;
        println!("Nonce baseline updated. Restart the bot before arming.");
        Ok(())
    }
}

pub async fn release_live(store: &Store, confirm: bool) -> Result<()> {
    endpoint(&env_file()?)?
        .release(store.connection(), confirm)
        .await
}

pub async fn rebaseline(store: &Store, signer: Address, confirm: bool) -> Result<()> {
    endpoint(&env_file()?)?
        .rebaseline(store.connection(), signer, confirm)
        .await
}

// A manual baseline expires as soon as this signer sends again.
fn expected_nonce(db: &Connection, signer: Address) -> Result<Option<(i64, u64)>> {
    let last = db
        .query_row(
            "SELECT s.id,s.nonce,s.status,b.nonce FROM sends s
         LEFT JOIN send_baseline b ON b.signer=s.signer AND b.last_id=s.id
         WHERE s.mode='live' AND s.signer=? AND s.nonce IS NOT NULL ORDER BY s.id DESC LIMIT 1",
            [signer.as_slice()],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, Option<i64>>(3)?,
                ))
            },
        )
        .optional()?;
    last.map(|(id, n, status, baseline)| {
        ensure!(
            matches!(status.as_str(), "Released" | "Success" | "Reverted"),
            "invalid previous send"
        );
        let next = u64::try_from(n)? + 1;
        let expected = baseline.map(u64::try_from).transpose()?.unwrap_or(next);
        ensure!(expected >= next, "invalid nonce baseline");
        Ok((id, expected))
    })
    .transpose()
}

struct Expected {
    venus: B256,
    aave: B256,
    receiver: Address,
}

impl Chain {
    async fn read<C: SolCall>(&self, to: Address, call: C) -> Result<C::Return> {
        let data = Bytes::from(call.abi_encode());
        let result = self
            .call("eth_call", json!([{"to":to,"data":data},"latest"]))
            .await?;
        let bytes: Bytes = serde_json::from_value(result)
            .ok()
            .context("invalid eth_call data")?;
        C::abi_decode_returns_validate(&bytes)
            .map_err(|_| anyhow::anyhow!("invalid eth_call result"))
    }

    async fn verify(&self, expected: Expected) -> Result<bool> {
        self.transport.verify_chain().await?;
        ensure!(
            self.venus != self.aave && !expected.receiver.is_zero(),
            "distinct liquidators and nonzero SEND_PROFIT_RECEIVER required"
        );
        for (name, to, hash) in [
            ("Venus", self.venus, expected.venus),
            ("Aave", self.aave, expected.aave),
        ] {
            let code: Bytes =
                serde_json::from_value(self.call("eth_getCode", json!([to, "latest"])).await?)
                    .ok()
                    .context("invalid eth_getCode data")?;
            ensure!(!code.is_empty(), "{name} liquidator has no code");
            ensure!(
                keccak256(&code) == hash,
                "{name} liquidator code hash mismatch"
            );
            ensure!(
                self.read(to, ownerCall {})
                    .await
                    .with_context(|| format!("{name} owner lookup failed"))?
                    == self.key.0.address(),
                "{name} owner mismatch"
            );
            ensure!(
                self.read(to, profitReceiverCall {})
                    .await
                    .with_context(|| format!("{name} profit receiver lookup failed"))?
                    == expected.receiver,
                "{name} profit receiver mismatch"
            );
        }
        let balance = self
            .call("eth_getBalance", json!([self.key.0.address(), "latest"]))
            .await?;
        let balance = balance
            .as_str()
            .and_then(|s| s.strip_prefix("0x"))
            .and_then(|s| U256::from_str_radix(s, 16).ok())
            .context("invalid signer balance")?;
        // One million gas at the default 3 Gwei cap.
        ensure!(
            balance >= U256::from(3_000_000_000_000_000u64),
            "signer gas balance below 0.003 BNB"
        );
        let provider = self
            .read(AAVE_POOL, AavePool::ADDRESSES_PROVIDERCall {})
            .await?;
        let oracle = self
            .read(provider, AaveAddressesProvider::getPriceOracleCall {})
            .await?;
        let price = self
            .read(oracle, AaveOracle::getAssetPriceCall { asset: WBNB })
            .await?;
        ensure!(!price.is_zero(), "missing BNB USD price");
        Ok(U512::from(price) * U512::from(balance)
            > U512::from(20_000_000_000u64) * U512::from(10u64.pow(18)))
    }

    pub(super) async fn simulate(&self, to: Address, tx: &TxLegacy) -> bool {
        let request = json!({"from":self.key.0.address(),"to":to,"data":tx.input,
            "gas":format!("{:#x}",tx.gas_limit),"gasPrice":format!("{:#x}",tx.gas_price)});
        self.call("eth_call", json!([request, "latest"]))
            .await
            .ok()
            .and_then(|v| serde_json::from_value::<B256>(v).ok())
            .is_some_and(|v| !v.is_zero())
    }
}

pub(super) struct Live {
    path: PathBuf,
    last_arm: Mutex<(Option<u64>, bool)>,
    pub(super) disabled: bool,
}
impl Live {
    pub(super) fn armed(&self, notifier: &Notifier, now: u64) -> bool {
        let until = expiry(&self.path);
        let armed = arm::active(until, now);
        let mut previous = self.last_arm.lock().unwrap_or_else(|err| err.into_inner());
        // The entire armed window may have elapsed between two candidates.
        if !armed && (previous.1 || (until.is_some() && previous.0 != until)) {
            if let Some(t) = until.filter(|&t| t <= now) {
                arm::log(&self.path.with_file_name("logs"), "expired", Some(t));
            }
            notifier.notify(Kind::ArmExpired, "Live sending disarmed or expired");
        }
        *previous = (until, armed);
        armed
    }
}

pub(crate) struct LiveConfig {
    chain: Chain,
    expected: Expected,
}
impl LiveConfig {
    pub(crate) fn parse(env: &str) -> Result<Self> {
        let chain = Chain {
            transport: endpoint(env)?,
            key: SigningKey::load(&required::<PathBuf>(env, "SEND_KEY_FILE")?)?,
            venus: required(env, "SEND_VENUS_LIQUIDATOR")?,
            aave: required(env, "SEND_AAVE_LIQUIDATOR")?,
            chain_id: 56,
        };
        let expected = Expected {
            venus: required(env, "SEND_VENUS_CODEHASH")?,
            aave: required(env, "SEND_AAVE_CODEHASH")?,
            receiver: required(env, "SEND_PROFIT_RECEIVER")?,
        };
        Ok(Self { chain, expected })
    }
}
impl Sender {
    pub(crate) async fn live(
        config: LiveConfig,
        db: &Path,
        stop: &Path,
        limits: Limits,
        notifier: Notifier,
    ) -> Result<Self> {
        Self::shadow(db, stop, limits)?
            .with_notifier(notifier)
            .start_live(config.chain, config.expected)
            .await
    }

    async fn start_live(mut self, chain: Chain, expected: Expected) -> Result<Self> {
        let warning = chain.verify(expected).await?;
        let signer = chain.key.0.address();
        let db = Connection::open(&self.db)?;
        self.chain = Some(chain);
        let path = self.stop.with_file_name("ARMED");
        let mut live = Live {
            last_arm: Mutex::new((None, expiry(&path).is_some())),
            path,
            disabled: false,
        };
        // An interrupted live attempt requires manual release even if a receipt arrives.
        if let Some((id, who, _)) = stuck(&db)?
            && who == signer
        {
            records::unknown(&db, &self.logger, id)?;
        }
        let chain = self.chain.as_ref().unwrap();
        let nonce = chain.nonce().await?;
        let pending = quantity(
            &chain
                .call("eth_getTransactionCount", json!([signer, "pending"]))
                .await?,
        )?;
        let unresolved = stuck(&db)?.is_some();
        live.disabled = unresolved
            || pending != nonce
            || expected_nonce(&db, signer)?.is_some_and(|(_, expected)| expected != nonce);
        let logger = Logger::new(&self.db.with_file_name("logs"), vec![]);
        if warning {
            logger.log("send", "balance_above_200_usd", json!({}), None);
            self.notifier
                .notify(Kind::BalanceWarning, "Signer balance above $200");
        }
        if live.disabled {
            let reason = if unresolved {
                "Unresolved send"
            } else {
                "Nonce mismatch"
            };
            logger.log(
                "send",
                "live_sending_disabled",
                json!({"reason":reason,"latest":nonce,"pending":pending}),
                None,
            );
            self.notifier.notify(
                Kind::Reconciliation,
                &format!("{reason}. Live sending disabled until restart"),
            );
        }
        db.execute(
            "INSERT OR REPLACE INTO send_live VALUES(1,?,?)",
            params![warning, live.disabled],
        )?;
        self.live = Some(live);
        Ok(self)
    }
}

#[cfg(test)]
#[path = "live_tests.rs"]
mod tests;
