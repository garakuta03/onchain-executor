//! Local CSV exports and send reports.
use super::*;
use alloy::primitives::{U256, hex};
use rusqlite::types::ValueRef;
use std::{
    fs::OpenOptions,
    io::{self, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
};

pub enum Report {
    Sends {
        live_only: bool,
        include_shadow: bool,
    },
    Monthly,
}

fn year_bounds(store: &Store, year: u16) -> Result<(i64, i64)> {
    ensure!((1000..=9999).contains(&year), "expected a four-digit year");
    bounds(store, &format!("{year}-01-01"), &format!("{year}-12-31"))
}

pub fn export(db: &Path, year: u16, out: Option<&Path>, report: Report) -> Result<()> {
    let store = Store::open_readonly(db)?;
    let range = year_bounds(&store, year)?;
    let output: Box<dyn Write> = match out {
        Some(path) => Box::new(
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(path)?,
        ),
        None => Box::new(io::stdout().lock()),
    };
    let mut writer = io::BufWriter::new(output);
    match report {
        Report::Sends {
            live_only,
            include_shadow,
        } => sends(&store, range, live_only, include_shadow, &mut writer)?,
        Report::Monthly => {
            csv(&mut writer, COLUMNS.map(|(name, _)| name))?;
            for row in months(&store, range, year)? {
                let values = serde_json::to_value(row)?;
                csv(
                    &mut writer,
                    COLUMNS.map(|(name, _)| match &values[name] {
                        serde_json::Value::String(s) => s.clone(),
                        serde_json::Value::Null => String::new(),
                        v => v.to_string(),
                    }),
                )?;
            }
        }
    }
    Ok(writer.flush()?)
}

fn csv(out: &mut impl Write, fields: impl IntoIterator<Item = impl AsRef<str>>) -> io::Result<()> {
    for (i, field) in fields.into_iter().enumerate() {
        if i != 0 {
            out.write_all(b",")?;
        }
        let s = field.as_ref();
        if s.contains([',', '"', '\r', '\n']) {
            write!(out, "\"{}\"", s.replace('"', "\"\""))?;
        } else {
            out.write_all(s.as_bytes())?;
        }
    }
    out.write_all(b"\n")
}

const DATA: [(&str, &str); 7] = [
    ("opportunities", "opened_ms"),
    ("trials", "started_ms"),
    ("sends", "created_ms"),
    ("actual_liquidations", "block_time_ms"),
    ("gaps", "from_ms"),
    ("price_history", "observed_ms"),
    ("runs", "started_ms"),
];

pub fn data(db: &Path, from: &str, to: &str, out: &Path) -> Result<()> {
    let store = Store::open_readonly(db)?;
    let (start, end) = bounds(&store, from, to)?;
    std::fs::create_dir_all(out)?;
    for (table, _) in DATA {
        ensure!(
            !out.join(format!("{table}.csv")).try_exists()?,
            "{table}.csv already exists"
        );
    }
    let tx = store.connection().unchecked_transaction()?;
    for (table, time) in DATA {
        let mut stmt = tx.prepare(&format!(
            "SELECT * FROM {table} WHERE {time}>=? AND {time}<?"
        ))?;
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(out.join(format!("{table}.csv")))?;
        let mut writer = io::BufWriter::new(file);
        stream(&mut stmt, [start, end], &mut writer)?;
        writer.flush()?;
    }
    tx.commit()?;
    Ok(())
}

fn fee(row: &Row<'_>) -> Result<Option<U256>> {
    let Some(used) = row.get::<_, Option<i64>>("gas_used")? else {
        return Ok(None);
    };
    let price = row.get::<_, String>("gas_price_wei")?.parse::<u128>()?;
    Ok(Some(U256::from(u64::try_from(used)?) * U256::from(price)))
}

fn bnb(wei: U256) -> String {
    let digits = format!("{wei:019}");
    let (whole, fraction) = digits.split_at(digits.len() - 18);
    format!("{whole}.{fraction}")
        .trim_end_matches('0')
        .trim_end_matches('.')
        .into()
}

fn sends(
    store: &Store,
    (start, end): (i64, i64),
    live_only: bool,
    include_shadow: bool,
    out: &mut impl Write,
) -> Result<()> {
    let mut stmt = store.connection().prepare(
        "SELECT id, strftime('%Y-%m-%dT%H:%M:%f+09:00',created_ms/1000.0,'unixepoch','+9 hours') AS time_jst,
        strftime('%Y-%m-%dT%H:%M:%fZ',created_ms/1000.0,'unixepoch') AS time_utc,
        mode,status,reason,protocol,borrower,debt AS debt_asset,collateral AS collateral_asset,
        repay AS repay_raw,block,nonce,tx_hash,signer,target,gas_used,gas_price AS gas_price_wei,
        NULL AS gas_fee_bnb,failed_gas_usd,gross_usd AS estimated_gross_usd,gas_usd AS estimated_gas_usd,
        profit AS profit_raw,debt AS profit_token,latency_ms
        FROM sends WHERE created_ms>=?1 AND created_ms<?2 AND (NOT ?3 OR mode='live')
        AND (?4 OR (mode!='shadow' AND status!='Shadow')) ORDER BY id")?;
    stream(
        &mut stmt,
        params![start, end, live_only, include_shadow],
        out,
    )
}

fn stream(
    stmt: &mut rusqlite::Statement<'_>,
    args: impl Params,
    out: &mut impl Write,
) -> Result<()> {
    csv(out, stmt.column_names())?;
    let mut rows = stmt.query(args)?;
    while let Some(row) = rows.next()? {
        let mut fields = Vec::new();
        for (i, name) in row.as_ref().column_names().enumerate() {
            fields.push(match row.get_ref(i)? {
                ValueRef::Null if name == "gas_fee_bnb" => fee(row)?.map(bnb).unwrap_or_default(),
                ValueRef::Null => String::new(),
                ValueRef::Integer(n) => n.to_string(),
                ValueRef::Real(n) => n.to_string(),
                ValueRef::Text(s) => std::str::from_utf8(s)?.to_owned(),
                ValueRef::Blob(b) => hex::encode_prefixed(b),
            });
        }
        csv(out, fields)?;
    }
    Ok(())
}

const COLUMNS: [(&str, &str); 9] = [
    ("month", "JST decision month (YYYY-MM)"),
    (
        "live_sent",
        "Live attempts including Pending, Unknown and Released",
    ),
    ("success", "Live Success rows"),
    ("reverted", "Live Reverted rows"),
    ("unknown", "Live Unknown rows"),
    (
        "failed_gas_bnb",
        "Exact gas fees for live reverts in BNB (decimal string)",
    ),
    (
        "failed_gas_usd",
        "Stored live revert gas estimates using decision-time prices, not accounting values",
    ),
    (
        "estimated_profit_usd",
        "Live Success gross minus gas, decision-time USD estimates, not accounting values",
    ),
    ("shadow_would_send", "Shadow status in shadow or live mode"),
];

#[derive(Serialize, Default)]
pub(crate) struct Month {
    month: String,
    live_sent: u64,
    success: u64,
    reverted: u64,
    unknown: u64,
    failed_gas_bnb: Option<String>,
    failed_gas_usd: Option<f64>,
    estimated_profit_usd: Option<f64>,
    shadow_would_send: u64,
}

#[derive(Default)]
struct Totals {
    row: Month,
    wei: Option<U256>,
}

fn aggregate(store: &Store, (start, end): (i64, i64)) -> Result<[Totals; 12]> {
    let mut totals: [Totals; 12] = Default::default();
    let mut stmt = store.connection().prepare(
        "SELECT CAST(strftime('%m',created_ms/1000.0,'unixepoch','+9 hours') AS INTEGER),
         status,gas_used,gas_price AS gas_price_wei,failed_gas_usd,gross_usd-gas_usd
         FROM sends WHERE created_ms>=? AND created_ms<? AND
         (mode='live' OR (mode='shadow' AND status='Shadow')) AND
         status IN ('Shadow','Pending','Success','Reverted','Unknown','Released')",
    )?;
    let mut rows = stmt.query([start, end])?;
    while let Some(r) = rows.next()? {
        let total = &mut totals[usize::from(r.get::<_, u8>(0)?) - 1];
        let m = &mut total.row;
        match r.get::<_, String>(1)?.as_str() {
            "Shadow" => {
                m.shadow_would_send += 1;
                continue;
            }
            "Success" => {
                m.success += 1;
                if let Some(net) = r.get::<_, Option<f64>>(5)? {
                    *m.estimated_profit_usd.get_or_insert(0.) += net;
                }
            }
            "Reverted" => {
                m.reverted += 1;
                if let Some(loss) = r.get::<_, Option<f64>>(4)? {
                    *m.failed_gas_usd.get_or_insert(0.) += loss;
                }
                if let Some(cost) = fee(r)? {
                    *total.wei.get_or_insert(U256::ZERO) += cost;
                }
            }
            "Unknown" => m.unknown += 1,
            "Pending" | "Released" => (),
            _ => continue,
        }
        m.live_sent += 1;
    }
    Ok(totals)
}

impl Totals {
    fn finish(mut self, month: String) -> Month {
        self.row.month = month;
        self.row.failed_gas_bnb = self.wei.map(bnb);
        self.row
    }
}

fn months(store: &Store, range: (i64, i64), year: u16) -> Result<Vec<Month>> {
    Ok(aggregate(store, range)?
        .into_iter()
        .enumerate()
        .map(|(i, t)| t.finish(format!("{year}-{:02}", i + 1)))
        .collect())
}

pub(crate) fn current_month(store: &Store, day: &str) -> Result<Month> {
    let month = &day[..7];
    let (start, end) = bounds(store, &format!("{month}-01"), day)?;
    let index = day[5..7].parse::<usize>()? - 1;
    let mut totals = aggregate(store, (start, end))?;
    Ok(std::mem::take(&mut totals[index]).finish(month.into()))
}

pub(crate) fn summary(store: &Store, year: u16) -> Result<serde_json::Value> {
    let rows = months(store, year_bounds(store, year)?, year)?;
    Ok(serde_json::json!({"rows":rows,"columns":BTreeMap::from(COLUMNS)}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn quotes_only_when_needed() -> Result<()> {
        let mut bytes = Vec::new();
        csv(&mut bytes, ["日本語", "x,y", "a\"b", "a\nb", "c\rd", ""])?;
        assert_eq!(
            String::from_utf8(bytes)?,
            "日本語,\"x,y\",\"a\"\"b\",\"a\nb\",\"c\rd\",\n"
        );
        Ok(())
    }

    fn fixture(store: &Store) -> Result<()> {
        // 2025-01-01 and 2026-01-01 at midnight JST.
        let start = 1_735_657_200_000i64;
        let end = 1_767_193_200_000i64;
        for (time, mode, status) in [
            (start - 1, "live", "Success"),
            (end - 1, "live", "Reverted"),
            (start, "live", "Success"),
            (end, "live", "Success"),
            (start, "shadow", "Shadow"),
            (start, "shadow", "Skipped"),
            (start, "live", "Shadow"),
            (start, "fork", "Success"),
            (start, "live", "Skipped"),
            (start, "live", "Unknown"),
        ] {
            store.connection().execute("INSERT INTO sends(mode,created_ms,block,protocol,borrower,debt,collateral,repay,gas_price,status,estimated_gas,gross_usd,gas_usd)
                VALUES(?,?,10,'Aave',zeroblob(20),X'ab',X'cd','999',?,?,20000,10,1.25)",
                params![mode,time,u128::MAX.to_string(),status])?;
        }
        store.connection().execute_batch("UPDATE sends SET gas_used=21000,failed_gas_usd=0.2 WHERE id=2;
        UPDATE sends SET gas_used=1,gas_price='1',profit='42',nonce=0,tx_hash=X'01',signer=X'02',target=X'03' WHERE id=3;")?;
        Ok(())
    }

    #[test]
    fn jst_bounds_filters_and_exact_fees() -> Result<()> {
        let store = Store::open(":memory:")?;
        fixture(&store)?;
        let range = year_bounds(&store, 2025)?;
        let render = |live, shadow| -> Result<String> {
            let mut out = Vec::new();
            sends(&store, range, live, shadow, &mut out)?;
            Ok(String::from_utf8(out)?)
        };
        let csv = render(false, false)?;
        let rows: Vec<_> = csv.lines().collect();
        assert_eq!(
            rows[0],
            "id,time_jst,time_utc,mode,status,reason,protocol,borrower,debt_asset,collateral_asset,repay_raw,block,nonce,tx_hash,signer,target,gas_used,gas_price_wei,gas_fee_bnb,failed_gas_usd,estimated_gross_usd,estimated_gas_usd,profit_raw,profit_token,latency_ms"
        );
        assert!(rows[1].starts_with("2,2025-12-31T23:59:59.999+09:00,2025-12-31T14:59:59.999Z,"));
        assert!(rows[1].contains(",7145929705339707732730866.756067132440555,"));
        assert!(rows[2].starts_with("3,2025-01-01T00:00:00.000+09:00,2024-12-31T15:00:00.000Z,"));
        assert!(rows[2].ends_with(
            ",0xab,0xcd,999,10,0,0x01,0x02,0x03,1,1,0.000000000000000001,,10,1.25,42,0xab,"
        ));
        assert_eq!(rows[4].split(',').nth(18), Some(""));
        assert_eq!(rows.len(), 6);
        assert!(!csv.to_lowercase().contains("shadow"));
        assert_eq!(render(false, true)?.lines().count(), 9);
        let live = render(true, false)?;
        assert!(!live.contains("fork"));
        assert_eq!(live.lines().count(), 5);
        Ok(())
    }

    #[test]
    fn data_streams_all_tables_with_jst_bounds_and_private_files() -> Result<()> {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("data-{}-{}", std::process::id(), now_ms()));
        let db = dir.join("bot.sqlite");
        let out = dir.join("export");
        let store = Store::open(&db)?;
        fixture(&store)?;
        store.connection().execute_batch(
            "INSERT INTO gaps VALUES
            (1735657199999,1735657200001,NULL,NULL,'before'),
            (1735657200000,1735657200001,NULL,NULL,'start,quoted'),
            (1735829999999,1735830000000,NULL,NULL,'last'),
            (1735830000000,1735830000001,NULL,NULL,'after')",
        )?;
        let export = || data(&db, "2025-01-01", "2025-01-02", &out);
        assert!(data(&db, "2025-02-30", "2025-03-01", &out).is_err());
        export()?;
        for (name, _) in DATA {
            let path = out.join(format!("{name}.csv"));
            assert_eq!(fs::metadata(&path)?.permissions().mode() & 0o777, 0o600);
            assert!(!fs::read_to_string(path)?.is_empty());
        }
        let gaps = fs::read_to_string(out.join("gaps.csv"))?;
        assert_eq!(gaps.lines().count(), 3);
        assert!(gaps.contains("\"start,quoted\""));
        assert!(gaps.contains(",last"));
        let sends = fs::read_to_string(out.join("sends.csv"))?;
        assert!(sends.contains("0xab,0xcd"));
        assert!(sends.contains("shadow"));
        fs::remove_file(out.join("opportunities.csv"))?;
        assert!(export().is_err());
        assert!(!out.join("opportunities.csv").exists());
        assert_eq!(fs::read_to_string(out.join("gaps.csv"))?, gaps);
        drop(store);
        fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[test]
    fn monthly_csv_and_json_match_and_never_overwrite() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("export-{}-{}", std::process::id(), now_ms()));
        fs::create_dir(&dir)?;
        let db = dir.join("bot.sqlite");
        let path = dir.join("monthly.csv");
        fixture(&Store::open(&db)?)?;
        export(&db, 2025, Some(&path), Report::Monthly)?;
        assert!(export(&db, 2026, Some(&path), Report::Monthly).is_err());
        let csv = fs::read_to_string(&path)?;
        let rows: Vec<_> = csv.lines().collect();
        assert_eq!(rows.len(), 13);
        assert_eq!(rows[1], "2025-01,2,1,0,1,,,8.75,2");
        assert_eq!(
            rows[12],
            "2025-12,1,0,1,0,7145929705339707732730866.756067132440555,0.2,,0"
        );
        let data = summary(&Store::open_readonly(db)?, 2025)?;
        assert_eq!(data["rows"][0]["estimated_profit_usd"], 8.75);
        assert_eq!(
            data["rows"][11]["failed_gas_bnb"],
            rows[12].split(',').nth(5).unwrap()
        );
        assert_eq!(data["columns"].as_object().unwrap().len(), 9);
        fs::remove_dir_all(dir)?;
        Ok(())
    }
}
