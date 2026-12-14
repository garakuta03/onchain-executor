use super::*;

fn e18(value: u64) -> U256 {
    U256::from(value) * U256::from(10u64.pow(18))
}

#[test]
fn tiers() {
    assert_eq!(tier(1.09, 1000.0), Tier::Near);
    assert_eq!(tier(1.10, 1000.0), Tier::Far);
    assert_eq!(tier(0.90, 499.0), Tier::Ignored);
    assert_eq!(tier(0.90, 500.0), Tier::Near);
}

#[test]
fn venus_shortfall_is_below_one() {
    assert!(venus_health(U256::ZERO, e18(10), e18(1000)).unwrap() < 1.0);
    assert_eq!(venus_health(e18(1), U256::ZERO, U256::ZERO), None);
    assert_eq!(venus_health(e18(100), U256::ZERO, e18(1000)), Some(1.10));
    assert_eq!(aave_health(e18(1)), 1.0);
    assert_eq!(aave_health(U256::MAX), f64::INFINITY);
}

#[test]
fn price_moves_of_a_tenth_percent_are_reported() {
    for (price, expected) in [
        (10010, true),
        (10009, false),
        (9990, true),
        (9991, false),
        (0, true),
    ] {
        let asset = Address::repeat_byte(1);
        let prev = HashMap::from([(asset, U256::from(10000))]);
        let now = HashMap::from([(asset, U256::from(price))]);
        assert_eq!(moved_assets(&prev, &now).contains(&asset), expected);
    }
}

#[test]
fn far_accounts_are_due_after_five_minutes_or_on_price_move() {
    let key = (Protocol::Venus, Address::repeat_byte(1));
    let asset = Address::repeat_byte(2);
    let mut watch = WatchList::from([(
        key,
        WatchEntry {
            tier: Tier::Far,
            last_checked_ms: 1000,
            assets: vec![asset],
            unknown: false,
        },
    )]);
    assert!(due(300_999, &watch, &[]).is_empty());
    assert_eq!(due(301_000, &watch, &[]), vec![key]);
    assert_eq!(due(1001, &watch, &[asset]), vec![key]);
    watch.get_mut(&key).unwrap().tier = Tier::Ignored;
    assert!(due(301_000, &watch, &[asset]).is_empty());
    watch.get_mut(&key).unwrap().tier = Tier::Near;
    assert_eq!(due(1001, &watch, &[]), vec![key]);
}

#[test]
fn unknown_account_keeps_previous_tier_and_stays_due() {
    let key = (Protocol::Aave, Address::repeat_byte(1));
    let mut entry = WatchEntry {
        tier: Tier::Far,
        last_checked_ms: 1000,
        assets: vec![],
        unknown: false,
    };
    entry.record_health(None);
    assert_eq!(entry.tier, Tier::Far);
    let watch = WatchList::from([(key, entry)]);
    assert_eq!(due(1001, &watch, &[]), vec![key]);
    assert_eq!(due(1002, &watch, &[]), vec![key]);
}
