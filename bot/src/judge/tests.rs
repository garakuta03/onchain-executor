use super::*;

fn e18(value: u64) -> U256 {
    U256::from(value) * U256::from(10u64.pow(18))
}

#[test]
fn tiers() {
    assert_eq!(tier(1.09, 1000.0), Tier::Near);
    assert_eq!(tier(1.10, 1000.0), Tier::Far);
    assert_eq!(tier(0.90, f64::NAN), Tier::Ignored);
    assert_eq!(tier(0.90, 19.99), Tier::Ignored);
    assert_eq!(tier(0.90, 20.0), Tier::Near);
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
    assert_eq!(due(331_000, &watch, &[]), vec![key]);
    assert_eq!(due(1001, &watch, &[asset]), vec![key]);
    watch.get_mut(&key).unwrap().tier = Tier::Ignored;
    assert!(due(331_000, &watch, &[]).is_empty());
    assert_eq!(due(1001, &watch, &[asset]), vec![key]);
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
    entry.record_health(1001, None);
    assert_eq!(entry.last_checked_ms, 1001);
    assert_eq!(entry.tier, Tier::Far);
    let mut watch = WatchList::from([(key, entry)]);
    assert_eq!(due(1001, &watch, &[]), vec![key]);
    assert_eq!(due(1002, &watch, &[]), vec![key]);
    let entry = watch.get_mut(&key).unwrap();
    entry.record_health(1002, Some((1.2, 600.0)));
    assert_eq!(entry.last_checked_ms, 1002);
    assert!(!entry.unknown);
    assert!(due(1003, &watch, &[]).is_empty());
}

#[test]
fn periodic_far_checks_are_staggered_and_urgent_checks_come_first() {
    let entry = |tier, unknown| WatchEntry {
        tier,
        last_checked_ms: 1000,
        assets: vec![],
        unknown,
    };
    let near = (Protocol::Venus, Address::repeat_byte(1));
    let unknown = (Protocol::Venus, Address::repeat_byte(2));
    let far_a = (Protocol::Venus, Address::with_last_byte(3));
    let far_b = (Protocol::Venus, Address::with_last_byte(4));
    let watch = WatchList::from([
        (near, entry(Tier::Near, false)),
        (unknown, entry(Tier::Far, true)),
        (far_a, entry(Tier::Far, false)),
        (far_b, entry(Tier::Far, false)),
    ]);
    let early = far_jitter(far_a.1).min(far_jitter(far_b.1));
    assert_ne!(far_jitter(far_a.1), far_jitter(far_b.1));
    assert_eq!(due(301_000 + early, &watch, &[]).len(), 3);
    let checks = due(331_000, &watch, &[]);
    assert!(checks[..2].contains(&near) && checks[..2].contains(&unknown));
    assert!(checks[2..].contains(&far_a) && checks[2..].contains(&far_b));
}

#[test]
fn price_baseline_accumulates_small_moves_and_keeps_missing_prices() {
    let asset = Address::repeat_byte(9);
    let missing = Address::repeat_byte(8);
    let mut baseline = HashMap::from([(asset, U256::from(10000)), (missing, U256::from(20))]);
    assert!(
        update_price_baseline(&mut baseline, &HashMap::from([(asset, U256::from(10006))]))
            .is_empty()
    );
    assert_eq!(baseline[&asset], U256::from(10000));
    assert_eq!(
        update_price_baseline(&mut baseline, &HashMap::from([(asset, U256::from(10011))])),
        vec![asset]
    );
    assert_eq!(baseline[&asset], U256::from(10011));
    assert_eq!(baseline[&missing], U256::from(20));
}
