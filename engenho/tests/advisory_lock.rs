use toml::{Table, Value};

const LOCK: &str = include_str!("../../Cargo.lock");
const RUSTSEC_2026_0620_FIXED_IN: (u64, u64, u64) = (5, 1, 0);

fn parse(version: &str) -> (u64, u64, u64) {
    let core = version.split(['-', '+']).next().unwrap_or(version);
    let mut parts = core.split('.').map(|p| p.parse::<u64>().expect("numeric version part"));
    (
        parts.next().unwrap_or(0),
        parts.next().unwrap_or(0),
        parts.next().unwrap_or(0),
    )
}

fn locked_versions(name: &str) -> Vec<String> {
    LOCK.parse::<Table>()
        .expect("Cargo.lock parses as TOML")
        .get("package")
        .and_then(Value::as_array)
        .expect("Cargo.lock lists packages")
        .iter()
        .filter_map(Value::as_table)
        .filter(|p| p.get("name").and_then(Value::as_str) == Some(name))
        .filter_map(|p| p.get("version").and_then(Value::as_str).map(str::to_owned))
        .collect()
}

#[test]
fn every_locked_curve25519_dalek_carries_the_rustsec_2026_0620_fix() {
    let versions = locked_versions("curve25519-dalek");
    assert!(!versions.is_empty(), "curve25519-dalek is expected in the lock");
    let vulnerable: Vec<&String> = versions
        .iter()
        .filter(|v| parse(v) < RUSTSEC_2026_0620_FIXED_IN)
        .collect();
    assert!(
        vulnerable.is_empty(),
        "curve25519-dalek {vulnerable:?} is below 5.1.0 (RUSTSEC-2026-0620); trace the puller with `cargo tree -i curve25519-dalek@<version> -e features --all-features`"
    );
}
