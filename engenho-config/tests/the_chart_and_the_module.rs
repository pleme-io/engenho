//! What a setting is called and what it may be is written in four places: the
//! daemon, the option of the module, the value of the chart, and the spec.

use std::collections::BTreeMap;
use std::path::PathBuf;

use engenho_config::{NetworkingConfig, TieredConfig as _};
use serde_json::Value;

const SETTINGS: [(&str, &str, [&str; 2]); 5] = [
    ("native_pods", "nativePods", ["host", "own"]),
    ("policy", "policy", ["computed", "enforce"]),
    ("policy_covers", "policyCovers", ["selected", "all"]),
    ("pod_names", "podNames", ["system", "none"]),
    ("pod_link", "podLink", ["engenho", "cni"]),
];

fn read(file: &str) -> String {
    let at = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join(file);
    std::fs::read_to_string(&at).unwrap_or_else(|why| panic!("{}: {why}", at.display()))
}

#[test]
fn every_setting_of_the_network_of_a_pod_is_turned_from_the_chart_and_starts_where_nothing_changes()
{
    let chart: Value =
        serde_norway::from_str(&read("charts/engenho/values.yaml")).expect("the chart's values");
    let turned: BTreeMap<String, Value> =
        serde_json::from_value(chart["config"]["file"]["data"]["networking"].clone())
            .expect("the chart turns the network of a pod");
    let named: Vec<&str> = SETTINGS.iter().map(|(setting, ..)| *setting).collect();
    let mut sorted = named.clone();
    sorted.sort_unstable();
    assert_eq!(turned.keys().collect::<Vec<_>>(), sorted);

    let starts = serde_json::to_value(NetworkingConfig::prescribed_default()).expect("a value");
    let (module, spec) = (
        read("nix/typed-config.nix"),
        read("spec/shiyou/scale/scale.b"),
    );
    for (setting, option, ways) in SETTINGS {
        assert_eq!(
            starts[setting], ways[0],
            "{setting}: the daemon starts there"
        );
        assert_eq!(turned[setting], ways[0], "{setting}: so does the chart");
        for way in ways.into_iter().chain(["neither"]) {
            let mut with = starts.clone();
            with[setting] = way.into();
            let read = serde_json::from_value::<NetworkingConfig>(with);
            assert_eq!(read.is_ok(), way != "neither", "{setting}: {way}");
        }
        let [first, second] = ways;
        let declared =
            format!("      {option} = optional (types.enum [ \"{first}\" \"{second}\" ])\n");
        assert!(module.contains(&declared), "the module: {declared}");
        let written = format!("        {setting} = cfg.networking.{option};\n");
        assert!(module.contains(&written), "the module: {written}");
        let promised = spec
            .split_once(&format!("        :{setting},\n"))
            .and_then(|(_, rest)| rest.split_once(']'))
            .is_some_and(|(row, _)| row.contains(&format!("%w[{first} {second}")));
        assert!(promised, "the spec: {setting}");
    }
}
