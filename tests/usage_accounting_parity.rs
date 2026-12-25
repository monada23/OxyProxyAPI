use oxyproxy_api::usage::parse_provider;
use serde_json::Value;

#[test]
fn provider_accounting_preserves_pinned_token_media_tool_and_cost_observations() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/ledger-usage.json")).unwrap();
    for case in fixture["cases"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        let detail = parse_provider(case["provider"].as_str().unwrap(), &case["input"])
            .unwrap_or_else(|| panic!("{name}: usage detail missing"));
        for field in [
            "token_breakdown",
            "image_count",
            "tool_usage_details",
            "cost_details",
        ] {
            assert_eq!(detail[field], case[field], "{name}: {field}");
        }
        for (field, expected) in case["details"].as_object().unwrap() {
            if field == "upstream_service_tier" {
                assert_eq!(
                    detail[field].as_str().unwrap_or(""),
                    expected.as_str().unwrap(),
                    "{name}: {field}"
                );
            } else {
                assert_eq!(&detail[field], expected, "{name}: {field}");
            }
        }
    }
}
