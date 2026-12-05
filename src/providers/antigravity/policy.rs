use super::*;

#[derive(Default, Debug, PartialEq, Eq)]
pub(crate) struct Policy {
    pub credential_terminal: bool,
    pub request_terminal: bool,
}

pub(super) fn details(value: &Value) -> impl Iterator<Item = &Value> {
    value
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_else(|| std::slice::from_ref(value))
        .iter()
        .flat_map(|object| {
            ["/error/details", "/response/error/details", "/details"]
                .into_iter()
                .filter_map(move |path| object.pointer(path).and_then(Value::as_array))
                .flatten()
        })
        .filter(|detail| detail["@type"] == "type.googleapis.com/google.rpc.ErrorInfo")
}

pub(crate) fn classify(value: &Value) -> Policy {
    let mut policy = Policy::default();
    for detail in details(value) {
        let reason = detail["reason"].as_str().unwrap_or("").trim();
        let credential = [
            "ACCOUNT_SUSPENDED",
            "SERVICE_SUSPENDED",
            "USER_SUSPENDED",
            "ACCOUNT_DISABLED",
            "USER_DISABLED",
            "PROJECT_DISABLED",
            "GEMINI_ENTERPRISE_LICENSE_NOT_VALID",
            "GEMINI_ENTERPRISE_LICENSE_REQUIRED",
            "INELIGIBLE_ACCOUNT",
            "INELIGIBLE_BYOM_DOWNGRADE",
            "ACCOUNT_NOT_ELIGIBLE_FOR_FREE_TIER",
            "BILLING_DISABLED",
            "CONSUMER_INVALID",
            "SERVICE_DISABLED",
            "API_KEY_INVALID",
            "INVALID_API_KEY",
            "AUTH_FAILED",
            "UNAUTHENTICATED",
            "ACCESS_TOKEN_EXPIRED",
            "SECURITY_POLICY_VIOLATED",
            "ACCOUNT_STATE_INVALID",
            "USER_PROJECT_DENIED",
        ]
        .into_iter()
        .chain(super::retry::HARD.iter().copied())
        .any(|known| reason.eq_ignore_ascii_case(known));
        let request = [
            "UNSUPPORTED_CLIENT",
            "AI_POLICY_REQUIRED",
            "AI_POLICY_SOFT_BLOCK_BANNER",
            "AI_POLICY_SOFT_BLOCK_CLI",
        ]
        .iter()
        .any(|known| reason.eq_ignore_ascii_case(known));
        let both = ["TOS_VIOLATION", "VALIDATION_REQUIRED"]
            .iter()
            .any(|known| reason.eq_ignore_ascii_case(known));
        let suspended = detail
            .pointer("/metadata/service_suspended_enforcement_id")
            .and_then(Value::as_str)
            .is_some_and(|value| !value.trim().is_empty());
        policy.credential_terminal |= credential || both || suspended;
        policy.request_terminal |= request || both;
    }
    policy
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn policy_scope_matches_pinned_go() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/compat/gemini/policy-grounding.json"
        ))
        .unwrap();
        for case in fixture["policy"].as_array().unwrap() {
            let actual = classify(&case["input"]);
            assert_eq!(
                actual.credential_terminal, case["credential_terminal"],
                "{case}"
            );
            assert_eq!(actual.request_terminal, case["request_terminal"], "{case}");
        }
    }
}
