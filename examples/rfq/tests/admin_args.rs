//! `rfq_admin` argument and user-id resolution (task 7.2; Req 17.1, 17.3).

use rfq_example::admin::{parse_args, AdminArgs};
use rfq_example::local_cluster::INGRESS_ENDPOINTS;

fn args(a: &[&str]) -> Vec<String> {
    a.iter().map(|s| s.to_string()).collect()
}

#[test]
fn user_flag_wins_over_env() {
    assert_eq!(
        parse_args(&args(&["--user", "501"]), Some("500")),
        Ok(AdminArgs {
            user_id: 501,
            ingress_endpoints: INGRESS_ENDPOINTS.into()
        })
    );
}

#[test]
fn env_user_is_the_fallback() {
    assert_eq!(parse_args(&[], Some(" 502 ")).unwrap().user_id, 502);
}

#[test]
fn endpoints_can_be_overridden() {
    let a = parse_args(&args(&["--endpoints", "0=host:1", "--user", "500"]), None).unwrap();
    assert_eq!(a.ingress_endpoints, "0=host:1");
}

#[test]
fn errors() {
    assert!(parse_args(&[], None).unwrap_err().contains("USER_ID"));
    assert!(parse_args(&args(&["--user"]), None).is_err());
    assert!(parse_args(&args(&["--user", "abc"]), None)
        .unwrap_err()
        .contains("number"));
    assert!(parse_args(&args(&["--endpoints"]), Some("500")).is_err());
    assert!(parse_args(&args(&["--verbose"]), Some("500"))
        .unwrap_err()
        .contains("unknown argument"));
}

#[test]
fn default_endpoints_point_at_three_local_members() {
    let parts: Vec<&str> = INGRESS_ENDPOINTS.split(',').collect();
    assert_eq!(parts.len(), 3);
    for (i, p) in parts.iter().enumerate() {
        assert!(p.starts_with(&format!("{i}=localhost:202")), "{p}");
    }
}
