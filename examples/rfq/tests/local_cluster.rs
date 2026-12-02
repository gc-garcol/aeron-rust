//! `rfq_node` helpers (task 7.3; Req 16.1, 16.3).

use rfq_example::local_cluster::*;

#[test]
fn member_ids_are_validated() {
    assert_eq!(parse_member_id(Some("0")), Ok(0));
    assert_eq!(parse_member_id(Some("2")), Ok(2));
    for bad in ["3", "-1", "x", "", "1.0"] {
        let e = parse_member_id(Some(bad)).unwrap_err();
        assert!(e.contains(NODE_USAGE), "{bad}: {e}");
    }
    assert_eq!(parse_member_id(None).unwrap_err(), NODE_USAGE);
}

#[test]
fn members_and_ingress_endpoints_agree() {
    let members: Vec<Vec<&str>> = CLUSTER_MEMBERS
        .split('|')
        .map(|m| m.split(',').collect())
        .collect();
    assert_eq!(members.len(), 3);
    let ingress: Vec<String> = members
        .iter()
        .map(|m| format!("{}={}", m[0], m[1]))
        .collect();
    assert_eq!(ingress.join(","), INGRESS_ENDPOINTS);
    let mut ports: Vec<u16> = members
        .iter()
        .flat_map(|m| {
            m[1..]
                .iter()
                .map(|e| e.rsplit(':').next().unwrap().parse().unwrap())
        })
        .collect();
    assert_eq!(ports.len(), 15);
    ports.sort();
    ports.dedup();
    assert_eq!(ports.len(), 15, "ports are distinct");
    // The repo's cluster_node example uses 20110..=20134; ours must not collide.
    assert!(ports.iter().all(|p| (20210..=20234).contains(p)));
}

#[test]
fn member_dirs_are_separate() {
    assert_ne!(member_dir(0), member_dir(1));
    assert!(member_dir(2).ends_with("rfq-example/member-2"));
}
