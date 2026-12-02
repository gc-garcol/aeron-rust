//! Addresses of the local 3-member RFQ cluster used by the `rfq_node` and `rfq_admin` binaries.
//!
//! Ports `202m0..202m4` for member `m` (0..=2), so the RFQ cluster can run next to the repo's
//! `cluster_node` example, which uses `201m0..201m4`.

/// Member ingress endpoints, `id=host:port,...` (`AeronCluster` format).
pub const INGRESS_ENDPOINTS: &str = "0=localhost:20210,1=localhost:20220,2=localhost:20230";

/// `id,ingress,consensus,log,catchup,archive` per member (upstream `ClusterMember` format).
pub const CLUSTER_MEMBERS: &str = "\
0,localhost:20210,localhost:20211,localhost:20212,localhost:20213,localhost:20214|\
1,localhost:20220,localhost:20221,localhost:20222,localhost:20223,localhost:20224|\
2,localhost:20230,localhost:20231,localhost:20232,localhost:20233,localhost:20234";

/// Usage of the `rfq_node` binary.
pub const NODE_USAGE: &str = "usage: rfq_node <member id 0..=2>";

/// Parses the member id argument (Req 16.3).
pub fn parse_member_id(arg: Option<&str>) -> Result<i32, String> {
    let arg = arg.ok_or_else(|| NODE_USAGE.to_string())?;
    match arg.parse::<i32>() {
        Ok(id) if (0..=2).contains(&id) => Ok(id),
        _ => Err(format!("bad member id '{arg}'\n{NODE_USAGE}")),
    }
}

/// Directory of a member's driver, archive and cluster files (kept across restarts).
pub fn member_dir(member_id: i32) -> std::path::PathBuf {
    std::path::Path::new("target/rfq-example").join(format!("member-{member_id}"))
}
