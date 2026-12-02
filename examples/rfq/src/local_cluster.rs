//! Addresses of the local 3-member RFQ cluster used by the `rfq_node` and `rfq_admin` binaries.
//!
//! Ports `202m0..202m4` for member `m` (0..=2), so the RFQ cluster can run next to the repo's
//! `cluster_node` example, which uses `201m0..201m4`.

/// Member ingress endpoints, `id=host:port,...` (`AeronCluster` format).
pub const INGRESS_ENDPOINTS: &str = "0=localhost:20210,1=localhost:20220,2=localhost:20230";
