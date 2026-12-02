//! The example builds against the `v0.1.0` release crates (Req 1.1, 1.3).

use aeron_cluster::node::ClusterNodeConfig;
use aeron_cluster::ClusteredService;
use aeron_cluster_client::{AeronCluster, AeronClusterContext};

#[test]
fn release_crates_resolve() {
    fn assert_service<T: ClusteredService + ?Sized>() {}
    assert_service::<dyn ClusteredService>();
    let ctx = AeronClusterContext::default();
    assert!(ctx.ingress_channel.starts_with("aeron:udp"));
    let _ = std::mem::size_of::<AeronCluster<'static>>();
    let _ = std::any::type_name::<ClusterNodeConfig>();
}
