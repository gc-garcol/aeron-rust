# aeron-rust

A Rust port of [Aeron](https://github.com/aeron-io/aeron) (Transport, Archive, Cluster), interoperable with
upstream Aeron `1.53.0` at the wire-protocol and file-format level.

| Page | What it covers |
|------|----------------|
| [[Getting Started]] | Adding the crates to a project, running a media driver, publishing and subscribing |
| [[Cluster Guide]] | Running a replicated service with `ClusterNode` and talking to it with `AeronCluster` |
| [[RFQ Example]] | A complete replicated RFQ server: running it, the admin client, how it is built |
| [[Auction Example]] | Live auctions with a web page, OpenTelemetry, a standby and a benchmark |
| [[Releases and Versioning]] | Version policy, upgrading, cutting a release |

Source, issues and the task-level roadmap: [repository](https://github.com/gc-garcol/aeron-rust).
