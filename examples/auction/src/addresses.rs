//! Ports and hosts of the 3-member example cluster.
//!
//! Member `m` uses `204<m+1>0..204<m+1>4` (UDP) and `204<m+1>9` (its dashboard). All members are on
//! localhost, unless `AUCTION_HOSTS` names a host for each: `node0,node1,node2`.
//!
//! The backup uses `2044x` and the standby `2045x`, on the hosts `AUCTION_BACKUP_HOST` and
//! `AUCTION_STANDBY_HOST`.

use std::path::Path;
use std::time::Duration;

use aeron_cluster::node::ClusterBackupConfig;

/// Where the gateway listens.
pub const GATEWAY_PORT: u16 = 20490;
/// Where the standby takes commands.
pub const STANDBY_HTTP_PORT: u16 = 20459;
/// Where the standby serves its state to the dashboards.
const STANDBY_DASHBOARD_PORT: u16 = 20458;
const BACKUP: i32 = 3;
const STANDBY: i32 = 4;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Addresses {
    hosts: Vec<String>,
    backup: String,
    standby: String,
}

impl Default for Addresses {
    fn default() -> Self {
        Self {
            hosts: vec!["localhost".into(); 3],
            backup: "localhost".into(),
            standby: "localhost".into(),
        }
    }
}

impl Addresses {
    pub fn from_env() -> Result<Self, String> {
        let env = |name: &str| std::env::var(name).ok().filter(|v| !v.trim().is_empty());
        let mut addresses = match env("AUCTION_HOSTS") {
            Some(hosts) => Self::parse(&hosts)?,
            None => Self::default(),
        };
        if let Some(host) = env("AUCTION_BACKUP_HOST") {
            addresses.backup = host;
        }
        if let Some(host) = env("AUCTION_STANDBY_HOST") {
            addresses.standby = host;
        }
        Ok(addresses)
    }

    pub fn parse(hosts: &str) -> Result<Self, String> {
        let hosts: Vec<String> = hosts.split(',').map(|h| h.trim().to_string()).collect();
        if hosts.len() != 3 || hosts.iter().any(String::is_empty) {
            return Err("AUCTION_HOSTS needs three hosts: node0,node1,node2".into());
        }
        Ok(Self {
            hosts,
            ..Self::default()
        })
    }

    pub fn host(&self, member: i32) -> &str {
        &self.hosts[member as usize]
    }

    /// `id,ingress,consensus,log,catchup,archive|...`
    pub fn cluster_members(&self) -> String {
        self.join("|", |id, host| {
            let ports = (0..5).map(|p| format!(",{host}:{}", port(id, p)));
            format!("{id}{}", ports.collect::<String>())
        })
    }

    /// `id=host:port,...`
    pub fn ingress_endpoints(&self) -> String {
        self.join(",", |id, host| format!("{id}={host}:{}", port(id, 0)))
    }

    /// `id=host:port,...`
    pub fn dashboards(&self) -> String {
        self.join(",", |id, host| format!("{id}={host}:{}", port(id, 9)))
    }

    /// Where the backup serves its state to the dashboards: `host:port`.
    pub fn backup_dashboard(&self) -> String {
        format!("{}:{}", self.backup, port(BACKUP, 9))
    }

    pub fn standby_dashboard(&self) -> String {
        format!("{}:{STANDBY_DASHBOARD_PORT}", self.standby)
    }

    /// `name=host:port,...`
    pub fn backup_dashboards(&self) -> String {
        format!(
            "backup={},standby={}",
            self.backup_dashboard(),
            self.standby_dashboard()
        )
    }

    /// A backup that copies the cluster to `dir`.
    pub fn backup(&self, dir: &Path) -> ClusterBackupConfig {
        self.follower(BACKUP, &self.backup, dir)
    }

    /// What the standby copies while it follows the cluster.
    pub fn standby(&self, dir: &Path) -> ClusterBackupConfig {
        self.follower(STANDBY, &self.standby, dir)
    }

    pub fn standby_host(&self) -> &str {
        &self.standby
    }

    /// The standby as the only member of a cluster of its own.
    pub fn standby_member(&self) -> String {
        let ports = (0..5).map(|p| format!(",{}:{}", self.standby, port(STANDBY, p)));
        format!("0{}", ports.collect::<String>())
    }

    /// Where clients go once the standby took over.
    pub fn standby_ingress(&self) -> String {
        format!("0={}:{}", self.standby, port(STANDBY, 0))
    }

    fn follower(&self, id: i32, host: &str, dir: &Path) -> ClusterBackupConfig {
        let members = self.join(",", |id, host| format!("{host}:{}", port(id, 1)));
        let mut config = ClusterBackupConfig::new(
            &members,
            dir,
            &format!("{host}:{}", port(id, 1)),
            &format!("{host}:{}", port(id, 3)),
        );
        // The defaults are an hour and 30 seconds; new snapshots and failures show sooner here.
        config.backup_interval = Duration::from_secs(10);
        config.cool_down_interval = Duration::from_secs(2);
        config
    }

    fn join(&self, separator: &str, f: impl Fn(i32, &str) -> String) -> String {
        let parts: Vec<String> = (0..).zip(&self.hosts).map(|(id, h)| f(id, h)).collect();
        parts.join(separator)
    }
}

pub fn port(member: i32, offset: u16) -> u16 {
    20410 + 10 * member as u16 + offset
}

/// Parses the argument of the programs that work on one member.
pub fn member_id(argument: Option<String>) -> Option<i32> {
    argument?.parse().ok().filter(|id| (0..=2).contains(id))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoints_name_the_host_of_each_member() {
        let a = Addresses::parse("a, b,c").unwrap();
        assert_eq!(a.ingress_endpoints(), "0=a:20410,1=b:20420,2=c:20430");
        assert_eq!(a.dashboards(), "0=a:20419,1=b:20429,2=c:20439");
        assert_eq!(
            a.backup_dashboards(),
            "backup=localhost:20449,standby=localhost:20458"
        );
        assert!(a
            .cluster_members()
            .starts_with("0,a:20410,a:20411,a:20412,a:20413,a:20414|1,b:20420,"));
        assert_eq!(a.standby_ingress(), "0=localhost:20450");
        assert!(a.standby_member().starts_with("0,localhost:20450,"));
        let backup = a.backup(Path::new("x"));
        assert_eq!(
            backup.cluster_consensus_endpoints,
            "a:20411,b:20421,c:20431"
        );
        assert_eq!(backup.consensus_endpoint, "localhost:20441");
        assert_eq!(member_id(Some("2".into())), Some(2));
        assert_eq!(member_id(Some("3".into())), None);
        assert!(Addresses::parse("a,b").is_err());
        assert!(Addresses::parse("a,,c").is_err());
    }
}
