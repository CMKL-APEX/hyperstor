//! Networks, ports' roles and the lending policy (spec/26-networks.md
//! §29.3, §29.8).

use std::net::IpAddr;

/// What a network carries (D206).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetworkKind {
    /// The map protocol, Raft, the API, mgmt, heartbeats.
    Control,
    /// Client I/O, replication, recovery, backfill.
    Data,
    /// A cluster with one network carries both, as before.
    Both,
}

impl NetworkKind {
    pub fn carries_data(self) -> bool {
        matches!(self, NetworkKind::Data | NetworkKind::Both)
    }

    /// As the map, the API and `hsctl` name it.
    pub fn name(self) -> &'static str {
        match self {
            NetworkKind::Control => "control",
            NetworkKind::Data => "data",
            NetworkKind::Both => "both",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    Tcp,
    Roce,
    Ib,
}

impl Transport {
    /// As the map, the API and `hsctl` name it.
    pub fn name(self) -> &'static str {
        match self {
            Transport::Tcp => "tcp",
            Transport::Roce => "roce",
            Transport::Ib => "ib",
        }
    }
}

/// How a port is recognised as on a network.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NetMatch {
    /// A port with an address in this subnet.
    Subnet { net: IpAddr, prefix: u8 },
    /// An InfiniBand port with this subnet prefix (`fe80:0000:0000:0000`).
    IbSubnet(String),
}

impl NetMatch {
    /// As the map, the API and `hsctl`'s `--match` give it: `subnet
    /// IP/LEN` or `ib PREFIX`.
    pub fn text(&self) -> String {
        match self {
            NetMatch::Subnet { net, prefix } => format!("subnet {net}/{prefix}"),
            NetMatch::IbSubnet(prefix) => format!("ib {prefix}"),
        }
    }
}

/// A network's traffic class for hyperstor (D31): what its sessions'
/// queue pairs send with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Class {
    /// A network on TCP alone has none.
    #[default]
    None,
    /// On InfiniBand, a service level, 0 to 15.
    Ib { service_level: u8 },
    /// On RoCE, a DSCP value, 0 to 63, and a PFC priority, 0 to 7.
    Roce { dscp: u8, priority: u8 },
}

impl Class {
    /// Whether the class is the network's own: any but the default one,
    /// which a port's other traffic is in too. On RoCE the priority
    /// decides: at priority 0 the packets queue with that traffic,
    /// whatever their DSCP value.
    pub fn own(self) -> bool {
        match self {
            Class::None => false,
            Class::Ib { service_level } => service_level != 0,
            Class::Roce { priority, .. } => priority != 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Network {
    pub name: String,
    pub kind: NetworkKind,
    /// D25: plaintext after the handshake.
    pub trusted: bool,
    pub transports: Vec<Transport>,
    /// The class its sessions send in where they move to RDMA.
    pub class: Class,
    pub matches: NetMatch,
}

/// A port's role (D209).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Role {
    /// The host's own traffic; hyperstor's control traffic.
    Host,
    /// A VM switch's uplink.
    Uplink,
    Storage,
    /// A GPU rail: storage only when lent or for GPU-direct.
    Compute,
    /// Storage in its own traffic class beside other traffic.
    Converged,
    /// A pool of VFs for VMs; never hyperstor's.
    Vm,
}

impl Role {
    pub const ALL: [Role; 6] = [
        Role::Host,
        Role::Uplink,
        Role::Storage,
        Role::Compute,
        Role::Converged,
        Role::Vm,
    ];

    /// Hyperstor's data traffic may use the port without a loan.
    pub fn storage_may_use(self) -> bool {
        matches!(self, Role::Storage | Role::Converged)
    }

    /// As the cluster file and `hsctl` spell it.
    pub fn name(self) -> &'static str {
        match self {
            Role::Host => "host",
            Role::Uplink => "uplink",
            Role::Storage => "storage",
            Role::Compute => "compute",
            Role::Converged => "converged",
            Role::Vm => "vm",
        }
    }

    pub fn from_name(s: &str) -> Option<Role> {
        Role::ALL.into_iter().find(|r| r.name() == s)
    }
}

/// When `compute` ports are lent to storage (D209).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Lending {
    Off,
    /// While the port's other traffic stays under the idle threshold for a
    /// dwell and no claim holds it.
    #[default]
    Idle,
    Always,
}

impl Lending {
    pub const ALL: [Lending; 3] = [Lending::Off, Lending::Idle, Lending::Always];

    /// As `hsctl` and the API spell it.
    pub fn name(self) -> &'static str {
        match self {
            Lending::Off => "off",
            Lending::Idle => "idle",
            Lending::Always => "always",
        }
    }

    pub fn from_name(s: &str) -> Option<Lending> {
        Lending::ALL.into_iter().find(|l| l.name() == s)
    }
}

impl Network {
    /// A network as the map and the API give it: kind `control`, `data`
    /// or `both`; `matches` `subnet IP/LEN` or `ib PREFIX`.
    pub fn from_parts(name: &str, kind: &str, trusted: bool, matches: &str) -> Option<Network> {
        let kind = match kind {
            "control" => NetworkKind::Control,
            "data" => NetworkKind::Data,
            "both" => NetworkKind::Both,
            _ => return None,
        };
        let matches = match matches.split_once(' ')? {
            ("subnet", cidr) => {
                let (ip, len) = cidr.split_once('/')?;
                NetMatch::Subnet {
                    net: ip.parse().ok()?,
                    prefix: len.parse().ok()?,
                }
            }
            ("ib", prefix) => NetMatch::IbSubnet(prefix.to_string()),
            _ => return None,
        };
        Some(Network {
            name: name.to_string(),
            kind,
            trusted,
            transports: vec![Transport::Tcp],
            class: Class::None,
            matches,
        })
    }

    /// The `hsctl network set` that gives the network a class of its own,
    /// `N` left for the operator: the whole network, since what
    /// `SetNetwork` takes as given (its kind, its match and its trust)
    /// must be repeated, and a `--trusted` left out would make it
    /// untrusted. None for a network on TCP alone.
    pub fn set_class_command(&self) -> Option<String> {
        let class = match self.class {
            Class::None => return None,
            Class::Ib { .. } => "--service-level N",
            Class::Roce { .. } => "--dscp N --pfc-priority N",
        };
        let transports: Vec<&str> = self.transports.iter().map(|t| t.name()).collect();
        Some(format!(
            "hsctl network set --name {} --kind {} --match \"{}\"{} --transports {} {class}",
            self.name,
            self.kind.name(),
            self.matches.text(),
            if self.trusted { " --trusted" } else { "" },
            transports.join(","),
        ))
    }

    /// The network with its transports and class as the map and the API
    /// give them (13-protocol.md §13.2): `tcp`, `tcp,ib` with a service
    /// level, or `tcp,roce` with a DSCP value and a PFC priority. `tcp`
    /// is always listed; a word that names no transport is passed over.
    pub fn carried_by(
        mut self,
        transports: &str,
        service_level: u32,
        dscp: u32,
        priority: u32,
    ) -> Network {
        let listed = |name: &str| transports.split(',').any(|t| t.trim() == name);
        self.transports = vec![Transport::Tcp];
        self.class = Class::None;
        if listed("ib") {
            self.transports.push(Transport::Ib);
            self.class = Class::Ib {
                service_level: service_level.min(15) as u8,
            };
        } else if listed("roce") {
            self.transports.push(Transport::Roce);
            self.class = Class::Roce {
                dscp: dscp.min(63) as u8,
                priority: priority.min(7) as u8,
            };
        }
        self
    }
}

/// Whether `addr` is in `net/prefix`.
pub fn in_subnet(addr: IpAddr, net: IpAddr, prefix: u8) -> bool {
    match (addr, net) {
        (IpAddr::V4(a), IpAddr::V4(n)) => {
            let p = u32::from(prefix.min(32));
            let mask = if p == 0 { 0 } else { u32::MAX << (32 - p) };
            u32::from(a) & mask == u32::from(n) & mask
        }
        (IpAddr::V6(a), IpAddr::V6(n)) => {
            let p = u32::from(prefix.min(128));
            let mask = if p == 0 { 0 } else { u128::MAX << (128 - p) };
            u128::from(a) & mask == u128::from(n) & mask
        }
        _ => false,
    }
}
