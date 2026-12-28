//! Fabric readiness checks (spec/13-protocol.md §13.2; D31): what a host
//! can tell of its RDMA ports and of the traffic class hyperstor's
//! sessions send in on them. Each finding is a warning at most, never a
//! refusal: the switches can't be checked from a host.

use crate::endpoints::fabric;
use crate::model::{Class, NetMatch, Network, Role, Transport, in_subnet};
use glidex_topology::net::{GidKind, LinkLayer, NetPort};
use std::collections::{BTreeMap, BTreeSet};
use std::net::IpAddr;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    Ok,
    Info,
    Warn,
}

/// One check's result: `name` is stable for tools, `detail` is for
/// people (19-administration.md §23.4.1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Finding {
    pub level: Level,
    pub name: &'static str,
    pub detail: String,
}

/// What a host says of itself, beyond its ports.
#[derive(Debug, Default)]
pub struct Seen {
    /// Its ports' roles in effect, by netdev (D237): one from each of
    /// the host's nodes that lists the port, so more than one where the
    /// nodes of an all-in-one host give a netdev different roles. A port
    /// the map doesn't know has none.
    pub roles: BTreeMap<String, BTreeSet<Role>>,
    /// The first partition key of an InfiniBand port, by RDMA device and
    /// port number.
    pub pkeys: BTreeMap<(String, u32), u16>,
    /// Service levels other software on the host is set to use
    /// ([`levels`]): what says so, and the level.
    pub levels: Vec<(String, u8)>,
    /// Priority flow control by netdev ([`pfc`]): whether each priority
    /// is lossless there, or why it couldn't be read.
    pub pfc: BTreeMap<String, Result<[bool; 8], String>>,
    /// How a RoCE network's address on a port is reached ([`Via`]), by
    /// netdev and network name. None where the port has no RoCE v2 GID
    /// for the address.
    pub via: BTreeMap<(String, String), Via>,
}

/// The netdev a RoCE address's GID is on, and the neighbours that
/// netdev knows. The kernel finds a peer's link address through it when
/// a connection is set up, whatever the route to the peer is (#678).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Via {
    /// The netdev of the address's RoCE v2 GID: the port, or the bond
    /// or bridge over it that has the address.
    pub netdev: String,
    /// What that netdev is itself a port of, where that takes the
    /// frames it receives: a bridge, a bond, or `ovs-system` under Open
    /// vSwitch. None for one that leaves the netdev its ARP replies, as
    /// a VRF does.
    pub master: Option<String>,
    /// Its neighbours ([`neighbours`]), or why they couldn't be read.
    pub neighbours: Result<Vec<(IpAddr, bool)>, String>,
}

/// Gives a LAG's other members its RDMA device. With one RDMA device
/// over both ports of a card in one bond (mlx5's `mlx5_bond_N`), sysfs
/// lists the device under the card's first function only, so its other
/// member would have no `rdma` line and its PFC would go unread, though
/// PFC is set per port. A member is a port with no RDMA device of its
/// own, under the same master as a port with one, on the same card
/// (domain, bus and slot of its PCI address).
pub fn lag_members(ports: &mut [NetPort]) {
    let slot = |pci: &str| pci.rsplit_once('.').map(|(s, _)| s.to_string());
    let lent: Vec<_> = ports
        .iter()
        .enumerate()
        .filter(|(_, p)| p.rdma.is_none() && p.master.is_some() && slot(&p.pci).is_some())
        .filter_map(|(i, p)| {
            let q = ports.iter().find(|q| {
                q.rdma.is_some() && q.master == p.master && slot(&q.pci) == slot(&p.pci)
            })?;
            Some((i, q.rdma.clone()?))
        })
        .collect();
    for (i, r) in lent {
        ports[i].rdma = Some(r);
    }
}

/// The host's RDMA ports that a network's sessions may move to, for each
/// network that lists `ib` or `roce`: InfiniBand ports of its subnet
/// prefix, or RoCE ports with an address on it ([`roce_address`]).
pub fn carried<'a>(
    ports: &'a [NetPort],
    networks: &'a [Network],
) -> Vec<(&'a NetPort, &'a Network)> {
    let mut found = Vec::new();
    for n in networks {
        let ib = n.transports.contains(&Transport::Ib);
        for p in ports {
            let on = if ib {
                let r = p.rdma.as_ref();
                r.is_some_and(|r| r.link_layer == LinkLayer::Infiniband) && fabric(p, n).is_some()
            } else {
                roce_address(p, n).is_some()
            };
            if on {
                found.push((p, n));
            }
        }
    }
    found
}

/// The service levels a configuration text sets for NCCL, as lines of
/// `NAME=VALUE` (`/etc/nccl.conf`, `/etc/environment`, an environment):
/// `NCCL_IB_SL`. A line may start with `export`, and what follows a `#`
/// is a comment. Each with `from`, where the text was read. SHARP has
/// no documented setting for its level on a host, so none is read
/// (I600).
pub fn levels(text: &str, from: &str) -> Vec<(String, u8)> {
    text.lines()
        .filter_map(|l| {
            let l = l.split('#').next()?.trim();
            let l = l
                .strip_prefix("export")
                .filter(|rest| rest.starts_with(char::is_whitespace))
                .map_or(l, str::trim_start);
            let (name, value) = l.split_once('=')?;
            let name = name.trim();
            let level: u8 = value.trim().trim_matches(['"', '\'']).parse().ok()?;
            (name == "NCCL_IB_SL" && level <= 15).then(|| (format!("{name} in {from}"), level))
        })
        .collect()
}

/// The address a RoCE network's sessions use on a port: the first RoCE v2
/// entry of its GID table in the network's subnet, as the data path takes
/// it (D577, D580). The kernel keeps an entry for each address of the
/// port and of a bond, bridge or VLAN over it, and none for an address on
/// an Open vSwitch internal interface. None where the network doesn't
/// list `roce` or the port has no such entry.
pub fn roce_address(port: &NetPort, network: &Network) -> Option<IpAddr> {
    let NetMatch::Subnet { net, prefix } = &network.matches else {
        return None;
    };
    if !network.transports.contains(&Transport::Roce) {
        return None;
    }
    port.rdma
        .as_ref()
        .filter(|r| r.link_layer == LinkLayer::Ethernet)?
        .gids
        .iter()
        .filter(|g| g.kind == GidKind::RoceV2)
        .map(|g| g.gid)
        .find(|a| in_subnet(*a, *net, *prefix))
}

/// The neighbours a netdev knows the link address of, from what
/// `ip neigh show dev NETDEV` prints
/// (`198.51.100.8 lladdr 02:00:00:00:00:08 PERMANENT`): each address,
/// and whether its entry is permanent. An entry that failed, or is
/// still being asked for, has no link address and is left out.
pub fn neighbours(text: &str) -> Vec<(IpAddr, bool)> {
    text.lines()
        .filter_map(|l| {
            let mut words = l.split_whitespace();
            let addr: IpAddr = words.next()?.parse().ok()?;
            let rest: Vec<&str> = words.collect();
            rest.contains(&"lladdr")
                .then(|| (addr, rest.contains(&"PERMANENT")))
        })
        .collect()
}

/// Which priorities are lossless on a netdev, from what
/// `dcb pfc show dev NETDEV` prints (`prio-pfc 0:off 1:off … 7:on`).
/// None where the text has no such line.
pub fn pfc(text: &str) -> Option<[bool; 8]> {
    let mut words = text.split_whitespace().skip_while(|w| *w != "prio-pfc");
    words.next()?;
    let mut on = [false; 8];
    let mut any = false;
    for w in words {
        let Some((p, state)) = w.split_once(':') else {
            break;
        };
        let Some(slot) = p.parse::<usize>().ok().and_then(|p| on.get_mut(p)) else {
            break;
        };
        *slot = state == "on";
        any = true;
    }
    any.then_some(on)
}

fn roles_of(seen: &Seen, port: &NetPort) -> Vec<Role> {
    seen.roles
        .get(&port.name)
        .into_iter()
        .flatten()
        .copied()
        .collect()
}

/// One line for each RDMA port: its link layer and state and, on
/// InfiniBand, its subnet manager and partition key. A port that
/// carries a network warns when it isn't active, when it has no subnet
/// manager, when it is only a limited member of its partition, or when
/// its partition table is empty at index 0, which hyperstor's queue
/// pairs use; one that carries none is information.
fn devices(ports: &[NetPort], seen: &Seen, on: &[(&NetPort, &Network)]) -> Vec<Finding> {
    let mut found = Vec::new();
    for p in ports {
        let Some(r) = &p.rdma else { continue };
        let mut wrong = Vec::new();
        if r.state != "ACTIVE" {
            wrong.push("it isn't active".to_string());
        }
        let mut detail = format!("{} port {} ({}): ", r.device, r.port, p.name);
        match r.link_layer {
            LinkLayer::Infiniband => {
                detail += &format!("InfiniBand, {}", r.state);
                if let Some(g) = r.rate_gbps {
                    detail += &format!(", {g} Gb/s");
                }
                match r.sm_lid.filter(|l| *l != 0) {
                    Some(l) => detail += &format!(", subnet manager at LID {l}"),
                    None => wrong.push("no subnet manager answers on its subnet".into()),
                }
                match seen.pkeys.get(&(r.device.clone(), r.port)) {
                    // An empty entry, as on some virtual functions: not
                    // a key with the membership bit clear.
                    Some(0) => {
                        detail += ", no partition key at index 0";
                        wrong.push(
                            "its partition table is empty at index 0, which hyperstor's queue pairs use".into(),
                        );
                    }
                    Some(k) => {
                        detail += &format!(", partition key {k:#06x}");
                        if k & 0x8000 == 0 {
                            wrong.push(
                                "it is a limited member of its partition, and limited members can't reach each other".into(),
                            );
                        }
                    }
                    None => {}
                }
            }
            // The netdev's MTU: the RDMA path's is smaller, 4096 at most.
            LinkLayer::Ethernet => {
                detail += &format!("Ethernet, {}, netdev MTU {}", r.state, p.mtu);
            }
            LinkLayer::Other => detail += &r.state,
        }
        let nets: Vec<&str> = on
            .iter()
            .filter(|(q, _)| q.name == p.name)
            .map(|(_, n)| n.name.as_str())
            .collect();
        let level = if nets.is_empty() {
            detail += "; no network that lists ib or roce is on it";
            Level::Info
        } else {
            detail += &format!("; carries {}", nets.join(", "));
            if wrong.is_empty() {
                Level::Ok
            } else {
                detail += &format!(": {}", wrong.join("; "));
                Level::Warn
            }
        };
        found.push(Finding {
            level,
            name: "rdma",
            detail,
        });
    }
    found
}

/// One line for each port a network's sessions may move to: the class
/// they send in. A warning where the port is `converged` or `compute`
/// and the network has no class of its own, and where its service level
/// is one NCCL is set to use on the host.
fn classes(seen: &Seen, on: &[(&NetPort, &Network)]) -> Vec<Finding> {
    let mut found = Vec::new();
    for (p, n) in on {
        let roles = roles_of(seen, p);
        let class = match n.class {
            Class::Ib { service_level } => format!("service level {service_level}"),
            Class::Roce { dscp, priority } => format!("DSCP {dscp}, PFC priority {priority}"),
            Class::None => continue,
        };
        let Some(set) = n.set_class_command() else {
            continue;
        };
        let mut wrong = Vec::new();
        // Shared when any of the host's nodes has it so.
        let shared = roles
            .iter()
            .any(|r| matches!(r, Role::Converged | Role::Compute));
        if shared && !n.class.own() {
            wrong.push(format!(
                "the port carries other traffic too, and the network has no class of its own: its sessions share the default class ({set})"
            ));
        }
        if let Class::Ib { service_level } = n.class {
            for (what, level) in &seen.levels {
                if *level == service_level {
                    wrong.push(format!(
                        "{what} is the same level: storage and collectives would share a virtual lane ({set}, and map the level to its own lane in the subnet manager)"
                    ));
                }
            }
        }
        let role = if roles.is_empty() {
            "no role set".to_string()
        } else {
            let names: Vec<_> = roles.iter().map(|r| r.name()).collect();
            names.join(" and ")
        };
        let mut detail = format!("{} on {} ({role}): {class}", n.name, p.name);
        let level = if wrong.is_empty() {
            Level::Ok
        } else {
            detail += &format!(": {}", wrong.join("; "));
            Level::Warn
        };
        found.push(Finding {
            level,
            name: "class",
            detail,
        });
    }
    found
}

/// One line for each port a RoCE network's sessions may move to: whether
/// the network's PFC priority is lossless on it. A warning where it
/// isn't; information where the port's settings can't be read.
fn lossless(seen: &Seen, on: &[(&NetPort, &Network)]) -> Vec<Finding> {
    let mut found = Vec::new();
    for (p, n) in on {
        let Class::Roce { priority, .. } = n.class else {
            continue;
        };
        let (level, detail) = match seen.pfc.get(&p.name) {
            Some(Ok(on)) if on[usize::from(priority & 7)] => (
                Level::Ok,
                format!(
                    "{}: priority {priority} is lossless, as {} needs",
                    p.name, n.name
                ),
            ),
            Some(Ok(_)) => (
                Level::Warn,
                format!(
                    "{}: PFC is off for priority {priority}, which {} sends in: its packets may be dropped under load (dcb pfc set dev {} prio-pfc {priority}:on, and the same on the switches)",
                    p.name, n.name, p.name
                ),
            ),
            Some(Err(why)) => (
                Level::Info,
                format!(
                    "{}: its PFC settings can't be read ({why}); {} needs priority {priority} lossless",
                    p.name, n.name
                ),
            ),
            None => (
                Level::Info,
                format!(
                    "{}: its PFC settings weren't read; {} needs priority {priority} lossless",
                    p.name, n.name
                ),
            ),
        };
        found.push(Finding {
            level,
            name: "pfc",
            detail,
        });
    }
    found
}

/// One line for each RoCE network whose address on this host is on a
/// netdev that is itself a port of another, as a bridge under Open
/// vSwitch is (#678). ARP replies to such a netdev go to what it is a
/// port of, so it learns no neighbour, and a connection fails as its
/// queue pair is set up unless the netdev has an entry for the peer. A
/// warning where it has none in the network's subnet; information where
/// some aren't permanent, or where they can't be read. The check knows
/// no peers, so it can't say that every one has an entry. Nothing where
/// the netdev is no port of another, or is a port of one that leaves it
/// its ARP replies, as a VRF does.
fn reached(seen: &Seen, on: &[(&NetPort, &Network)]) -> Vec<Finding> {
    let mut found = Vec::new();
    // One line for both members of a LAG: they share the netdev.
    let mut told = BTreeSet::new();
    for (p, n) in on {
        let NetMatch::Subnet { net, prefix } = &n.matches else {
            continue;
        };
        if roce_address(p, n).is_none() {
            continue;
        }
        let Some(via) = seen.via.get(&(p.name.clone(), n.name.clone())) else {
            continue;
        };
        let Some(master) = &via.master else { continue };
        if !told.insert((n.name.as_str(), via.netdev.as_str())) {
            continue;
        }
        let dev = &via.netdev;
        let at = format!(
            "{}: its RoCE address is on {dev}, a port of {master}",
            n.name
        );
        let add =
            format!("for each peer: ip neigh replace PEER lladdr MAC dev {dev} nud permanent");
        let (level, detail) = match &via.neighbours {
            Err(why) => (
                Level::Info,
                format!(
                    "{at}; {dev}'s neighbours can't be read ({why}), and RDMA connections need an entry there for each peer ({add})"
                ),
            ),
            Ok(all) => {
                let known: Vec<_> = all
                    .iter()
                    .filter(|(a, _)| in_subnet(*a, *net, *prefix))
                    .collect();
                let learned = known.iter().filter(|(_, permanent)| !permanent).count();
                if known.is_empty() {
                    (
                        Level::Warn,
                        format!(
                            "{at}, and {dev} has no neighbour entry in {net}/{prefix}: ARP replies go to {master}, not to {dev}, so RDMA connections to peers fail as they are set up ({add})"
                        ),
                    )
                } else if learned > 0 {
                    (
                        Level::Info,
                        format!(
                            "{at}; {dev} has neighbour entries for {} addresses in {net}/{prefix}, {learned} not permanent: a peer whose entry ages out can't be reached over RDMA until it has one again ({add})",
                            known.len()
                        ),
                    )
                } else {
                    (
                        Level::Ok,
                        format!(
                            "{at}; {dev} has permanent neighbour entries for {} addresses in {net}/{prefix}, and RDMA connections reach those peers only",
                            known.len()
                        ),
                    )
                }
            }
        };
        found.push(Finding {
            level,
            name: "neighbour",
            detail,
        });
    }
    found
}

/// Every fabric check for a host with `ports`, in a cluster with
/// `networks`: its RDMA ports (`rdma`), the class of the networks they
/// carry (`class`), PFC for the RoCE ones (`pfc`), and their neighbours
/// where the address is on a port of another device (`neighbour`).
/// Nothing on a host without an RDMA port.
pub fn check(ports: &[NetPort], networks: &[Network], seen: &Seen) -> Vec<Finding> {
    let on = carried(ports, networks);
    let mut found = devices(ports, seen, &on);
    found.extend(classes(seen, &on));
    found.extend(lossless(seen, &on));
    found.extend(reached(seen, &on));
    found
}

#[cfg(test)]
mod tests {
    use super::*;
    use glidex_topology::net::{Gid, PortAddr, RdmaPort};

    fn ib_port(name: &str, state: &str, sm: Option<u32>) -> NetPort {
        NetPort {
            name: name.into(),
            link_layer: LinkLayer::Infiniband,
            state: "up".into(),
            mtu: 2044,
            rdma: Some(RdmaPort {
                device: format!("mlx5_{name}"),
                port: 1,
                link_layer: LinkLayer::Infiniband,
                state: state.into(),
                rate_gbps: Some(200),
                subnet_prefix: Some("fe80:0000:0000:0000".into()),
                sm_lid: sm,
                ..Default::default()
            }),
            addresses: vec![PortAddr {
                addr: "192.0.2.1".parse().unwrap(),
                prefix: 24,
            }],
            ..Default::default()
        }
    }

    /// The GID table's two entries for address `ip` of `ndev`, from
    /// `index`: v1, then v2.
    fn gids(index: u32, ip: &str, ndev: &str) -> Vec<Gid> {
        [GidKind::RoceV1, GidKind::RoceV2]
            .into_iter()
            .zip(index..)
            .map(|(kind, index)| Gid {
                index,
                gid: ip.parse().unwrap(),
                kind,
                ndev: ndev.into(),
                ndev_mac: None,
                ndev_master: None,
            })
            .collect()
    }

    fn eth_port(name: &str, ip: &str, rdma: bool) -> NetPort {
        NetPort {
            name: name.into(),
            link_layer: LinkLayer::Ethernet,
            state: "up".into(),
            mtu: 9000,
            rdma: rdma.then(|| RdmaPort {
                device: format!("mlx5_{name}"),
                port: 1,
                link_layer: LinkLayer::Ethernet,
                state: "ACTIVE".into(),
                gids: gids(0, ip, name),
                ..Default::default()
            }),
            addresses: vec![PortAddr {
                addr: ip.parse().unwrap(),
                prefix: 24,
            }],
            ..Default::default()
        }
    }

    fn ib_net(level: u32) -> Network {
        Network::from_parts("fast", "data", true, "ib fe80:0000:0000:0000")
            .unwrap()
            .carried_by("tcp,ib", level, 0, 0)
    }

    fn roce_net(dscp: u32, priority: u32) -> Network {
        Network::from_parts("eth", "data", true, "subnet 198.51.100.0/24")
            .unwrap()
            .carried_by("tcp,roce", 0, dscp, priority)
    }

    fn levels_of(found: &[Finding], name: &str) -> Vec<Level> {
        found
            .iter()
            .filter(|f| f.name == name)
            .map(|f| f.level)
            .collect()
    }

    fn seen(port: &str, role: Role) -> Seen {
        Seen {
            roles: [(port.to_string(), [role].into())].into(),
            ..Default::default()
        }
    }

    /// 13-protocol.md §13.2: a `converged` or `compute` port whose
    /// network has no class of its own warns; a `storage` port doesn't,
    /// and neither does a shared port once the network has a class.
    #[test]
    fn a_shared_port_without_a_class_of_its_own_warns() {
        let ports = [ib_port("ib0", "ACTIVE", Some(7))];
        for (role, level, want) in [
            (Role::Storage, 0, Level::Ok),
            (Role::Converged, 0, Level::Warn),
            (Role::Compute, 0, Level::Warn),
            (Role::Converged, 3, Level::Ok),
            (Role::Compute, 15, Level::Ok),
        ] {
            let found = check(&ports, &[ib_net(level)], &seen("ib0", role));
            assert_eq!(levels_of(&found, "class"), [want], "{role:?} at {level}");
            assert_eq!(levels_of(&found, "rdma"), [Level::Ok]);
            assert!(levels_of(&found, "pfc").is_empty());
        }
        // On RoCE the priority makes the class the network's own: at
        // priority 0 its packets queue with the port's other traffic,
        // whatever their DSCP value.
        let ports = [eth_port("ens1", "198.51.100.7", true)];
        for (dscp, priority, want) in [
            (0, 0, Level::Warn),
            (26, 0, Level::Warn),
            (0, 3, Level::Ok),
            (26, 3, Level::Ok),
        ] {
            let found = check(
                &ports,
                &[roce_net(dscp, priority)],
                &seen("ens1", Role::Converged),
            );
            assert_eq!(levels_of(&found, "class"), [want], "{dscp} {priority}");
        }
        // The warning gives the whole `hsctl network set`: what
        // `SetNetwork` takes as given (kind, match, trust) repeated, so the
        // line can be run as it is and leaves the network trusted.
        let found = check(&ports, &[roce_net(0, 0)], &seen("ens1", Role::Converged));
        assert!(
            found[1].detail.contains(
                "(hsctl network set --name eth --kind data --match \"subnet 198.51.100.0/24\" --trusted --transports tcp,roce --dscp N --pfc-priority N)"
            ),
            "{found:?}"
        );
        let mut untrusted = ib_net(0);
        untrusted.trusted = false;
        let found = check(
            &[ib_port("ib0", "ACTIVE", Some(7))],
            &[untrusted],
            &seen("ib0", Role::Converged),
        );
        assert!(
            found[1].detail.contains(
                "(hsctl network set --name fast --kind data --match \"ib fe80:0000:0000:0000\" --transports tcp,ib --service-level N)"
            ),
            "{found:?}"
        );
        // A port with no role says so, and doesn't warn.
        let found = check(&ports, &[roce_net(0, 0)], &Seen::default());
        assert_eq!(levels_of(&found, "class"), [Level::Ok]);
        assert!(found[1].detail.contains("(no role set)"), "{found:?}");
        // The nodes of an all-in-one host may give one netdev different
        // roles: the port is shared when any of them has it so.
        let mut both = seen("ens1", Role::Storage);
        both.roles.get_mut("ens1").unwrap().insert(Role::Compute);
        let found = check(&ports, &[roce_net(0, 0)], &both);
        assert_eq!(levels_of(&found, "class"), [Level::Warn]);
        assert!(
            found[1].detail.contains("(storage and compute)"),
            "{found:?}"
        );
    }

    /// A LAG's second member, which sysfs gives no RDMA device, is
    /// reported and has its PFC read as the first; a port of another card
    /// under the same bond, and one under no bond, are left alone.
    #[test]
    fn a_lags_other_member_is_checked_too() {
        let member = |name: &str, pci: &str, master: Option<&str>, rdma: bool| {
            let mut p = eth_port(name, "198.51.100.7", rdma);
            p.pci = pci.into();
            p.master = master.map(str::to_string);
            p
        };
        let mut ports = [
            member("ens1f0", "0000:e1:00.0", Some("bond0"), true),
            member("ens1f1", "0000:e1:00.1", Some("bond0"), false),
            member("ens2f0", "0000:e2:00.0", Some("bond0"), false),
            member("ens1f2", "0000:e1:00.2", None, false),
        ];
        lag_members(&mut ports);
        let rdma: Vec<_> = ports
            .iter()
            .map(|p| p.rdma.as_ref().map(|r| r.device.as_str()))
            .collect();
        assert_eq!(rdma, [Some("mlx5_ens1f0"), Some("mlx5_ens1f0"), None, None]);
        let network = roce_net(26, 3);
        let mut seen = seen("ens1f0", Role::Storage);
        for p in ["ens1f0", "ens1f1"] {
            seen.pfc.insert(
                p.into(),
                Ok([false, false, false, true, false, false, false, false]),
            );
        }
        let found = check(&ports, &[network], &seen);
        assert_eq!(levels_of(&found, "rdma"), [Level::Ok, Level::Ok]);
        assert_eq!(levels_of(&found, "pfc"), [Level::Ok, Level::Ok]);
        assert!(found[1].detail.contains("(ens1f1)"), "{found:?}");
    }

    /// 13-protocol.md §13.2: a service level that NCCL is set to use on
    /// the host warns, wherever the setting is read from. A `SHARP_COLL_`
    /// option isn't taken for one: none is documented as a service level.
    #[test]
    fn a_service_level_that_nccl_uses_warns() {
        let conf = "# NCCL\nNCCL_DEBUG=WARN\nNCCL_IB_SL=3\nNCCL_IB_TC=106\n";
        assert_eq!(
            levels(conf, "/etc/nccl.conf"),
            [("NCCL_IB_SL in /etc/nccl.conf".to_string(), 3)]
        );
        let env = "export NCCL_IB_SL=\"5\"\nSHARP_COLL_JOB_PRIORITY=1\nSHARP_COLL_IB_SL = 2\nNCCL_IB_SL=16\nNCCL_IB_SL=x\n";
        assert_eq!(
            levels(env, "the environment"),
            [("NCCL_IB_SL in the environment".to_string(), 5)]
        );
        assert!(levels("", "nowhere").is_empty());
        // A comment after the value, `export` before a tab, and a line
        // that is commented out or only starts like `export`.
        let file = "NCCL_IB_SL=3 # storage has 4\nexport\tNCCL_IB_SL = '7'\n#NCCL_IB_SL=9\nexported NCCL_IB_SL=10\nexportNCCL_IB_SL=11\n";
        assert_eq!(
            levels(file, "a file"),
            [
                ("NCCL_IB_SL in a file".to_string(), 3),
                ("NCCL_IB_SL in a file".to_string(), 7),
            ]
        );

        let ports = [ib_port("ib0", "ACTIVE", Some(7))];
        let mut s = seen("ib0", Role::Storage);
        s.levels = levels(conf, "/etc/nccl.conf");
        let found = check(&ports, &[ib_net(3)], &s);
        assert_eq!(levels_of(&found, "class"), [Level::Warn]);
        let line = &found.iter().find(|f| f.name == "class").unwrap().detail;
        assert!(
            line.contains("NCCL_IB_SL in /etc/nccl.conf") && line.contains("--service-level"),
            "{line}"
        );
        for other in [0, 2, 4] {
            let found = check(&ports, &[ib_net(other)], &s);
            assert_eq!(levels_of(&found, "class"), [Level::Ok], "{other}");
        }
        // A RoCE network's class isn't a service level.
        let eth = [eth_port("ens1", "198.51.100.7", true)];
        let mut s = seen("ens1", Role::Storage);
        s.levels = vec![("NCCL_IB_SL in a test".into(), 3)];
        let found = check(&eth, &[roce_net(26, 3)], &s);
        assert_eq!(levels_of(&found, "class"), [Level::Ok]);
    }

    /// 13-protocol.md §13.2: a RoCE network's PFC priority that isn't
    /// lossless on the port warns; settings that can't be read are
    /// information.
    #[test]
    fn a_pfc_priority_that_isnt_lossless_warns() {
        let shown = "pfc-cap 8 macsec-bypass off delay 4096\nprio-pfc 0:off 1:off 2:off 3:on 4:off 5:off 6:on 7:off\n";
        let on = pfc(shown).unwrap();
        assert_eq!(on, [false, false, false, true, false, false, true, false]);
        assert_eq!(
            pfc("prio-pfc 0:on"),
            Some([true, false, false, false, false, false, false, false])
        );
        assert_eq!(pfc("Attribute read: Operation not supported"), None);
        assert_eq!(pfc("prio-pfc"), None);
        assert_eq!(pfc(""), None);

        let ports = [eth_port("ens1", "198.51.100.7", true)];
        let with = |pfc: Option<Result<[bool; 8], String>>| {
            let mut s = seen("ens1", Role::Storage);
            if let Some(p) = pfc {
                s.pfc.insert("ens1".into(), p);
            }
            s
        };
        for (priority, want) in [
            (3, Level::Ok),
            (6, Level::Ok),
            (0, Level::Warn),
            (4, Level::Warn),
        ] {
            let found = check(&ports, &[roce_net(26, priority)], &with(Some(Ok(on))));
            assert_eq!(levels_of(&found, "pfc"), [want], "{priority}");
        }
        let found = check(&ports, &[roce_net(26, 4)], &with(Some(Ok(on))));
        let line = &found.iter().find(|f| f.name == "pfc").unwrap().detail;
        assert!(
            line.contains("dcb pfc set dev ens1 prio-pfc 4:on"),
            "{line}"
        );
        for unread in [Some(Err("Operation not supported".to_string())), None] {
            let found = check(&ports, &[roce_net(26, 3)], &with(unread));
            assert_eq!(levels_of(&found, "pfc"), [Level::Info]);
        }
    }

    /// #678: a RoCE address on a netdev that is itself a port of
    /// another (a bridge under Open vSwitch) needs a neighbour entry
    /// there for each peer. None in the network's subnet warns and
    /// names the command; entries that aren't permanent, or that can't
    /// be read, are information; a netdev that is no port of another
    /// says nothing.
    #[test]
    fn a_roce_address_on_a_port_of_another_device_needs_neighbour_entries() {
        let ip = |a: &str| a.parse::<IpAddr>().unwrap();
        let shown = "198.51.100.8 lladdr 02:00:00:00:00:08 PERMANENT\n\
                     198.51.100.9 dev br0 lladdr 02:00:00:00:00:09 REACHABLE\n\
                     198.51.100.10  FAILED\n\
                     198.51.100.11  INCOMPLETE\n\
                     fe80::1 lladdr 02:00:00:00:00:01 router STALE\n";
        assert_eq!(
            neighbours(shown),
            [
                (ip("198.51.100.8"), true),
                (ip("198.51.100.9"), false),
                (ip("fe80::1"), false)
            ]
        );
        assert!(neighbours("").is_empty());
        assert!(neighbours("Cannot find device \"br9\"").is_empty());

        // The address a RoCE network's sessions use on a port.
        let net = roce_net(26, 3);
        let port = eth_port("ens1", "198.51.100.7", true);
        assert_eq!(roce_address(&port, &net), Some(ip("198.51.100.7")));
        assert_eq!(
            roce_address(&eth_port("ens1", "203.0.113.7", true), &net),
            None
        );
        assert_eq!(
            roce_address(&eth_port("ens1", "198.51.100.7", false), &net),
            None
        );
        let tcp = Network::from_parts("slow", "data", true, "subnet 198.51.100.0/24").unwrap();
        assert_eq!(roce_address(&port, &tcp), None);
        assert_eq!(
            roce_address(&ib_port("ib0", "ACTIVE", Some(7)), &ib_net(0)),
            None
        );

        let ports = [port];
        let nets = [net];
        let with = |master: Option<&str>, neighbours: Result<Vec<(IpAddr, bool)>, String>| {
            let mut s = seen("ens1", Role::Storage);
            s.via.insert(
                ("ens1".into(), "eth".into()),
                Via {
                    netdev: "br0".into(),
                    master: master.map(str::to_string),
                    neighbours,
                },
            );
            s
        };
        let ovs = Some("ovs-system");
        for (master, neighbours, want) in [
            // No port of another: ARP reaches it.
            (None, Ok(vec![]), vec![]),
            (ovs, Ok(vec![]), vec![Level::Warn]),
            // Entries of other subnets don't reach the network's peers.
            (
                ovs,
                Ok(vec![(ip("203.0.113.8"), true), (ip("fe80::1"), false)]),
                vec![Level::Warn],
            ),
            (ovs, Ok(vec![(ip("198.51.100.8"), true)]), vec![Level::Ok]),
            (
                ovs,
                Ok(vec![
                    (ip("198.51.100.8"), true),
                    (ip("198.51.100.9"), false),
                ]),
                vec![Level::Info],
            ),
            (
                ovs,
                Err("ip didn't answer within 5s".into()),
                vec![Level::Info],
            ),
        ] {
            let found = check(&ports, &nets, &with(master, neighbours.clone()));
            assert_eq!(levels_of(&found, "neighbour"), want, "{neighbours:?}");
        }
        let found = check(&ports, &nets, &with(ovs, Ok(vec![])));
        let line = &found.iter().find(|f| f.name == "neighbour").unwrap().detail;
        assert!(
            line.contains("eth: its RoCE address is on br0, a port of ovs-system")
                && line.contains("no neighbour entry in 198.51.100.0/24")
                && line.contains("ip neigh replace PEER lladdr MAC dev br0 nud permanent"),
            "{line}"
        );
        // A host whose GID wasn't read says nothing.
        let found = check(&ports, &nets, &seen("ens1", Role::Storage));
        assert!(levels_of(&found, "neighbour").is_empty());

        // Both members of a LAG are under the one bridge: one line.
        let mut members = [
            eth_port("ens1f0", "198.51.100.7", true),
            eth_port("ens1f1", "198.51.100.7", true),
        ];
        for m in &mut members {
            m.master = Some("bond0".into());
        }
        let mut s = Seen::default();
        for m in &members {
            s.via.insert(
                (m.name.clone(), "eth".into()),
                Via {
                    netdev: "br0".into(),
                    master: Some("ovs-system".into()),
                    neighbours: Ok(vec![]),
                },
            );
        }
        let found = check(&members, &nets, &s);
        assert_eq!(levels_of(&found, "neighbour"), [Level::Warn]);
    }

    /// Ports are matched to the networks whose sessions may move to
    /// them, and each RDMA port is reported: one that carries a network
    /// warns when it is down, has no subnet manager, is a limited
    /// member of its partition, or has no partition key at index 0.
    /// D580: the GID table says which RoCE networks a port carries, not
    /// the addresses found on the port and what it is enslaved to.
    #[test]
    fn a_port_carries_the_roce_networks_its_gid_table_has() {
        let net = roce_net(24, 3);
        let on =
            |p: &NetPort| !carried(std::slice::from_ref(p), std::slice::from_ref(&net)).is_empty();
        let with = |addr: &str, table: Vec<Gid>| {
            let mut p = eth_port("ens1", addr, true);
            p.rdma.as_mut().unwrap().gids = table;
            p
        };
        // On a VLAN over the port: in no address of the port's chain.
        let vlan = with("203.0.113.7", {
            let mut t = gids(0, "203.0.113.7", "ens1");
            t.extend(gids(2, "198.51.100.7", "ens1.101"));
            t
        });
        assert_eq!(
            roce_address(&vlan, &net),
            Some("198.51.100.7".parse().unwrap())
        );
        assert!(on(&vlan));
        // The port's chain has the address and the table doesn't.
        assert!(!on(&with("198.51.100.7", gids(0, "203.0.113.7", "ens1"))));
        assert!(!on(&with("198.51.100.7", Vec::new())));
        // A v1 entry alone carries nothing.
        let mut v1 = gids(0, "198.51.100.7", "ens1");
        v1.truncate(1);
        assert!(!on(&with("198.51.100.7", v1)));
        // The first in the subnet, of two.
        let mut two = gids(0, "198.51.100.9", "br0");
        two.extend(gids(2, "198.51.100.7", "ens1"));
        assert_eq!(
            roce_address(&with("198.51.100.7", two), &net),
            Some("198.51.100.9".parse().unwrap())
        );
    }

    #[test]
    fn rdma_ports_are_reported_with_the_networks_they_carry() {
        let tcp = Network::from_parts("slow", "data", true, "subnet 198.51.100.0/24").unwrap();
        let ports = [
            ib_port("ib0", "ACTIVE", Some(7)),
            eth_port("ens1", "198.51.100.7", true),
            eth_port("ens2", "198.51.100.8", false),
            eth_port("ens3", "203.0.113.9", true),
        ];
        // An InfiniBand network takes InfiniBand ports, a RoCE network
        // Ethernet ports with an RDMA device and an address on it; a
        // network on TCP alone takes none.
        let nets = [ib_net(0), roce_net(26, 3), tcp.clone()];
        let on: Vec<(&str, &str)> = carried(&ports, &nets)
            .iter()
            .map(|(p, n)| (p.name.as_str(), n.name.as_str()))
            .collect();
        assert_eq!(on, [("ib0", "fast"), ("ens1", "eth")]);
        assert!(carried(&ports, &[tcp]).is_empty());

        let mut s = Seen::default();
        s.pkeys.insert(("mlx5_ib0".into(), 1), 0xffff);
        let found = check(&ports, &nets, &s);
        assert_eq!(
            levels_of(&found, "rdma"),
            [Level::Ok, Level::Ok, Level::Info]
        );
        assert!(
            found[0].detail.contains("subnet manager at LID 7")
                && found[0].detail.contains("partition key 0xffff")
                && found[0].detail.contains("carries fast"),
            "{}",
            found[0].detail
        );
        assert!(
            found[1]
                .detail
                .contains("Ethernet, ACTIVE, netdev MTU 9000"),
            "{}",
            found[1].detail
        );

        for (state, sm, pkey, why) in [
            ("DOWN", Some(7), 0xffff, "isn't active"),
            ("ACTIVE", None, 0xffff, "no subnet manager"),
            ("ACTIVE", Some(0), 0xffff, "no subnet manager"),
            ("ACTIVE", Some(7), 0x7fff, "limited member"),
            ("ACTIVE", Some(7), 0x0000, "empty at index 0"),
        ] {
            let ports = [ib_port("ib0", state, sm)];
            let mut s = Seen::default();
            s.pkeys.insert(("mlx5_ib0".into(), 1), pkey);
            let found = check(&ports, &[ib_net(0)], &s);
            assert_eq!(levels_of(&found, "rdma"), [Level::Warn], "{why}");
            assert!(found[0].detail.contains(why), "{}", found[0].detail);
            // An empty entry isn't called a limited member.
            assert_eq!(
                found[0].detail.contains("limited member"),
                pkey == 0x7fff,
                "{}",
                found[0].detail
            );
            // The same port on no network that lists `ib` is information.
            let found = check(&ports, &[], &s);
            assert_eq!(levels_of(&found, "rdma"), [Level::Info], "{why}");
        }
        // A host without an RDMA port has nothing to say.
        assert!(
            check(
                &[eth_port("ens2", "198.51.100.8", false)],
                &nets,
                &Seen::default()
            )
            .is_empty()
        );
    }
}
