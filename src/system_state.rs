use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket},
    path::{Path, PathBuf},
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};
use sysinfo::{CpuRefreshKind, IpNetwork, MemoryRefreshKind, Networks, RefreshKind, System};
use tokio::time::Instant;

use crate::{Result, Settings};

mod platform_route;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SystemState {
    pub pu_tag_version: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time: Option<TimeState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory: Option<MemoryState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub network: Option<NetworkState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpu: Option<CpuState>,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct TimeState {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uptime: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_datetime: Option<u64>,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct MemoryState {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ram_free: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ram_size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub flash_free: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub flash_size: Option<u64>,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct NetworkState {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ip: Option<IpAddr>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub netmask: Option<IpAddr>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gateway: Option<IpAddr>,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct CpuState {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub frequency: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cores: Option<usize>,
}

impl SystemState {
    pub(crate) async fn collect(
        settings: Arc<Settings>,
        started_at: Instant,
        env_path: PathBuf,
    ) -> Result<Self> {
        let route = platform_route::default_route().await;
        Ok(tokio::task::spawn_blocking(move || {
            let system = System::new_with_specifics(
                RefreshKind::nothing()
                    .with_memory(MemoryRefreshKind::nothing().with_ram())
                    .with_cpu(CpuRefreshKind::nothing().with_frequency()),
            );
            let memory = memory_state(&system, &env_path);
            let network = network_state(&settings, route.as_ref());
            Self {
                pu_tag_version: settings.pu_tag_version.clone(),
                time: Some(TimeState {
                    uptime: u64::try_from(started_at.elapsed().as_millis()).ok(),
                    current_datetime: SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .ok()
                        .and_then(|duration| u64::try_from(duration.as_millis()).ok()),
                }),
                memory,
                network,
                cpu: cpu_state(&system),
            }
        })
        .await?)
    }
}

fn memory_state(system: &System, env_path: &Path) -> Option<MemoryState> {
    let ram_size = system.total_memory();
    let ram_free = system.available_memory();
    let flash = storage_capacity(env_path);
    let state = MemoryState {
        ram_free: (ram_size > 0 && ram_free <= ram_size).then_some(ram_free),
        ram_size: (ram_size > 0).then_some(ram_size),
        flash_free: flash.map(|(free, _)| free),
        flash_size: flash.map(|(_, size)| size),
    };
    (state != MemoryState::default()).then_some(state)
}

#[cfg(all(unix, not(target_os = "wasi")))]
fn storage_capacity(env_path: &Path) -> Option<(u64, u64)> {
    let fs = rustix::fs::statvfs(env_path.parent()?).ok()?;
    let size = fs.f_blocks.checked_mul(fs.f_frsize)?;
    let free = fs.f_bavail.checked_mul(fs.f_frsize)?;
    (size > 0 && free <= size).then_some((free, size))
}

#[cfg(not(all(unix, not(target_os = "wasi"))))]
fn storage_capacity(env_path: &Path) -> Option<(u64, u64)> {
    use sysinfo::{DiskRefreshKind, Disks};

    let directory = env_path.parent()?;
    let disks = Disks::new_with_refreshed_list_specifics(DiskRefreshKind::nothing().with_storage());
    let disk = disks
        .iter()
        .filter(|disk| directory.starts_with(disk.mount_point()))
        .max_by_key(|disk| disk.mount_point().as_os_str().len())?;

    let size = disk.total_space();
    let free = disk.available_space();
    (size > 0 && free <= size).then_some((free, size))
}

fn cpu_state(system: &System) -> Option<CpuState> {
    let cpus = system.cpus();
    let (total_mhz, count) = cpus
        .iter()
        .map(sysinfo::Cpu::frequency)
        .filter(|&frequency| frequency > 0)
        .fold((0_u64, 0), |(sum, count), mhz| (sum + mhz, count + 1));
    let frequency = total_mhz
        .checked_mul(1_000_000)
        .and_then(|total_hz| total_hz.checked_div(count));
    (!cpus.is_empty()).then_some(CpuState {
        frequency,
        cores: Some(cpus.len()),
    })
}

fn network_state(
    settings: &Settings,
    route: Option<&platform_route::Route>,
) -> Option<NetworkState> {
    let networks = Networks::new_with_refreshed_list();
    if let Some(network) = route.and_then(|route| network_on_route(&networks, route)) {
        return Some(network);
    }
    #[cfg(target_os = "linux")]
    if let Some(network) = linux_network_state(&networks) {
        return Some(network);
    }
    fallback_network_state(&networks, settings)
}

#[cfg(target_os = "linux")]
fn linux_network_state(networks: &Networks) -> Option<NetworkState> {
    let ipv4 = std::fs::read_to_string("/proc/net/route")
        .ok()
        .and_then(|routes| {
            let (interface, gateway) = linux_default_ipv4_route(&routes)?;
            network_on_route(
                networks,
                &platform_route::Route {
                    interface: Some(interface.to_owned()),
                    ipv4: true,
                    gateway: gateway.map(IpAddr::V4),
                    ..Default::default()
                },
            )
        });
    if ipv4.as_ref().is_some_and(|state| state.ip.is_some()) {
        return ipv4;
    }
    std::fs::read_to_string("/proc/net/ipv6_route")
        .ok()
        .and_then(|routes| {
            let (interface, gateway) = linux_default_ipv6_route(&routes)?;
            network_on_route(
                networks,
                &platform_route::Route {
                    interface: Some(interface.to_owned()),
                    gateway: gateway.map(IpAddr::V6),
                    ..Default::default()
                },
            )
        })
        .or(ipv4)
}

fn network_on_route(networks: &Networks, route: &platform_route::Route) -> Option<NetworkState> {
    let mut state = networks
        .iter()
        .filter(|(name, _)| route.interface.as_ref().is_none_or(|iface| iface == *name))
        .flat_map(|(_, network)| network.ip_networks())
        .filter(|address| {
            usable_ip(address.addr)
                && address.addr.is_ipv4() == route.ipv4
                && route.source.is_none_or(|source| source == address.addr)
                && route
                    .hosts
                    .as_ref()
                    .is_none_or(|hosts| hosts.contains(&address.addr))
        })
        .min_by_key(|address| {
            let link_local = match address.addr {
                IpAddr::V4(ip) => ip.is_link_local(),
                IpAddr::V6(ip) => ip.is_unicast_link_local(),
            };
            let off_subnet = match (address.addr, prefix_mask(address), route.gateway) {
                (IpAddr::V4(ip), Some(IpAddr::V4(mask)), Some(IpAddr::V4(gateway))) => {
                    ip.to_bits() & mask.to_bits() != gateway.to_bits() & mask.to_bits()
                }
                (IpAddr::V6(ip), Some(IpAddr::V6(mask)), Some(IpAddr::V6(gateway))) => {
                    ip.to_bits() & mask.to_bits() != gateway.to_bits() & mask.to_bits()
                }
                _ => false,
            };
            (link_local, off_subnet, address.addr)
        })
        .map(network_from_address)
        .unwrap_or_default();
    state.ip = state.ip.or(route.source);
    state.gateway = route.gateway;
    (state != NetworkState::default()).then_some(state)
}

fn fallback_network_state(networks: &Networks, settings: &Settings) -> Option<NetworkState> {
    let addresses = networks
        .values()
        .flat_map(|network| network.ip_networks())
        .filter(|address| usable_ip(address.addr));

    if let Some(ip) = source_for_literal_broker(settings) {
        let mut matching = addresses.clone().filter(|address| address.addr == ip);
        let netmask = matching
            .next()
            .and_then(prefix_mask)
            .filter(|mask| matching.all(|address| prefix_mask(address) == Some(*mask)));
        return Some(NetworkState {
            ip: Some(ip),
            netmask,
            gateway: None,
        });
    }

    // With no route information, report an address only when its family is unambiguous.
    [true, false].into_iter().find_map(|ipv4| {
        let mut matching = addresses
            .clone()
            .filter(|address| address.addr.is_ipv4() == ipv4);
        let address = matching.next()?;
        matching
            .all(|other| other == address)
            .then(|| network_from_address(address))
    })
}

fn source_for_literal_broker(settings: &Settings) -> Option<IpAddr> {
    let broker: IpAddr = settings.pu_mqtt_host.parse().ok()?;
    let bind = if broker.is_ipv4() {
        IpAddr::V4(Ipv4Addr::UNSPECIFIED)
    } else {
        IpAddr::V6(Ipv6Addr::UNSPECIFIED)
    };
    // UDP connect selects the source address without sending to the broker.
    let socket = UdpSocket::bind(SocketAddr::new(bind, 0)).ok()?;
    socket
        .connect(SocketAddr::new(broker, settings.pu_mqtt_port))
        .ok()?;
    let ip = socket.local_addr().ok()?.ip();
    usable_ip(ip).then_some(ip)
}

fn usable_ip(ip: IpAddr) -> bool {
    !ip.is_unspecified() && !ip.is_loopback() && !ip.is_multicast()
}

fn network_from_address(address: &IpNetwork) -> NetworkState {
    NetworkState {
        ip: Some(address.addr),
        netmask: prefix_mask(address),
        gateway: None,
    }
}

fn prefix_mask(network: &IpNetwork) -> Option<IpAddr> {
    let prefix = u32::from(network.prefix);
    match network.addr {
        IpAddr::V4(_) if prefix <= u32::BITS => {
            let mask = u32::MAX.checked_shl(u32::BITS - prefix).unwrap_or(0);
            Some(Ipv4Addr::from_bits(mask).into())
        }
        IpAddr::V6(_) if prefix <= u128::BITS => {
            let mask = u128::MAX.checked_shl(u128::BITS - prefix).unwrap_or(0);
            Some(Ipv6Addr::from_bits(mask).into())
        }
        _ => None,
    }
}

#[cfg(target_os = "linux")]
fn linux_default_ipv4_route(routes: &str) -> Option<(&str, Option<std::net::Ipv4Addr>)> {
    const ROUTE_UP: u16 = 0x0001;
    const ROUTE_GATEWAY: u16 = 0x0002;
    const ROUTE_REJECT: u16 = 0x0200;

    routes
        .lines()
        .skip(1)
        .filter_map(|line| {
            let mut columns = line.split_whitespace();
            let interface = columns.next()?;
            let destination = columns.next()?;
            let gateway = u32::from_str_radix(columns.next()?, 16).ok()?;
            let flags = u16::from_str_radix(columns.next()?, 16).ok()?;
            let metric = columns.nth(2)?.parse::<u32>().ok()?;
            let mask = columns.next()?;
            if destination != "00000000"
                || mask != "00000000"
                || flags & (ROUTE_UP | ROUTE_REJECT) != ROUTE_UP
            {
                return None;
            }
            let gateway =
                (flags & ROUTE_GATEWAY != 0 && gateway != 0).then(|| gateway.to_ne_bytes().into());
            Some((metric, interface, gateway))
        })
        .min_by_key(|(metric, _, _)| *metric)
        .map(|(_, interface, gateway)| (interface, gateway))
}

#[cfg(target_os = "linux")]
fn linux_default_ipv6_route(routes: &str) -> Option<(&str, Option<Ipv6Addr>)> {
    const UNSPECIFIED: &str = "00000000000000000000000000000000";
    const ROUTE_UP: u32 = 0x0001;
    const ROUTE_REJECT: u32 = 0x0200;

    routes
        .lines()
        .filter_map(|line| {
            let mut columns = line.split_whitespace();
            if columns.next()? != UNSPECIFIED
                || columns.next()? != "00"
                || columns.next()? != UNSPECIFIED
                || columns.next()? != "00"
            {
                return None;
            }
            let gateway = u128::from_str_radix(columns.next()?, 16).ok()?;
            let metric = u32::from_str_radix(columns.next()?, 16).ok()?;
            let flags = u32::from_str_radix(columns.nth(2)?, 16).ok()?;
            let interface = columns.next()?;
            (flags & (ROUTE_UP | ROUTE_REJECT) == ROUTE_UP).then_some((
                metric,
                interface,
                (gateway != 0).then(|| gateway.into()),
            ))
        })
        .min_by_key(|(metric, _, _)| *metric)
        .map(|(_, interface, gateway)| (interface, gateway))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn reads_the_lowest_metric_active_default_route() {
        let gateway = u32::from_ne_bytes([192, 168, 1, 1]);
        let routes = format!(
            "Iface Destination Gateway Flags RefCnt Use Metric Mask\n\
             eth0 00000000 {gateway:08X} 0003 0 0 200 00000000\n\
             eth1 00000000 {gateway:08X} 0002 0 0 10 00000000\n\
             eth2 00000000 {gateway:08X} 0203 0 0 20 00000000\n\
             eth3 00000000 {gateway:08X} 0003 0 0 100 00000000\n\
             eth4 00000000 {gateway:08X} 0003 0 0 0 000000FF"
        );
        assert_eq!(
            linux_default_ipv4_route(&routes),
            Some(("eth3", Some([192, 168, 1, 1].into())))
        );
        assert_eq!(
            linux_default_ipv4_route("header\ntun0 00000000 00000000 0001 0 0 0 00000000"),
            Some(("tun0", None))
        );
        assert_eq!(linux_default_ipv4_route("header"), None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn reads_ipv6_default_gateway_and_skips_source_specific_or_rejected_routes() {
        let unspecified = "00000000000000000000000000000000";
        let gateway = "fe800000000000000000000000000001";
        let routes = format!(
            "{unspecified} 00 {unspecified} 00 {gateway} 00000064 0 0 00000003 eth0\n\
             {unspecified} 00 {unspecified} 00 {gateway} 0000000A 0 0 00000201 lo\n\
             {unspecified} 00 20010db8000000000000000000000000 40 {gateway} 00000001 0 0 00000003 eth1\n\
             {unspecified} 00 {unspecified} 00 {gateway} 00000032 0 0 00000003 eth2"
        );
        assert_eq!(
            linux_default_ipv6_route(&routes),
            Some(("eth2", Some("fe80::1".parse().unwrap())))
        );
        let direct = format!("{unspecified} 00 {unspecified} 00 {unspecified} 0 0 0 1 tun0");
        assert_eq!(linux_default_ipv6_route(&direct), Some(("tun0", None)));
    }

    #[test]
    fn reports_netmasks_in_the_address_family() {
        for (address, mask) in [
            ("192.0.2.2/24", "255.255.255.0"),
            ("2001:db8::2/64", "ffff:ffff:ffff:ffff::"),
            ("192.0.2.2/0", "0.0.0.0"),
            ("2001:db8::2/0", "::"),
        ] {
            let state = network_from_address(&address.parse().unwrap());
            assert_eq!(state.netmask, Some(mask.parse().unwrap()));
            assert!(state.gateway.is_none());
        }
    }

    #[cfg(all(unix, not(target_os = "wasi")))]
    #[test]
    fn measures_the_filesystem_of_the_environment_directory() {
        let directory = tempfile::tempdir().unwrap();
        let env_path = directory.path().join(".env");
        let (free, size) = storage_capacity(&env_path).unwrap();
        assert!(size > 0 && free <= size);
        assert!(storage_capacity(&directory.path().join("missing/.env")).is_none());
    }
}
