use std::{
    net::IpAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};
use sysinfo::{CpuRefreshKind, DiskRefreshKind, Disks, MemoryRefreshKind, RefreshKind, System};
use tokio::time::Instant;

use crate::{Result, Settings};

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
        Ok(tokio::task::spawn_blocking(move || {
            let system = System::new_with_specifics(
                RefreshKind::nothing()
                    .with_memory(MemoryRefreshKind::nothing().with_ram())
                    .with_cpu(CpuRefreshKind::nothing().with_frequency()),
            );
            let memory = memory_state(&system, &env_path);
            let network = network_state();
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

fn storage_capacity(env_path: &Path) -> Option<(u64, u64)> {
    let directory = env_path.parent()?;
    #[cfg(unix)]
    let directory = directory.canonicalize().ok()?;

    let disks = Disks::new_with_refreshed_list_specifics(DiskRefreshKind::nothing().with_storage());
    let disk = disks
        .iter()
        .filter(|disk| directory.starts_with(disk.mount_point()))
        .max_by_key(|disk| disk.mount_point().as_os_str().len())?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;

        if directory.metadata().ok()?.dev() != disk.mount_point().metadata().ok()?.dev() {
            return None;
        }
    }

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

#[cfg(target_os = "linux")]
fn network_state() -> Option<NetworkState> {
    use sysinfo::Networks;

    let routes = std::fs::read_to_string("/proc/net/route").ok()?;
    let (interface, gateway) = linux_default_ipv4_route(&routes)?;
    let networks = Networks::new_with_refreshed_list();
    let address = networks
        .get(interface)
        .into_iter()
        .flat_map(|network| network.ip_networks())
        .filter_map(|network| match network.addr {
            IpAddr::V4(ip) if !ip.is_unspecified() && !ip.is_loopback() && network.prefix <= 32 => {
                let mask = u32::MAX
                    .checked_shl(u32::from(32 - network.prefix))
                    .unwrap_or(0);
                Some((ip, mask))
            }
            _ => None,
        })
        .min_by_key(|&(ip, mask)| {
            let off_subnet =
                gateway.is_some_and(|gateway| gateway.to_bits() & mask != ip.to_bits() & mask);
            (off_subnet, ip.is_link_local(), ip)
        });
    let state = NetworkState {
        ip: address.map(|(ip, _)| ip.into()),
        netmask: address.map(|(_, mask)| std::net::Ipv4Addr::from_bits(mask).into()),
        gateway: gateway.map(IpAddr::V4),
    };
    (state != NetworkState::default()).then_some(state)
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

#[cfg(not(target_os = "linux"))]
fn network_state() -> Option<NetworkState> {
    None
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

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
}
