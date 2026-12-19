use std::net::IpAddr;

#[derive(Debug, Default, Eq, PartialEq)]
pub(super) struct Route {
    pub(super) ipv4: bool,
    pub(super) gateway: Option<IpAddr>,
    pub(super) interface: Option<String>,
    pub(super) source: Option<IpAddr>,
    pub(super) hosts: Option<Vec<IpAddr>>,
}

pub(super) async fn default_route() -> Option<Route> {
    #[cfg(windows)]
    {
        let executable = std::path::PathBuf::from(std::env::var_os("SystemRoot")?)
            .join("System32")
            .join("route.exe");
        if let Some(route) = read_routes(&executable, &["PRINT", "-4"])
            .await
            .as_deref()
            .and_then(windows_ipv4_route)
        {
            return Some(route);
        }
        read_routes(executable, &["PRINT", "-6"])
            .await
            .as_deref()
            .and_then(windows_ipv6_route)
    }
    #[cfg(any(
        target_os = "macos",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
        target_os = "dragonfly"
    ))]
    {
        for (family, ipv4) in [("-inet", true), ("-inet6", false)] {
            if let Some(route) = read_routes("/sbin/route", &["-n", "get", family, "default"])
                .await
                .as_deref()
                .and_then(|routes| bsd_route(routes, ipv4))
            {
                return Some(route);
            }
        }
        None
    }
    #[cfg(not(any(
        windows,
        target_os = "macos",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
        target_os = "dragonfly"
    )))]
    {
        None
    }
}

#[cfg(any(
    test,
    windows,
    target_os = "macos",
    target_os = "freebsd",
    target_os = "openbsd",
    target_os = "netbsd",
    target_os = "dragonfly"
))]
async fn read_routes(
    executable: impl AsRef<std::ffi::OsStr>,
    arguments: &[&str],
) -> Option<String> {
    use std::{process::Stdio, time::Duration};

    use tokio::{io::AsyncReadExt, process::Command, time::timeout};

    const MAX_OUTPUT: usize = 256 * 1024;
    let mut command = Command::new(executable);
    command
        .args(arguments)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .stdout(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(windows)]
    command.creation_flags(0x08000000); // CREATE_NO_WINDOW

    timeout(Duration::from_millis(500), async {
        let mut child = command.spawn().ok()?;
        let mut output = Vec::new();
        child
            .stdout
            .take()?
            .take((MAX_OUTPUT + 1) as u64)
            .read_to_end(&mut output)
            .await
            .ok()?;
        if output.len() > MAX_OUTPUT || !child.wait().await.ok()?.success() {
            return None;
        }
        Some(String::from_utf8_lossy(&output).into_owned())
    })
    .await
    .ok()
    .flatten()
}

#[cfg(any(
    test,
    target_os = "macos",
    target_os = "freebsd",
    target_os = "openbsd",
    target_os = "netbsd",
    target_os = "dragonfly"
))]
fn bsd_route(routes: &str, ipv4: bool) -> Option<Route> {
    let mut interface = None;
    let mut gateway = None;
    for (field, value) in routes.lines().filter_map(|line| line.split_once(':')) {
        match field.trim() {
            "interface" | "if" if !value.trim().is_empty() => interface = Some(value.trim()),
            "gateway" => gateway = gateway_ip(value.trim(), ipv4),
            "flags" if value.contains("REJECT") || value.contains("BLACKHOLE") => return None,
            _ => {}
        }
    }
    Some(Route {
        ipv4,
        gateway,
        interface: Some(interface?.to_owned()),
        ..Route::default()
    })
}

#[cfg(any(test, windows))]
fn windows_ipv4_route(routes: &str) -> Option<Route> {
    routes
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace();
            if fields.next()? != "0.0.0.0" || fields.next()? != "0.0.0.0" {
                return None;
            }
            let gateway = gateway_ip(fields.next()?, true);
            let metric = fields.next_back()?.parse::<u32>().ok()?;
            let source = fields.next_back()?.parse::<IpAddr>().ok()?;
            (source.is_ipv4() && super::usable_ip(source)).then_some((metric, gateway, source))
        })
        .min_by_key(|(metric, _, _)| *metric)
        .map(|(_, gateway, source)| Route {
            ipv4: true,
            gateway,
            source: Some(source),
            ..Route::default()
        })
}

#[cfg(any(test, windows))]
fn windows_ipv6_route(routes: &str) -> Option<Route> {
    fn entries(routes: &str) -> impl Iterator<Item = (u32, u32, &str, &str)> {
        routes.lines().filter_map(|line| {
            let mut fields = line.split_whitespace();
            let index = fields.next()?.parse().ok()?;
            let metric = fields.next()?.parse().ok()?;
            Some((index, metric, fields.next()?, fields.next()?))
        })
    }

    let (index, _, _, next_hop) = entries(routes)
        .filter(|&(_, _, destination, _)| destination == "::/0")
        .min_by_key(|&(_, metric, _, _)| metric)?;
    let hosts = entries(routes)
        .filter(|&(interface, _, _, next_hop)| {
            interface == index && gateway_ip(next_hop, false).is_none()
        })
        .filter_map(|(_, _, destination, _)| gateway_ip(destination.strip_suffix("/128")?, false))
        .collect();
    Some(Route {
        gateway: gateway_ip(next_hop, false),
        hosts: Some(hosts),
        ..Route::default()
    })
}

#[cfg(any(
    test,
    windows,
    target_os = "macos",
    target_os = "freebsd",
    target_os = "openbsd",
    target_os = "netbsd",
    target_os = "dragonfly"
))]
fn gateway_ip(address: &str, ipv4: bool) -> Option<IpAddr> {
    let ip: IpAddr = address.split('%').next()?.parse().ok()?;
    (ip.is_ipv4() == ipv4 && super::usable_ip(ip)).then_some(ip)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_bsd_interface_and_gateway_including_scoped_ipv6() {
        let ipv4 = bsd_route(
            "route to: default\n gateway: 192.0.2.1\n interface: en0",
            true,
        );
        assert_eq!(
            ipv4,
            Some(Route {
                ipv4: true,
                gateway: Some("192.0.2.1".parse().unwrap()),
                interface: Some("en0".into()),
                ..Route::default()
            })
        );
        let ipv6 = bsd_route("route to: default\n gateway: fe80::1%en0\n if: en0", false).unwrap();
        assert_eq!(ipv6.gateway, Some("fe80::1".parse().unwrap()));
        let on_link = bsd_route("gateway: link#4\n interface: en0", true).unwrap();
        assert!(on_link.gateway.is_none());
        assert!(bsd_route("interface: en0\n flags: <UP,REJECT>", true).is_none());
    }

    #[test]
    fn reads_the_preferred_windows_ipv4_active_route() {
        let routes = "0.0.0.0 0.0.0.0 198.51.100.1 198.51.100.2 50\n\
                      0.0.0.0 0.0.0.0 192.0.2.1 192.0.2.2 10\n\
                      0.0.0.0 0.0.0.0 203.0.113.1 1";
        let route = windows_ipv4_route(routes).unwrap();
        assert_eq!(route.source, Some("192.0.2.2".parse().unwrap()));
        assert_eq!(route.gateway, Some("192.0.2.1".parse().unwrap()));
        let on_link = windows_ipv4_route("0.0.0.0 0.0.0.0 On-link 192.0.2.2 10").unwrap();
        assert!(on_link.gateway.is_none());
    }

    #[test]
    fn reads_windows_ipv6_hosts_on_the_selected_interface() {
        let routes = "19 45 ::/0 fe80::2\n\
                      17 15 ::/0 fe80::1%17\n\
                      17 15 2001:db8:17::21/128 On-link\n\
                      17 15 2001:db8::40/128 fe80::1\n\
                      19 45 2001:db8:19::21/128 On-link";
        let route = windows_ipv6_route(routes).unwrap();
        assert_eq!(route.gateway, Some("fe80::1".parse().unwrap()));
        assert_eq!(route.hosts, Some(vec!["2001:db8:17::21".parse().unwrap()]));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn route_lookup_handles_subprocess_timeout() {
        assert!(read_routes("/bin/sleep", &["2"]).await.is_none());
    }
}
