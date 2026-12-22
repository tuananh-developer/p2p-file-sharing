use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, ToSocketAddrs};

use getifaddrs::{getifaddrs, InterfaceFlags};

use crate::model::NetworkAddressSnapshot;

/// Resolves the IPv4 endpoints advertised by a peer listener.
///
/// Container and Tailscale interfaces are deliberately omitted, matching the
/// Java resolver's user-facing endpoint policy. Interface display names are
/// not exposed by getifaddrs on every platform, so the OS interface name is
/// used for both name fields where no display name is available.
pub struct NetworkAddressResolver;

impl NetworkAddressResolver {
    pub const AUTO_BIND_ADDRESS: &'static str = "0.0.0.0";

    pub fn addresses_for(bind_address: Option<&str>) -> Vec<String> {
        let mut seen = BTreeMap::new();
        for snapshot in Self::network_addresses_for(bind_address) {
            seen.entry(snapshot.address.clone()).or_insert(snapshot.address);
        }
        seen.into_values().collect()
    }

    pub fn network_addresses_for(bind_address: Option<&str>) -> Vec<NetworkAddressSnapshot> {
        let specific = bind_address
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .filter(|value| *value != Self::AUTO_BIND_ADDRESS && *value != "::");

        if let Some(address) = specific {
            return Self::address_for_specific_bind(address);
        }

        let Ok(interfaces) = getifaddrs() else {
            return Vec::new();
        };

        let mut addresses = BTreeMap::<String, NetworkAddressSnapshot>::new();
        for interface in interfaces {
            if !interface.flags.contains(InterfaceFlags::UP)
                || interface.flags.contains(InterfaceFlags::LOOPBACK)
                || Self::is_container_interface(&interface.name, "")
                || Self::is_tailscale_interface(&interface.name, "")
            {
                continue;
            }

            let Some(IpAddr::V4(address)) = interface.address.ip_addr() else {
                continue;
            };
            if !is_advertisable_ipv4(address) {
                continue;
            }

            let category = Self::classify_interface(&interface.name, "", false);
            let key = Self::interface_address_key(&interface.name, &address.to_string());
            addresses.entry(key).or_insert_with(|| NetworkAddressSnapshot {
                address: address.to_string(),
                interface_name: interface.name.clone(),
                display_name: interface.name.clone(),
                category,
                virtual_interface: is_virtual_interface(&interface.name),
            });
        }

        addresses.into_values().collect()
    }

    fn address_for_specific_bind(bind_address: &str) -> Vec<NetworkAddressSnapshot> {
        let resolved = if let Ok(ip) = bind_address.parse::<IpAddr>() {
            Some(ip)
        } else {
            (bind_address, 0)
                .to_socket_addrs()
                .ok()
                .and_then(|mut addresses| addresses.next())
                .map(|socket| socket.ip())
        };

        let Some(IpAddr::V4(address)) = resolved else {
            return vec![selected_address(bind_address)];
        };

        if let Ok(interfaces) = getifaddrs() {
            for interface in interfaces {
                if interface.address.ip_addr() == Some(IpAddr::V4(address)) {
                    let display_name = interface.name.clone();
                    return vec![NetworkAddressSnapshot {
                        address: address.to_string(),
                        interface_name: interface.name.clone(),
                        display_name,
                        category: Self::classify_interface(&interface.name, "", false),
                        virtual_interface: is_virtual_interface(&interface.name),
                    }];
                }
            }
        }

        vec![selected_address(&address.to_string())]
    }

    pub fn interface_address_key(interface_name: &str, address: &str) -> String {
        format!("{interface_name}|{address}")
    }

    pub fn is_container_interface(interface_name: &str, display_name: &str) -> bool {
        let name = interface_name.to_ascii_lowercase();
        let display = display_name.to_ascii_lowercase();
        let combined = format!("{name} {display}");
        name.starts_with("docker")
            || name.starts_with("podman")
            || name.starts_with("cni")
            || name.starts_with("veth")
            || (name.starts_with("br-")
                && name[3..].len() >= 6
                && name[3..].bytes().all(|byte| byte.is_ascii_hexdigit()))
            || combined.contains("docker")
            || combined.contains("podman")
            || combined.contains("containerd")
            || combined.contains("container bridge")
    }

    pub fn is_tailscale_interface(interface_name: &str, display_name: &str) -> bool {
        interface_name.to_ascii_lowercase().starts_with("tailscale")
            || display_name.to_ascii_lowercase().contains("tailscale")
    }

    pub fn classify_interface(
        interface_name: &str,
        display_name: &str,
        virtual_interface: bool,
    ) -> String {
        let name = interface_name.to_ascii_lowercase();
        let display = display_name.to_ascii_lowercase();
        let combined = format!("{name} {display}");

        if name.starts_with("wg")
            || name.starts_with("tun")
            || name.starts_with("tap")
            || name.starts_with("utun")
            || name.starts_with("ppp")
            || combined.contains("wireguard")
            || combined.contains("vpn")
        {
            "VPN / tunnel".to_owned()
        } else if name.starts_with("virbr")
            || name.starts_with("vboxnet")
            || name.starts_with("vmnet")
            || combined.contains("virtualbox")
            || combined.contains("vmware")
            || combined.contains("libvirt")
        {
            "Virtual machine bridge".to_owned()
        } else if Self::is_container_interface(interface_name, display_name) {
            "Container / Docker bridge".to_owned()
        } else if virtual_interface {
            "Virtual network interface".to_owned()
        } else {
            "LAN / Wi-Fi / Ethernet".to_owned()
        }
    }
}

fn selected_address(address: &str) -> NetworkAddressSnapshot {
    NetworkAddressSnapshot {
        address: address.to_owned(),
        interface_name: "selected".to_owned(),
        display_name: "User-selected address".to_owned(),
        category: "Specific bind address".to_owned(),
        virtual_interface: false,
    }
}

fn is_advertisable_ipv4(address: Ipv4Addr) -> bool {
    !address.is_loopback() && !address.is_link_local() && !address.is_unspecified()
}

fn is_virtual_interface(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower.starts_with("virbr")
        || lower.starts_with("vboxnet")
        || lower.starts_with("vmnet")
        || lower.starts_with("docker")
        || lower.starts_with("podman")
        || lower.starts_with("cni")
        || lower.starts_with("veth")
        || lower.starts_with("br-")
}

#[cfg(test)]
mod tests {
    use super::NetworkAddressResolver;

    #[test]
    fn keeps_the_same_address_distinct_across_interfaces() {
        assert_ne!(
            NetworkAddressResolver::interface_address_key("eth0", "192.168.1.10"),
            NetworkAddressResolver::interface_address_key("wlan0", "192.168.1.10")
        );
    }

    #[test]
    fn classifies_tunnels_virtual_bridges_and_containers() {
        assert_eq!(
            NetworkAddressResolver::classify_interface("wg0", "WireGuard", true),
            "VPN / tunnel"
        );
        assert_eq!(
            NetworkAddressResolver::classify_interface("virbr0", "libvirt", true),
            "Virtual machine bridge"
        );
        assert_eq!(
            NetworkAddressResolver::classify_interface("docker0", "docker0", true),
            "Container / Docker bridge"
        );
        assert_eq!(
            NetworkAddressResolver::classify_interface("wlp2s0", "Intel Wi-Fi", false),
            "LAN / Wi-Fi / Ethernet"
        );
    }

    #[test]
    fn filters_container_and_tailscale_interfaces() {
        assert!(NetworkAddressResolver::is_container_interface("docker0", ""));
        assert!(NetworkAddressResolver::is_container_interface("br-a1b2c3d4", ""));
        assert!(NetworkAddressResolver::is_tailscale_interface("tailscale0", ""));
        assert!(!NetworkAddressResolver::is_container_interface("enp1s0", "Ethernet"));
        assert!(!NetworkAddressResolver::is_tailscale_interface("wlp2s0", "Wi-Fi"));
    }

    #[test]
    fn selected_bind_address_remains_visible_when_it_has_no_interface_metadata() {
        let addresses =
            NetworkAddressResolver::network_addresses_for(Some("203.0.113.27"));
        assert_eq!(addresses.len(), 1);
        assert_eq!(addresses[0].address, "203.0.113.27");
        assert_eq!(addresses[0].interface_name, "selected");
    }
}
