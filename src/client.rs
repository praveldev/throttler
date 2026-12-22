//! Who the client is: the peer of the connection, or what a trusted proxy says (TH-30 to TH-34).

use std::net::{IpAddr, Ipv6Addr, SocketAddr};

use ipnet::{IpNet, Ipv4Net};
use pravel::HeaderMap;

/// The header in which proxies name the clients before them.
const FORWARDED_FOR: &str = "x-forwarded-for";

/// The client of a request.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Client {
    /// Its address, in canonical form. `None` when the connection has none.
    pub(crate) address: Option<IpAddr>,
    /// Whether `X-Forwarded-For` was there and was ignored, because the peer is not a trusted proxy.
    pub(crate) ignored_header: bool,
}

/// Parses an address or a network of `trusted_proxies`, or returns `None`. A network of mapped IPv4 addresses
/// becomes the IPv4 network, because addresses are compared in canonical form.
pub(crate) fn parse_network(text: &str) -> Option<IpNet> {
    let network = match text.parse::<IpAddr>() {
        Ok(address) => IpNet::from(address.to_canonical()),
        Err(_) => text.parse::<IpNet>().ok()?,
    };
    if let IpNet::V6(v6) = network
        && let Some(address) = v6.addr().to_ipv4_mapped()
        && v6.prefix_len() >= 96
    {
        return Ipv4Net::new(address, v6.prefix_len() - 96)
            .ok()
            .map(IpNet::V4);
    }
    Some(network)
}

/// Finds the client (TH-30, TH-31). `X-Forwarded-For` counts only when `peer` is in `trusted`: it is read from the
/// right, past trusted proxies, and what a client writes on the left never counts.
pub(crate) fn find_client(peer: Option<IpAddr>, headers: &HeaderMap, trusted: &[IpNet]) -> Client {
    let is_trusted = |address: &IpAddr| trusted.iter().any(|network| network.contains(address));
    let Some(peer) = peer.map(|address| address.to_canonical()) else {
        return Client {
            address: None,
            ignored_header: false,
        };
    };
    if !is_trusted(&peer) {
        return Client {
            address: Some(peer),
            ignored_header: headers.contains_key(FORWARDED_FOR),
        };
    }
    // Split as bytes, so that bytes that are no text on the left do not spoil the entries on the right.
    let entries = headers
        .get_all(FORWARDED_FOR)
        .iter()
        .rev()
        .flat_map(|value| value.as_bytes().rsplit(|byte| *byte == b','))
        .map(<[u8]>::trim_ascii)
        .filter(|entry| !entry.is_empty());
    let mut client = peer;
    for entry in entries {
        let Some(address) = parse_entry(entry) else {
            break;
        };
        client = address;
        if !is_trusted(&address) {
            break;
        }
    }
    Client {
        address: Some(client),
        ignored_header: false,
    }
}

/// Reads one entry of `X-Forwarded-For`: an address, maybe with a port or in brackets.
fn parse_entry(entry: &[u8]) -> Option<IpAddr> {
    let text = std::str::from_utf8(entry).ok()?;
    let address = text
        .parse::<IpAddr>()
        .ok()
        .or_else(|| text.parse::<SocketAddr>().ok().map(|socket| socket.ip()))
        .or_else(|| {
            let inner = text.strip_prefix('[')?.strip_suffix(']')?;
            inner.parse::<Ipv6Addr>().ok().map(IpAddr::V6)
        })?;
    Some(address.to_canonical())
}

/// Returns the address that the client is counted by: IPv4 as it is, IPv6 cut to its first `prefix` bits, because
/// one client has a whole network of them. `prefix` is 1 to 128.
pub(crate) fn group(address: IpAddr, prefix: u8) -> IpAddr {
    match address {
        IpAddr::V4(_) => address,
        IpAddr::V6(v6) => {
            let shift = 128_u32.saturating_sub(u32::from(prefix));
            let mask = u128::MAX.checked_shl(shift).unwrap_or(0);
            IpAddr::V6(Ipv6Addr::from(u128::from(v6) & mask))
        }
    }
}
