# Explicit remote media configuration

G6-054 is in progress. These configuration fragments document the addressing
contract; they are not a qualified deployment or a complete server configuration.
Use the existing TLS, signed control, provisioning and current authorization
configuration alongside them. Example addresses are documentation placeholders.

```toml
network_profile = "remote"

[webrtc]
profile = "opus-vp8"
max_peers = 16

[webrtc.addressing]
bind_ip = "10.0.0.8"
port_start = 50000
port_end = 50063
public_ip = "192.0.2.10"
ice_policy = "all"

[[webrtc.addressing.ice_services]]
urls = ["turn:relay.example.invalid:3478?transport=udp", "turn:relay.example.invalid:3478?transport=tcp"]
username_ref = "RTC_TURN_USER"
credential_ref = "RTC_TURN_PASSWORD"

[telephone]
bind = "10.0.0.8:5060"
media_bind_ip = "10.0.0.8"
advertised = "192.0.2.10:5060"
media_public_ip = "192.0.2.10"
media_port_start = 51000
media_port_end = 51063
routes = []
initial = []

[telephone.carrier_networks]
main_carrier = ["203.0.113.0/24", "198.51.100.7"]
```

`public_ip` and `media_public_ip` require port-preserving one-to-one NAT. Each
allocated media port keeps its number. `advertised` is the SIP signaling contact,
not the RTP address. Wildcard SIP binds additionally require concrete media and
advertised addresses. Verified Store endpoints and administrator-selected route
policies still decide telephone destinations; empty route arrays grant none.

### List each carrier's networks

When a phone call is answered, the carrier names the address for every later
request in that call: the hang-up, the check whether the call is still alive.
Often that is another machine than the one you dialled. Connect uses it only if
it is

- the address that Connect dialled, on any port, or
- inside a network that `telephone.carrier_networks` lists for the route. The key
  is the route's `route_reference`.

**Do this before you update a server with a running trunk.** Without the list, a
carrier that names another machine ends every call at the moment it is answered,
with the reason `address refused`. Carriers publish their signalling ranges. Test
with one real call per carrier, and look in the log for "names an address outside
its networks": that line has the address.

- List a private network, such as `10.1.0.0/16`, only if a phone system or a
  carrier behind your own router really is there. A public range never opens the
  private addresses inside it.
- The ranges that no carrier uses count as private too: `198.18.0.0/15`,
  `192.0.0.0/24` and `240.0.0.0/4`.
- A range wider than `/8` (IPv6: `/16`) is refused when the server starts.
- Multicast addresses and Connect's own SIP port are always refused.
- An IPv6 address that only wraps an IPv4 one (NAT64 `64:ff9b::/96`, 6to4
  `2002::/16`) is judged by the IPv4 address inside it.

Audio follows a looser rule, because carriers often use other machines for it:
any public address is fine without listing. A private, loopback or link-local
address, or one of Connect's own, counts only if it is the dialled one or in the
list. So a phone system next to Connect keeps working. A carrier behind a home
router that names its private address for audio needs that network in the list.
A dial answered with a refused audio address ends. A later offer with one gets
`488`, and the call keeps its old audio.
The audio of a call stays with the machine that its description names. Connect
sends there and listens only to that machine; the port may differ, as behind a
NAT that keeps the address. Packets from any other machine are dropped.

So only a peer whose description names the address its audio really comes from
works. A carrier or an exchange with a public media address does. A SIP phone or a
small exchange behind the NAT of a home or an office doesn't: it names its private
address and sends from its public one, so it is not heard, and listing a network
doesn't change that.

A description of the audio that can't be read is refused in the same way, because
nobody could tell which address it names.
That also holds for a body that is no SDP at all: an INVITE with a multipart
body, for instance, gets `488` on a listener or route with this rule.

ICE candidates in a description are not judged, because Connect's SIP side never
uses them. A SIP listener with both this rule and ICE refuses to start.

The same list decides who may speak in a running call. A request from any other
address gets `403` and changes nothing.

For the inbound listener, `sip.carrier_networks` is a plain list. With any network
in it, only calls from those networks are taken. With none, a call is held to the
address it came from, and that has to be a public one: the sender of a UDP packet
can put any address on it, and Connect's answers and audio would go there. A
phone system or carrier on a private, loopback or link-local address has to be in
the list, or its calls get `403`.

Protect TURN values through the server secret reference file selected by
`CONNECT_SECRET_REFERENCES`, for example:

```toml
version = 1

[references.RTC_TURN_USER]
storage = "environment"
variable = "RTC_TURN_USER"

[references.RTC_TURN_PASSWORD]
storage = "environment"
variable = "RTC_TURN_PASSWORD"
```

Keep this file and all values under protected private state. Values are read
when the canonical host is constructed; this component does not implement live
TURN credential refresh. Browser ICE credentials are separately scoped values
provided by the trusted application backend. Do not send a TURN REST shared
secret to a browser or place it in a canonical intent.

`ice_policy: "relay"` requires an explicit TURN service. The browser wrapper's
`iceTransportPolicy: "relay"` independently requires TURN and verifies that the
native peer retained that policy before an offer. Local profiles permit only
loopback addressing and ICE services. No public STUN server is implicit.

The current recorded driver patch implements TURN control over UDP/TCP with UDP
relay allocations. Secure STUN/TURN schemes refuse in that driver; they remain
unimplemented. Direct, relay, expiry, restart, loss, blocked ports and allocation
cleanup need their own execution evidence. An HTTPS health response proves
signaling reachability; audio and video still require their actual readiness and
decoded media observations. See the [owned fixture](turn-relay-rehearsal.md) and
[current evidence](../evidence/gate-6/remote-media-addressing.json).
