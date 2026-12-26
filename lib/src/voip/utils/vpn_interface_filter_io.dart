// vir-fix 2026-12-26 (FIX-H): discover IPv4 addresses bound to VPN tunnel
// interfaces (tun*/wg*/tap*/ipsec*/utun*). When a Linux client is the DTLS
// server, its ServerHello flight carries the certificate chain and can
// exceed the VPN tunnel MTU (sing-box tun0 = 1380), fragments drop, the
// handshake retransmits 6–8× and times out. By refusing to advertise ICE
// candidates whose base sits on a VPN interface we force media onto the
// physical interface (WiFi / Ethernet) where MTU 1500 accommodates the
// full flight.

import 'dart:io';

Future<Set<String>> collectVpnInterfaceIPs() async {
  final out = <String>{};
  if (!Platform.isLinux && !Platform.isMacOS) return out;
  try {
    final nics = await NetworkInterface.list(
      includeLoopback: false,
      includeLinkLocal: false,
      type: InternetAddressType.IPv4,
    );
    for (final nic in nics) {
      final n = nic.name.toLowerCase();
      if (n.startsWith('tun') ||
          n.startsWith('wg') ||
          n.startsWith('tap') ||
          n.startsWith('utun') ||
          n.startsWith('ipsec') ||
          n.startsWith('ppp') ||
          n.contains('vpn')) {
        for (final addr in nic.addresses) {
          out.add(addr.address);
        }
      }
    }
  } catch (_) {
    // NetworkInterface.list may throw on sandboxed platforms; ignore.
  }
  return out;
}

bool isLinuxDesktop() => Platform.isLinux;
