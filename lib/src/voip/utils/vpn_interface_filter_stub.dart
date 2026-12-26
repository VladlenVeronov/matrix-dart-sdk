// vir-fix 2026-12-26 (FIX-H): stub for web; VoIP VPN filter is Linux-only.

Future<Set<String>> collectVpnInterfaceIPs() async => const <String>{};

bool isLinuxDesktop() => false;
