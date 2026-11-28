# Windows TUN recovery checks

The watchdog is enabled when Mihomo starts a TUN listener on Windows. It checks
whether the configured TUN adapter exists and is up every five seconds, and
checks again after a suspend/resume notification. Two consecutive failed
checks trigger a TUN recreation. Route/interface notifications continue to
flush interface and DNS connection state.

The automated Go tests cover missing/down/up adapter states, resume event
selection, and the consecutive-failure threshold. They deliberately do not
disable adapters, disconnect PPPoE, or suspend the machine: those actions can
disconnect the test runner and require environment-specific credentials.

## Manual Windows scenario matrix

Run Mihomo with `tun.enable: true` and normal logging, then verify each case:

| Scenario | Action | Expected result |
| --- | --- | --- |
| Sleep/resume | Suspend Windows, wait briefly, then resume | Resume event causes an immediate adapter check; if the adapter remains unavailable, watchdog recreates TUN after the second failed check. |
| PPPoE reconnect | Disconnect and reconnect the PPPoE session using the host's normal controls | Route/interface change is logged; interface and DNS connection caches are refreshed. TUN is recreated only if its own adapter is missing/down. |
| Wi-Fi ↔ Ethernet | Switch the active uplink using Windows network controls | Default route change appears in logs and DNS connections are reset; the TUN adapter should remain up. |
| Default route change | Change the preferred default route/metric, then restore it | Mihomo logs the route transition and refreshes interface/DNS state without repeatedly rebuilding a healthy TUN adapter. |

Do not run the disruptive scenarios on a remote machine unless you have an
independent way to restore network access.

## Detection boundary

The current watchdog detects a missing or administratively-down Windows TUN
adapter and retries after resume. A silent Wintun datapath stall while Windows
still reports the adapter as up cannot be distinguished from an idle tunnel by
interface state alone; detecting that case requires a liveness signal from the
Wintun read loop in the `sing-tun` dependency.
