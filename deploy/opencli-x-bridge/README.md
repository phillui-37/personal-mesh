# Optional OpenCLI X Bridge (`x-bridge`)

`x-bridge` is an optional, user-configured loopback component that exposes a local RSS 2.0 endpoint (`http://127.0.0.1:19830/twitter/user/{handle}`) backed by your own browser session via [OpenCLI](https://github.com/jackwener/opencli).

`personal-mesh` never stores X credentials, never automates login, and never bypasses anti-bot checks. You explicitly opt in, load the OpenCLI extension in your own browser, and sign in once.

## Mode 1: Desktop Chrome (Windows / macOS — Recommended)

Use your regular logged-in Chrome/Chromium browser on a desktop node:

1. Install OpenCLI:
   ```sh
   npm install -g @jackwener/opencli
   ```
2. Download and unpack the matching `opencli-extension-v*.zip` from the OpenCLI GitHub releases, open `chrome://extensions/`, enable **Developer mode**, and click **Load unpacked**.
3. Verify connectivity:
   ```sh
   opencli doctor
   ```
   Confirm `extensionConnected: true` and `issues: []`.
4. Build and run `x-bridge` (binds strictly to `127.0.0.1:19830` by default):
   ```sh
   go build -o bin/x-bridge ./cmd/x-bridge
   ./bin/x-bridge
   ```
5. Verify `/healthz`:
   ```sh
   curl -fsS http://127.0.0.1:19830/healthz
   ```
6. If `assistant-core` runs on a remote VPS, forward `127.0.0.1:19830` back to the VPS over SSH (`-R 127.0.0.1:19830:127.0.0.1:19830`, allowlisted via `PermitListen 127.0.0.1:19830` on the tunnel user), then set in Cockpit **System → Schedules & Housekeeping → Info Sources** (hot-reloaded) or `assistant-core` config:
   ```json
   "info_sources": {
     "enabled": true,
     "x_feed_base_url": "http://127.0.0.1:19830/twitter/user/{handle}",
     "x_feed_fallback_urls": [
       "http://127.0.0.1:19831/twitter/user/{handle}"
     ]
   }
   ```
7. **Multi-desktop fallback (e.g. Windows primary + macOS fallback)**:
   Run `x-bridge` locally on each desktop (`127.0.0.1:19830`), and reverse-forward each node to a distinct loopback port on the VPS:
   - Primary desktop (e.g. Windows): `-R 127.0.0.1:19830:127.0.0.1:19830`
   - Secondary always-on desktop (e.g. macOS): `-R 127.0.0.1:19831:127.0.0.1:19830` (add `PermitListen 127.0.0.1:19831` on the tunnel user)
   When the primary bridge is unreachable or errors out (e.g. desktop shut down), `assistant-core` automatically falls back to `x_feed_fallback_urls` in order.

## Mode 2: Headless Linux Worker (Optional Container)

If you run a dedicated headless Linux node, run Chromium inside an isolated rootless container with Xvfb, persistent user-data-dir (`0700`), explicit container `--dns=<resolver-ip>` flags (so VPN toggles do not leave stale `/etc/resolv.conf` entries), and loopback-only VNC/noVNC (`127.0.0.1:5900`, `127.0.0.1:6080`) accessed strictly through an on-demand `ssh -L 6080:127.0.0.1:6080` tunnel for your one-time sign-in.
