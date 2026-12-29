# Wi-Fi File Drop

A fast, zero-cloud local Wi-Fi file & text transfer app. Run the standalone Windows desktop app on your PC and scan the QR code from your phone's browser — **no phone app installation, no passwords, and 0 MB of internet data used**.

## Features

- **Standalone Windows Desktop App** — Native window, custom icon, system tray, and automatic saving to `Downloads\Wi-Fi File Drop` with one-click **Open** / **Show in Folder**.
- **QR Code Web Client for Phones** — Scan the QR code with Safari or Chrome (supports iPhone *Add to Home Screen* with custom icon).
- **IDM-Style Multi-Stream Transfers** — Selectable `1 / 2 / 4 / 6 / 8` parallel TCP streams for both uploads and downloads, 8 MB buffers, and zero-copy disk writes.
- **Live Background Sync & Progress** — Automatic background refresh, live cross-device progress bars, and elapsed time + speed results.
- **Wi-Fi Device Auto-Discovery** — Finds other PCs running Wi-Fi File Drop and connected phones on the same Wi-Fi.
- **Light & Dark Mode** — Clean Blue & White light mode plus a Dark Mode toggle.
- **Self-Updating** — Automatically checks GitHub Releases and updates itself with one click.

## Download & Install

Grab the latest Windows installer (`Wi-Fi File Drop Setup *.exe`) from the [Releases](https://github.com/toptopvibecoder/wifi-file-drop/releases) page.

## Development

```bash
npm install
npm start       # Run desktop app in dev mode
npm run build   # Build Windows NSIS installer in dist/
```

To publish a new auto-updating release, bump `"version"` in `package.json` and push a matching git tag (e.g. `v1.0.1`). GitHub Actions will build and publish the installer automatically.
