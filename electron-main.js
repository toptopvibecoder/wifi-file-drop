const { app, BrowserWindow, Menu, Tray, shell, dialog } = require('electron');
const path = require('path');
const fs = require('fs');
let autoUpdater = null;
try {
  ({ autoUpdater } = require('electron-updater'));
} catch (_) {}

// Ensure single instance
const gotLock = app.requestSingleInstanceLock();
if (!gotLock) {
  app.quit();
  process.exit(0);
}

let mainWindow = null;
let tray = null;
let serverHandle = null;
let sharedDir = null;

function createWindow(port) {
  const iconPath = path.join(__dirname, 'public', 'icon.ico');
  mainWindow = new BrowserWindow({
    width: 1040,
    height: 740,
    minWidth: 740,
    minHeight: 540,
    title: 'Wi-Fi File Drop',
    icon: fs.existsSync(iconPath) ? iconPath : undefined,
    backgroundColor: '#ffffff',
    autoHideMenuBar: true,
    show: false,
    webPreferences: {
      nodeIntegration: false,
      contextIsolation: true,
    },
  });

  // Hide default File/Edit/View menu bar for a clean native app look
  Menu.setApplicationMenu(null);

  // Open external http/https links in the system browser
  mainWindow.webContents.setWindowOpenHandler(({ url }) => {
    if (/^https?:\/\//i.test(url)) {
      shell.openExternal(url);
    }
    return { action: 'deny' };
  });

  mainWindow.once('ready-to-show', () => {
    mainWindow.show();
  });

  mainWindow.on('closed', () => {
    mainWindow = null;
  });

  mainWindow.loadURL(`http://127.0.0.1:${port}`);
}

function createTray() {
  const iconPath = path.join(__dirname, 'public', 'icon.ico');
  if (!fs.existsSync(iconPath)) return;
  try {
    tray = new Tray(iconPath);
    tray.setToolTip('Wi-Fi File Drop');
    const menu = Menu.buildFromTemplate([
      {
        label: 'Open Wi-Fi File Drop',
        click: () => {
          if (mainWindow) {
            if (mainWindow.isMinimized()) mainWindow.restore();
            mainWindow.show();
            mainWindow.focus();
          }
        },
      },
      {
        label: 'Open Received Files Folder',
        click: () => {
          if (sharedDir) shell.openPath(sharedDir);
        },
      },
      { type: 'separator' },
      {
        label: 'Quit',
        click: () => app.quit(),
      },
    ]);
    tray.setContextMenu(menu);
    tray.on('click', () => {
      if (mainWindow) {
        if (mainWindow.isMinimized()) mainWindow.restore();
        mainWindow.show();
        mainWindow.focus();
      }
    });
  } catch (_) {}
}

app.on('second-instance', () => {
  if (mainWindow) {
    if (mainWindow.isMinimized()) mainWindow.restore();
    mainWindow.show();
    mainWindow.focus();
  }
});

app.whenReady().then(async () => {
  // Store received files in the user's Downloads\Wi-Fi File Drop folder
  // (writable even when installed under Program Files)
  sharedDir = path.join(app.getPath('downloads'), 'Wi-Fi File Drop');
  fs.mkdirSync(sharedDir, { recursive: true });
  process.env.SHARED_DIR = sharedDir;

  const { startServer, server, broadcast } = require('./server');
  server.onOpenFolder = (dir) => shell.openPath(dir);
  server.onOpenFile = (filePath) => shell.openPath(filePath);
  server.onRevealFile = (filePath) => shell.showItemInFolder(filePath);
  server.onShutdown = () => app.quit();
  server.onInstallUpdate = () => {
    if (autoUpdater) autoUpdater.quitAndInstall();
  };
  server.onCheckUpdate = async () => {
    if (!autoUpdater || !app.isPackaged) return { status: 'dev', version: app.getVersion() };
    try {
      const res = await autoUpdater.checkForUpdates();
      const next = res && res.updateInfo && res.updateInfo.version;
      if (next && next !== app.getVersion()) {
        return { status: 'available', version: next };
      }
      return { status: 'up-to-date', version: app.getVersion() };
    } catch (_) {
      return { status: 'error', version: app.getVersion() };
    }
  };

  let started;
  try {
    started = await startServer(8080);
  } catch (err) {
    if (err && err.code === 'EADDRINUSE') {
      // Port 8080 already in use: pick an available port automatically
      started = await startServer(0);
    } else {
      dialog.showErrorBox('Wi-Fi File Drop', 'Failed to start local server:\n' + err.message);
      app.quit();
      return;
    }
  }

  serverHandle = started.server;
  createWindow(started.port);
  createTray();

  // Check GitHub Releases for app updates in the background (when packaged)
  if (autoUpdater && app.isPackaged) {
    autoUpdater.autoDownload = true;
    autoUpdater.autoInstallOnAppQuit = true;
    autoUpdater.disableDifferentialDownload = true;
    let latestVersion = '';
    autoUpdater.on('update-available', (info) => {
      latestVersion = (info && info.version) || '';
      broadcast('update_status', { status: 'downloading', version: latestVersion, percent: 0, transferred: 0, total: 0, bytesPerSecond: 0 });
    });
    autoUpdater.on('download-progress', (p) => {
      broadcast('update_status', {
        status: 'downloading',
        version: latestVersion,
        percent: p.percent || 0,
        transferred: p.transferred || 0,
        total: p.total || 0,
        bytesPerSecond: p.bytesPerSecond || 0,
      });
    });
    autoUpdater.on('update-downloaded', (info) => {
      latestVersion = (info && info.version) || latestVersion;
      broadcast('update_status', { status: 'downloaded', version: latestVersion });
    });
    autoUpdater.on('error', () => {});
    setTimeout(() => {
      autoUpdater.checkForUpdates().catch(() => {});
    }, 4000);
  }
});

app.on('window-all-closed', () => {
  app.quit();
});

app.on('before-quit', () => {
  if (tray) {
    try { tray.destroy(); } catch (_) {}
    tray = null;
  }
  if (serverHandle) {
    try { serverHandle.close(); } catch (_) {}
    serverHandle = null;
  }
});
