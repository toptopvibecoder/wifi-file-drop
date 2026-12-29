#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod server;

use std::path::PathBuf;
use tauri::{
    menu::{Menu, MenuItem},
    tray::{MouseButton, MouseButtonState, TrayIconBuilder, TrayIconEvent},
    Manager, WebviewUrl, WebviewWindowBuilder,
};

fn main() {
    tauri::Builder::default()
        .setup(|app| {
            let downloads_dir = app
                .path()
                .download_dir()
                .unwrap_or_else(|_| PathBuf::from("."));
            let shared_dir = downloads_dir.join("Wi-Fi File Drop");
            let _ = std::fs::create_dir_all(&shared_dir);

            let (port, state) = tauri::async_runtime::block_on(server::start_http_server(
                shared_dir.clone(),
            ))
            .expect("Failed to bind local HTTP server");

            let app_handle = app.handle().clone();
            *state.on_shutdown.lock().unwrap() = Some(Box::new(move || {
                app_handle.exit(0);
            }));

            // Create main window directly at our local Rust HTTP server (eliminates double-load flicker)
            let url: tauri::Url = format!("http://127.0.0.1:{}/?desktop=1", port)
                .parse()
                .expect("Invalid localhost URL");
            let mut win_builder =
                WebviewWindowBuilder::new(app, "main", WebviewUrl::External(url))
                    .title("Wi-Fi File Drop")
                    .inner_size(1040.0, 740.0)
                    .min_inner_size(740.0, 540.0)
                    .center();
            if let Some(icon) = app.default_window_icon() {
                win_builder = win_builder.icon(icon.clone())?;
            }
            let _ = win_builder.build()?;

            // System Tray
            let open_item = MenuItem::with_id(app, "open", "Open Wi-Fi File Drop", true, None::<&str>)?;
            let folder_item = MenuItem::with_id(app, "folder", "Open Received Files Folder", true, None::<&str>)?;
            let quit_item = MenuItem::with_id(app, "quit", "Quit", true, None::<&str>)?;
            let menu = Menu::with_items(app, &[&open_item, &folder_item, &quit_item])?;

            let folder_dir = shared_dir.clone();
            let mut tray_builder = TrayIconBuilder::new()
                .menu(&menu)
                .tooltip("Wi-Fi File Drop")
                .on_menu_event(move |app, event| match event.id.as_ref() {
                    "open" => {
                        if let Some(w) = app.get_webview_window("main") {
                            let _ = w.unminimize();
                            let _ = w.show();
                            let _ = w.set_focus();
                        }
                    }
                    "folder" => {
                        let _ = open::that_detached(&folder_dir);
                    }
                    "quit" => {
                        app.exit(0);
                    }
                    _ => {}
                })
                .on_tray_icon_event(|tray, event| {
                    if let TrayIconEvent::Click {
                        button: MouseButton::Left,
                        button_state: MouseButtonState::Up,
                        ..
                    } = event
                    {
                        if let Some(w) = tray.app_handle().get_webview_window("main") {
                            let _ = w.unminimize();
                            let _ = w.show();
                            let _ = w.set_focus();
                        }
                    }
                });

            if let Some(icon) = app.default_window_icon() {
                tray_builder = tray_builder.icon(icon.clone());
            }
            let _ = tray_builder.build(app);

            Ok(())
        })
        .run(tauri::generate_context!())
        .expect("error while running Wi-Fi File Drop");
}
