mod agent;
mod auth;
mod commands;
mod config;
mod containment;
mod context_migration;
mod credentials;
mod custom_commands;
mod decisions;
pub mod domain;
mod error;
mod extensions;
mod git;
mod guidance;
mod guidance_scope;
mod harness;
mod harnesses;
mod mcp;
mod mcp_import;
mod permissions;
mod persistence;
mod plans;
mod profile;
mod project_memory;
mod providers;
mod review;
mod scheduler;
mod skills;
mod state;
mod tools;
mod transcript;
mod usage;
mod workspaces;

use std::{path::Path, sync::Arc, time::SystemTime};
use tauri::Manager;

/// Handle the reserved containment-launcher argument before Tauri starts.
///
/// Returns `Some(exit_code)` when this process is the launcher; `main` exits
/// with that code without creating a window or touching application state.
/// Returns `None` for a normal desktop launch.
pub fn run_containment_launcher_if_requested() -> Option<i32> {
    containment::run_launcher_if_requested()
}

pub fn run() {
    tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_clipboard_manager::init())
        .plugin(tauri_plugin_process::init())
        .plugin(tauri_plugin_updater::Builder::new().build())
        .setup(|app| {
            let data_dir = app.path().app_data_dir()?;
            let config_dir = app.path().app_config_dir()?;
            let log_dir = app.path().app_log_dir()?;
            for directory in [&data_dir, &config_dir, &log_dir] {
                std::fs::create_dir_all(directory)?;
            }
            prune_old_logs(&log_dir);
            let file_appender = tracing_appender::rolling::daily(log_dir, "jevcode.jsonl");
            let (writer, guard) = tracing_appender::non_blocking(file_appender);
            tracing_subscriber::fmt()
                .json()
                .with_ansi(false)
                .with_env_filter(
                    tracing_subscriber::EnvFilter::try_from_default_env()
                        .unwrap_or_else(|_| "jevcode_lib=info".into()),
                )
                .with_writer(writer)
                .try_init()
                .ok();
            app.manage(guard);
            let state = Arc::new(state::AppState::new(
                persistence::Database::open(&data_dir.join("jevcode.sqlite"))?,
                config::AppConfig::load(&config_dir)?,
                credentials::CredentialStore,
            ));
            // In development, opening the application source is useful and reversible.
            #[cfg(debug_assertions)]
            if state.database.projects()?.is_empty() {
                if let Ok(directory) = std::env::current_dir() {
                    let root = if directory
                        .file_name()
                        .is_some_and(|name| name == "src-tauri")
                    {
                        directory.parent().unwrap_or(&directory)
                    } else {
                        &directory
                    };
                    if root.join("package.json").is_file() {
                        let _ = workspaces::open_project(&state.database, &root.to_string_lossy());
                    }
                }
            }
            tracing::info!(
                version = env!("CARGO_PKG_VERSION"),
                "Octran Code initialized"
            );
            app.manage(state);
            let scheduler_state = app.state::<state::SharedState>().inner().clone();
            let scheduler_app = app.handle().clone();
            tauri::async_runtime::spawn(scheduler::run(scheduler_state, scheduler_app));
            Ok(())
        })
        .on_window_event(|window, event| {
            if matches!(event, tauri::WindowEvent::CloseRequested { .. }) {
                if let Some(state) = window.app_handle().try_state::<state::SharedState>() {
                    if let Ok(previews) = state.task_previews.lock() {
                        for cancel in previews.values() {
                            let _ = cancel.send(true);
                        }
                    }
                }
            }
        })
        .invoke_handler(tauri::generate_handler![
            commands::bootstrap,
            commands::containment_status,
            commands::set_project_reduced_safety,
            commands::set_reduced_safety_allowed,
            commands::open_project,
            commands::create_project,
            commands::remove_project_from_recents,
            commands::update_project_settings,
            commands::scan_project_context,
            commands::import_project_context,
            commands::effective_context,
            commands::list_skills,
            commands::list_custom_commands,
            commands::preview_custom_command,
            commands::convert_custom_command,
            commands::scan_mcp_imports,
            commands::detect_harnesses,
            commands::run_task_harness,
            commands::import_mcp_servers,
            commands::create_task_plan,
            commands::list_task_plans,
            commands::update_task_plan,
            commands::add_plan_comment,
            commands::set_plan_comment_resolved,
            commands::remove_plan_comment,
            commands::import_task_transcript,
            commands::export_task_plan,
            commands::export_task_transcript,
            commands::task_plan_handoff,
            commands::export_project_profile,
            commands::preview_project_profile,
            commands::apply_project_profile,
            commands::list_project_memories,
            commands::save_project_memory,
            commands::refresh_project_memory_source,
            commands::delete_project_memory,
            commands::list_project_directory,
            commands::project_overview,
            commands::project_branches,
            commands::switch_project_branch,
            commands::reveal_project,
            commands::reveal_application_logs,
            commands::get_app_diagnostics,
            commands::open_latest_release,
            commands::run_project_terminal,
            commands::run_task_terminal,
            commands::start_task_preview,
            commands::stop_task_preview,
            commands::open_task_preview,
            commands::create_scheduled_task,
            commands::list_scheduled_tasks,
            commands::list_scheduled_task_runs,
            commands::set_scheduled_task_enabled,
            commands::delete_scheduled_task,
            commands::project_branch,
            commands::project_task_worktrees,
            commands::task_worktree_diff,
            commands::commit_task_worktree,
            commands::create_task_draft_pr,
            commands::task_worktree_pull_request_status,
            commands::apply_task_worktree,
            commands::remove_task_worktree,
            commands::create_session,
            commands::update_session_model,
            commands::set_default_model,
            commands::toggle_model_favorite,
            commands::send_message,
            commands::rename_session,
            commands::archive_session,
            commands::resume_session,
            commands::set_session_pinned,
            commands::queue_follow_up,
            commands::remove_queued_follow_up,
            commands::delete_session,
            commands::duplicate_session,
            commands::fork_session,
            commands::resolve_permission,
            commands::cancel_session,
            commands::connect_provider,
            commands::disconnect_provider,
            commands::validate_provider_auth,
            commands::refresh_provider_auth,
            commands::get_provider_auth_status,
            commands::get_openai_auth_status,
            commands::openai_auth_status,
            commands::openai_auth_refresh,
            commands::openai_auth_start,
            commands::openai_auth_copy_link,
            commands::openai_auth_cancel,
            commands::openai_auth_logout,
            commands::openai_auth_select_account,
            commands::openai_auth_use_api_key,
            commands::google_auth_start,
            commands::google_auth_cancel,
            commands::google_auth_status,
            commands::google_auth_select_account,
            commands::google_auth_set_cloud_project,
            commands::google_auth_logout,
            commands::google_auth_refresh,
            commands::google_auth_select_method,
            commands::google_auth_disconnect_api_key,
            commands::get_provider_account_info,
            commands::get_provider_available_models,
            commands::get_jev_decision_preferences,
            commands::get_jev_availability,
            commands::connect_jev_api_key,
            commands::disconnect_jev,
            commands::save_jev_decision_preferences,
            commands::get_jev_decision_usage,
            commands::get_jev_evaluations,
            commands::run_jev_evaluation,
            commands::frontend_log,
            commands::set_permission_mode,
            commands::save_update_preferences,
            commands::list_permission_rules,
            commands::revoke_permission_rule,
            commands::list_mcp_servers,
            commands::save_mcp_server,
            commands::set_mcp_server_enabled,
            commands::delete_mcp_server,
            commands::connect_mcp_server,
            commands::disconnect_mcp_server,
            commands::session_changes,
            commands::session_file_diff,
            commands::review_file_action,
            commands::review_all_action
        ])
        .run(tauri::generate_context!())
        .expect("Octran Code could not start; check configuration and application logs");
}

fn prune_old_logs(directory: &Path) {
    const RETENTION: std::time::Duration = std::time::Duration::from_secs(30 * 24 * 60 * 60);
    let Ok(entries) = std::fs::read_dir(directory) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        if !name.to_string_lossy().starts_with("jevcode.jsonl.") {
            continue;
        }
        let Ok(kind) = entry.file_type() else {
            continue;
        };
        if !kind.is_file() {
            continue;
        }
        let expired = entry
            .metadata()
            .and_then(|metadata| metadata.modified())
            .ok()
            .and_then(|modified| SystemTime::now().duration_since(modified).ok())
            .is_some_and(|age| age > RETENTION);
        if expired {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}
