use super::utils::APP_HOOKS;
use insta::assert_snapshot;
use loco_gen::{collect_messages, generate, AppInfo, Component, RRgen};
use std::fs;

fn app_info(root: &std::path::Path) -> AppInfo {
    AppInfo {
        app_name: "tester".to_string(),
        working_dir: root.to_path_buf(),
    }
}

fn channel(name: &str) -> Component {
    Component::Channel {
        name: name.to_string(),
    }
}

#[test]
fn can_generate() {
    let mut settings = insta::Settings::clone_current();
    settings.set_prepend_module_to_snapshot(false);
    settings.set_snapshot_suffix("channel");
    let _guard = settings.bind_to_scope();

    let tree_fs = tree_fs::TreeBuilder::default()
        .drop(true)
        .add("src/lib.rs", "pub mod app;\npub mod controllers;\n")
        .add("src/app.rs", APP_HOOKS)
        .create()
        .unwrap();
    let rrgen = RRgen::with_working_dir(&tree_fs.root);

    let gen_result =
        generate(&rrgen, channel("chat"), &app_info(&tree_fs.root)).expect("Generation failed");
    assert_snapshot!("generate_results", collect_messages(&gen_result));

    let src = tree_fs.root.join("src");
    assert_snapshot!(
        "generate[channel_file]",
        fs::read_to_string(src.join("channels/chat.rs")).expect("channel file missing")
    );
    assert_snapshot!(
        "generate[channels_mod]",
        fs::read_to_string(src.join("channels/mod.rs")).expect("channels/mod.rs missing")
    );
    assert_snapshot!(
        "inject[lib_rs]",
        fs::read_to_string(src.join("lib.rs")).expect("lib.rs")
    );
    assert_snapshot!(
        "inject[app_rs]",
        fs::read_to_string(src.join("app.rs")).expect("app.rs")
    );
}

/// A second channel registers next to the first and leaves the one-time wiring
/// (the `channels` module, the `register_channels` hook) alone.
#[test]
fn a_second_channel_joins_the_first_without_duplicating_the_wiring() {
    let tree_fs = tree_fs::TreeBuilder::default()
        .drop(true)
        .add("src/lib.rs", "pub mod app;\npub mod controllers;\n")
        .add("src/app.rs", APP_HOOKS)
        .create()
        .unwrap();
    let rrgen = RRgen::with_working_dir(&tree_fs.root);
    let info = app_info(&tree_fs.root);

    generate(&rrgen, channel("chat"), &info).expect("first channel");
    generate(&rrgen, channel("presence"), &info).expect("second channel");
    // Running a generator again after a typo must not corrupt the tree.
    generate(&rrgen, channel("presence"), &info).expect("repeat run");

    let src = tree_fs.root.join("src");
    let channels_mod = fs::read_to_string(src.join("channels/mod.rs")).unwrap();
    assert_eq!(channels_mod.matches("pub mod chat;").count(), 1);
    assert_eq!(channels_mod.matches("pub mod presence;").count(), 1);
    assert_eq!(
        channels_mod.matches("registry.register(\"chat\"").count(),
        1
    );
    assert_eq!(
        channels_mod
            .matches("registry.register(\"presence\"")
            .count(),
        1
    );
    let app = fs::read_to_string(src.join("app.rs")).unwrap();
    assert_eq!(app.matches("fn register_channels").count(), 1);
    let lib = fs::read_to_string(src.join("lib.rs")).unwrap();
    assert_eq!(lib.matches("pub mod channels;").count(), 1);
}
