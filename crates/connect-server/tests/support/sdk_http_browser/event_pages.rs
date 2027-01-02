//! Snapshot, event page and observation page, checked by the package in a
//! real browser. Their check once used Node's `Buffer`, which no browser has.
use super::*;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "Explicit installed Chrome via CONNECT_GATE6_CHROME; the browser package must be built"]
async fn browser_sdk_checks_event_pages_without_node_buffer() {
    let stage = Stage::start().await;
    stage
        .group(
            "event_pages",
            &[
                "BrowserHttpClient.conversationSnapshot (always refused by the server)",
                "BrowserHttpClient.conversationEvents (always refused by the server)",
                "BrowserHttpClient.sessionObservations",
                "the rules of the check",
            ],
            &[
                "conversation.get",
                "conversation.subscribe",
                "session.observation",
                "session_get",
                "resolve",
                "send",
            ],
            json!({"control": ["session.invite"]}),
        )
        .await;
    stage.close().await;
}

/// Every file the browser entry loads, searched for what only Node has. A
/// browser has no `Buffer`, no `process`, no `require` and no `node:` module;
/// a check that used one answered "invalid" for every page (see above).
#[test]
fn browser_sdk_files_use_nothing_that_only_node_has() {
    let dist = installed_sdks::typescript_dist();
    let (mut seen, mut todo) = (std::collections::BTreeSet::new(), vec!["browser.js".to_owned()]);
    let mut found = Vec::new();
    while let Some(name) = todo.pop() {
        if !seen.insert(name.clone()) {
            continue;
        }
        let text = std::fs::read_to_string(dist.join(&name))
            .unwrap_or_else(|_| panic!("the browser entry loads {name}, which is not built"));
        for (number, line) in text.lines().enumerate() {
            // Modules this one loads, by a static or a dynamic import.
            for quote in ['"', '\''] {
                for part in line.split(quote).skip(1).step_by(2) {
                    if let Some(module) = part.strip_prefix("./").filter(|m| m.ends_with(".js")) {
                        todo.push(module.to_owned());
                    }
                    if part.starts_with("node:") {
                        found.push(format!("{name}:{}: {part}", number + 1));
                    }
                }
            }
            let code = line.trim_start();
            if code.starts_with("//") || code.starts_with('*') || code.starts_with("/*") {
                continue;
            }
            for word in ["Buffer", "process", "require", "__dirname", "setImmediate"] {
                for (at, _) in code.match_indices(word) {
                    let before = code[..at].chars().next_back();
                    let after = code[at + word.len()..].chars().next();
                    let own_word = !before.is_some_and(|c| c.is_alphanumeric() || "_$.".contains(c))
                        && !after.is_some_and(|c| c.is_alphanumeric() || "_$".contains(c));
                    let rest = &code[at + word.len()..];
                    let used = match word {
                        "process" => after == Some('.'),
                        // Loading a module by name, not a method called so.
                        "require" => rest.starts_with("(\"") || rest.starts_with("('"),
                        _ => true,
                    };
                    if own_word && used {
                        found.push(format!("{name}:{}: {}", number + 1, code.trim_end()));
                    }
                }
            }
        }
    }
    assert!(seen.len() > 50, "the walk found only {} files", seen.len());
    assert!(found.is_empty(), "only Node has these:\n{}", found.join("\n"));
}
