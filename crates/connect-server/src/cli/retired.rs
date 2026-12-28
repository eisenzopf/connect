//! Commands of the 0.1 server that today's server does not carry.
//!
//! Each one read or wrote files of the old kind, which `connect serve` refuses.
//! They end here, before anything is read or written, with the command's own
//! name and the current way to do the same thing.

/// One command that no longer runs.
pub struct Retired {
    /// The words after `connect` that select it.
    pub command: &'static [&'static str],
    /// Current commands that do the same thing, as the words after `connect`.
    pub commands: &'static [&'static [&'static str]],
    /// Sections of server.toml that do the same thing.
    pub sections: &'static [&'static str],
    /// The sentence shown to the person. It names every entry of `commands`
    /// and `sections`. With both empty it says that no current way exists yet.
    pub current: &'static str,
}

/// Every command that no longer runs. The test `earlier_gates_commands` runs
/// each line against the installed program and checks that the commands and
/// sections it names exist there.
pub const RETIRED: &[Retired] = &[
    Retired {
        command: &["presence-init"],
        commands: &[&["setup", "init"], &["setup", "agent-install"], &["init"]],
        sections: &["provider_messages"],
        current: "For an assistant in Codex run `connect setup init` and then \
                  `connect setup agent-install`. For chat with a Vapi assistant run \
                  `connect init` and add `[provider_messages]` to server.toml.",
    },
    Retired {
        command: &["voice-route"],
        commands: &[],
        sections: &[],
        current: "No current command assigns an assistant's voice to a conversation yet.",
    },
    Retired {
        command: &["voice-ingress"],
        commands: &[&["serve"]],
        sections: &["provider_voice"],
        current: "Add an ingress entry to `[provider_voice]` in server.toml and start \
                  `connect serve`.",
    },
    Retired {
        command: &["route"],
        commands: &[&["serve"]],
        sections: &["provider_messages"],
        current: "Add a route entry to `[provider_messages]` in server.toml and start \
                  `connect serve`.",
    },
    Retired {
        command: &["vapi-task"],
        commands: &[],
        sections: &[],
        current: "No current way gives a Vapi assistant Connect's task tools yet. This \
                  command no longer starts a second server.",
    },
    Retired {
        command: &["demo", "verify"],
        commands: &[&["setup", "demo"]],
        sections: &[],
        current: "Run `connect setup demo`.",
    },
    Retired {
        command: &["media-stdio"],
        commands: &[&["sdk-stdio"]],
        sections: &[],
        current: "Use `connect sdk-stdio` and the media interfaces of the SDKs.",
    },
];

/// What `connect init --example connected-app` answers.
pub const CONNECTED_APP: &str = "`connect init --example connected-app` is not available on \
    this server. Run `connect init --example review-loop` and use the public SDK with the \
    files it writes.";

/// The refusal for these arguments (without the program's name), if they
/// select a command that no longer runs.
pub fn refusal<S: AsRef<str>>(arguments: &[S]) -> Option<String> {
    let words: Vec<&str> = arguments.iter().map(AsRef::as_ref).collect();
    if let Some(retired) = RETIRED
        .iter()
        .find(|retired| words.starts_with(retired.command))
    {
        return Some(format!(
            "`connect {}` belongs to the 0.1 server and does not run on this one. {}",
            retired.command.join(" "),
            retired.current
        ));
    }
    let preset = words
        .windows(2)
        .any(|pair| pair == ["--example", "connected-app"])
        || words.contains(&"--example=connected-app");
    (words.first() == Some(&"init") && preset).then(|| CONNECTED_APP.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_line_names_its_command_and_what_it_points_to() {
        for retired in RETIRED {
            let mut arguments = retired.command.to_vec();
            arguments.extend(["--config", "anything"]);
            let message = refusal(&arguments).unwrap();
            assert!(message.contains(&format!("`connect {}`", retired.command.join(" "))));
            for command in retired.commands {
                assert!(
                    message.contains(&format!("`connect {}`", command.join(" "))),
                    "{message}"
                );
            }
            for section in retired.sections {
                assert!(message.contains(&format!("`[{section}]`")), "{message}");
            }
        }
    }

    #[test]
    fn current_commands_are_not_refused() {
        for arguments in [
            vec!["serve", "--config", "server.toml"],
            vec!["init", "--directory", "x", "--example", "review-loop"],
            vec!["demo"],
            vec!["setup", "demo"],
            vec!["request", "--config", "route"],
            vec!["rotate-tls", "--config", "x"],
            vec![],
        ] {
            assert_eq!(refusal(&arguments), None, "{arguments:?}");
        }
        assert_eq!(
            refusal(&["init", "--directory", "x", "--example=connected-app"]).as_deref(),
            Some(CONNECTED_APP)
        );
    }
}
