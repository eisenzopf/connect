use super::*;
use durable::{
    Attempt, Command, EffectKey, EffectState as Saved, IdCodec, Provider, ServerKey,
};

fn ids(secret: u8) -> IdCodec {
    IdCodec::new(&[secret; 32]).unwrap()
}
fn attempt(key: i64, provider: Provider, state: Saved) -> Attempt {
    Attempt {
        effect: EffectKey::from_raw(key),
        provider,
        state,
    }
}

#[test]
fn every_saved_provider_of_every_command_shows_a_listed_name_or_is_refused() {
    let mut shown = std::collections::BTreeSet::new();
    for command in Command::ALL {
        for saved in Provider::ALL {
            match provider(*command, *saved) {
                Some(name) => {
                    assert!(PROVIDERS.contains(&name), "{name} is not listed");
                    assert!(
                        *saved != Provider::DeviceSignal || command.signals_device(),
                        "{command:?} is named but may not be saved"
                    );
                    shown.insert(name);
                }
                // Only a device signal of a command that sends none, and
                // the writer refuses to save that one (begin_move and
                // begin_receipt ask the same `signals_device`).
                None => {
                    assert_eq!(*saved, Provider::DeviceSignal, "{command:?}");
                    assert!(!command.signals_device(), "{command:?}");
                    let refused = entry(
                        &ids(1),
                        "op_x",
                        *command,
                        &attempt(1, *saved, Saved::Confirmed),
                    );
                    assert!(matches!(refused, Err(durable::Error::Storage)));
                }
            }
        }
    }
    // The setup of a replacement is no saved attempt; its name stays listed
    // for the Store's older records.
    let unused: Vec<_> = PROVIDERS.iter().filter(|n| !shown.contains(*n)).collect();
    assert_eq!(unused, [&"native-replacement-prepare"]);
    // The contract names exactly this list.
    let contract = include_str!("../../../../contracts/connect-operations.md");
    let section = contract
        .split("## Effects of an operation")
        .nth(1)
        .expect("the contract section")
        .split("\n## ")
        .next()
        .unwrap();
    let mut named: Vec<&str> = section
        .split('`')
        .skip(1)
        .step_by(2)
        .filter(|word| PROVIDERS.contains(word))
        .collect();
    named.sort_unstable();
    named.dedup();
    let mut listed = PROVIDERS.to_vec();
    listed.sort_unstable();
    assert_eq!(named, listed);
}

#[test]
fn an_entry_carries_the_saved_state_and_the_record_and_nothing_of_the_provider() {
    for (saved, wire) in [
        (Saved::Submitting, "submitting"),
        (Saved::Confirmed, "confirmed"),
        (Saved::Failed, "failed"),
        (Saved::Unknown, "unknown"),
    ] {
        let shown = entry(
            &ids(1),
            "op_record",
            Command::ConnectionReplace,
            &attempt(7, Provider::SipReplace, saved),
        )
        .unwrap();
        let value = serde_json::to_value(&shown).unwrap();
        assert_eq!(value["state"], wire);
        assert_eq!(value["provider"], "telephone");
        assert_eq!(value["correlation_key"], "op_record");
        assert_eq!(value["idempotency"], "none");
        assert_eq!(value["attempt"], 1);
        assert_eq!(value["submission_generation"], 1);
        assert!(value["compensates_effect_id"].is_null());
        // The whole entry: nothing else can carry a number, an address, an
        // account or a Call-ID.
        let mut fields: Vec<_> = value.as_object().unwrap().keys().cloned().collect();
        fields.sort();
        assert_eq!(
            fields,
            [
                "attempt",
                "compensates_effect_id",
                "correlation_key",
                "id",
                "idempotency",
                "provider",
                "state",
                "submission_generation"
            ]
        );
    }
}

#[test]
fn an_id_is_stable_unique_and_unreadable_under_another_secret() {
    let codec = ids(1);
    let row = |keys: &[i64]| {
        keys.iter()
            .map(|key| {
                entry(
                    &codec,
                    "op_record",
                    Command::ConnectionOffer,
                    &attempt(*key, Provider::DeviceSignal, Saved::Failed),
                )
                .unwrap()
                .id
            })
            .collect::<Vec<_>>()
    };
    let first = row(&[1, 2, 3, 70]);
    // The same installation after a restart: the same codec, the same ids.
    assert_eq!(row(&[1, 2, 3, 70]), first);
    let unique: std::collections::BTreeSet<_> = first.iter().collect();
    assert_eq!(unique.len(), first.len());
    for (id, key) in first.iter().zip([1, 2, 3, 70]) {
        assert!(id.starts_with("fx_"), "{id}");
        assert_eq!(codec.decode::<EffectKey>(id).unwrap(), EffectKey::from_raw(key));
        // Another installation cannot turn it back into the key.
        assert_ne!(
            ids(2).decode::<EffectKey>(id).ok(),
            Some(EffectKey::from_raw(key))
        );
        // It is no record id and no other kind of key.
        assert!(codec.decode::<durable::OpKey>(id).is_err());
    }
    // A neighbouring key gives no neighbouring id.
    assert_ne!(
        first[0][..first[0].len() - 1],
        first[1][..first[1].len() - 1]
    );
}
