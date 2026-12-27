//! The last public description of each stream of a released connection. It
//! names no codec, port or grant, and a restart cannot change it.
use super::*;

/// As many as one live connection may describe, ended ones included.
const MAX: usize = 64;
const MAX_REVISION: u64 = 9_007_199_254_740_991;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EndedStream {
    pub id: String,
    pub medium: String,
    pub revision: u64,
}

pub(super) fn validate(streams: &[EndedStream]) -> Result<()> {
    let mut ids = std::collections::BTreeSet::new();
    if streams.len() > MAX {
        return Err(BAD);
    }
    for stream in streams {
        check::id(&stream.id, "ended stream")?;
        if !ids.insert(&stream.id)
            || !matches!(
                stream.medium.as_str(),
                "audio" | "video" | "screen" | "data"
            )
            || !(1..=MAX_REVISION).contains(&stream.revision)
        {
            return Err(BAD);
        }
    }
    Ok(())
}

#[test]
fn a_release_without_streams_keeps_its_old_bytes_and_a_wrong_list_is_refused() {
    let release = |streams| Event::Public {
        generation: 2,
        revision: 2,
        events: vec![],
        streams,
    };
    let old = r#"{"Public":{"generation":2,"revision":2,"events":[]}}"#;
    assert_eq!(serde_json::to_string(&release(vec![])).unwrap(), old);
    let Event::Public { streams, .. } = serde_json::from_str(old).unwrap() else {
        panic!("expected a public release")
    };
    assert!(streams.is_empty());
    let voice = EndedStream {
        id: "voice".into(),
        medium: "audio".into(),
        revision: 3,
    };
    validate(&[voice.clone()]).unwrap();
    assert!(validate(&[voice.clone(), voice.clone()]).is_err());
    for wrong in [
        EndedStream {
            medium: "other".into(),
            ..voice.clone()
        },
        EndedStream {
            revision: 0,
            ..voice.clone()
        },
        EndedStream {
            id: String::new(),
            ..voice.clone()
        },
    ] {
        assert!(validate(&[wrong]).is_err());
    }
    let many: Vec<_> = (0..=MAX)
        .map(|n| EndedStream {
            id: format!("s-{n}"),
            ..voice.clone()
        })
        .collect();
    validate(&many[..MAX]).unwrap();
    assert!(validate(&many).is_err());
}
