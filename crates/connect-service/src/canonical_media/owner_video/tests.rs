use super::*;

fn mapped() -> ReplacementVideo {
    let port = |target: &str| ReplacementVideoStream {
        previous: "old-camera".into(),
        replacement: target.to_owned(),
    };
    ReplacementVideo {
        publications: vec![port("preview-A")],
        receivers: vec![port("public-B")],
    }
}

#[test]
fn private_preview_may_not_rewrite_the_frozen_public_mapping() {
    let original = Video::new(&mapped(), true, true, || {
        Ok(("reservation".into(), "nonce".into()))
    })
    .expect("setup");
    let private = original.private();
    assert!(private.publications.is_empty());
    assert_eq!(private.receivers[0].replacement.as_str(), "preview-A");
    assert_eq!(private.receivers[0].previous.as_str(), "old-camera");
    assert_eq!(
        original.mapping.receivers[0].replacement.as_str(),
        "public-B"
    );
    let saved = original.reserved.as_ref().expect("A/B setup");
    assert!(saved.precut_bridge);
    let echo = wire(saved);
    echo.validate_mapping("preview-A", "public-B")
        .expect("unchanged mapping");
    assert_eq!(echo.reservation_id, "reservation");
    assert_eq!(echo.nonce, "nonce");
    assert!(echo.validate_mapping("public-B", "preview-A").is_err());
}

/// A new device is told where a picture begins only for a stream on which
/// it is shown one before the switch.
#[test]
fn a_new_device_is_shown_a_picture_only_on_its_private_receiver() {
    let stream = |name: &str| StreamId::from_string(name);
    let native =
        Video::new(&mapped(), false, false, || panic!("no RTC setup")).expect("ordinary native");
    assert!(native.shows(&stream("public-B")));
    // "preview-A" is that device's own camera.
    assert!(!native.shows(&stream("preview-A")));
    assert!(!native.shows(&stream("old-camera")));
    assert!(!native.shows(&stream("somebody-else")));

    let browser = Video::new(&mapped(), true, true, || {
        Ok(("reservation".into(), "nonce".into()))
    })
    .expect("setup");
    assert!(browser.shows(&stream("preview-A")));
    // This one opens only with the switch.
    assert!(!browser.shows(&stream("public-B")));
}

#[test]
fn only_a_valid_rtc_pair_can_reserve_public_b() {
    let mut invalid = mapped();
    invalid.receivers.clear();
    assert!(Video::new(&invalid, true, false, || panic!(
        "must validate before issuing"
    ))
    .is_err());
    invalid = mapped();
    invalid.receivers[0].replacement = invalid.publications[0].replacement.clone();
    assert!(Video::new(&invalid, true, false, || panic!("cannot share a role")).is_err());
    let native =
        Video::new(&mapped(), false, false, || panic!("no RTC setup")).expect("ordinary native");
    assert!(native.reserved.is_none());
    assert_eq!(native.private(), native.mapping);
}

#[test]
fn a_receipt_names_the_challenged_revision_while_preparation_advances_the_live_one() {
    let challenged = connect_media::replace::target::ReadyGate::STREAM_REVISION;
    let binding = serde_json::json!({
        "stream_id":"public-B", "stream_generation":1, "codec":"vp8", "payload_type":120, "mid":"2"
    });
    let track = |revision: u64| {
        serde_json::json!({
            "stream_id":"public-B", "stream_generation":1, "stream_revision":revision,
            "codec_binding_id":"vp8.120.2", "physical_receiver_incarnation":"receiver",
            "medium":"video"
        })
    };
    ready::receipt_digest(&track(challenged), &binding).expect("the signed challenge is echoed");
    // The browser never sees the live revision, so it cannot be accepted.
    assert!(ready::receipt_digest(&track(challenged + 1), &binding).is_err());
}
