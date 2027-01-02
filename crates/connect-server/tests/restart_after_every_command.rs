//! Whatever a person or a phone was told to do, the server starts again.
//!
//! One test for each group of commands. Every command is done, refused and
//! failed. After each of them the installation is copied as a power cut would
//! leave it, and a server starts on the copy. A start that is refused names
//! the command before it. At the end of a group the server itself is stopped,
//! started, killed and started, and everybody reads what they read before.
#![recursion_limit = "256"]
#![allow(clippy::unwrap_used)]
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_client::{
    application::{ApplicationClient, ApplicationClientConfig},
    canonical::{CanonicalClient, CanonicalClientConfig, CanonicalHttpClient, CommandScope},
    session_control::{Action, Request},
    ClientConfig,
};
use connect_protocol::{
    connection_control::OfferIntent,
    provisioning::*,
    transitions::{
        HoldTreatment, OutgoingDisposition, RoleScope, TransitionCommand, TransitionIntent,
    },
};
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::init,
    config::ServerConfig,
};
use connect_store::Scope;
use rvoip_uctp::{
    substrate::{
        observe_native_media_datagram, pack_rtp_datagram, ObservedNativeMediaDatagram, RtpDatagram,
        RtpMediaPayload,
    },
    v2::{payloads::OperationState, Envelope},
};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{
        atomic::{AtomicU8, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::time::Instant;

#[path = "support/canonical_listener_fixture.rs"]
mod canonical_listener_fixture;
#[path = "support/canonical_native_connections/identities.rs"]
mod canonical_native_connections;
#[path = "behaviour/connection_offer_support.rs"]
#[allow(dead_code)]
mod connection_offer_support;
#[path = "behaviour/private_support.rs"]
#[allow(dead_code)]
mod private_support;
#[path = "behaviour/replace_harness.rs"]
mod replace_harness;
#[path = "behaviour/replace_support.rs"]
#[allow(dead_code)]
mod replace_support;
#[path = "behaviour/sip_harness.rs"]
mod sip_harness;
#[path = "behaviour/telephone_shared.rs"]
mod telephone_shared;
use canonical_listener_fixture::*;
use canonical_native_connections as identities;

#[path = "restart_after_every_command/codec.rs"]
mod codec;
#[path = "restart_after_every_command/people.rs"]
mod people;
#[path = "restart_after_every_command/phones.rs"]
mod phones;
#[path = "restart_after_every_command/private_talk.rs"]
mod private_talk;
#[path = "restart_after_every_command/running_call.rs"]
mod running_call;
#[path = "restart_after_every_command/watch.rs"]
mod watch;
use watch::*;
