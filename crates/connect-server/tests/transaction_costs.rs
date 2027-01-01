//! What each public request writes: signed SDK clients on the real listener.
//! The budgets are the journal paths (JRN) of docs/developer/validation/storage.html.
#![recursion_limit = "256"]
#![cfg(feature = "test-support")]
#![allow(clippy::unwrap_used, dead_code)]
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_client::{
    application::{ApplicationClient, ApplicationClientConfig},
    canonical::{CanonicalClient, CanonicalClientConfig, CanonicalHttpClient, CommandScope},
    sdk::{
        self, Certainty, Client, Conversation, ConversationCloseOptions, ConversationPolicy,
        MessageHistoryQuery, MutationOptions, NonEmpty, RequestOptions, SessionMedium,
    },
    session_control::{Action, Request},
    ClientConfig,
};
use connect_protocol::provisioning::*;
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::init,
    config::ServerConfig,
};
use connect_store::Scope;
use rvoip_uctp::v2::{payloads::OperationState, Envelope};
use serde_json::{json, Value};
use std::{collections::BTreeMap, path::Path, time::Duration};
use tokio::time::Instant;

#[path = "support/canonical_listener_fixture.rs"]
mod canonical_listener_fixture;
use canonical_listener_fixture::*;
#[path = "support/canonical_native_connections/identities.rs"]
mod identities;
#[path = "support/transaction_meter.rs"]
mod transaction_meter;
use transaction_meter::{because, Meter};
#[path = "support/transaction_costs/people.rs"]
mod people;
use people::*;

#[path = "behaviour/connection_offer_support.rs"]
mod connection_offer_support;

#[path = "support/transaction_costs/authority.rs"]
mod authority;
#[path = "support/transaction_costs/calls.rs"]
mod calls;
#[path = "support/transaction_costs/calls_again.rs"]
mod calls_again;
#[path = "support/transaction_costs/changes.rs"]
mod changes;
#[path = "support/transaction_costs/conversations.rs"]
mod conversations;
#[path = "support/transaction_costs/files.rs"]
mod files;
#[path = "support/transaction_costs/invitations.rs"]
mod invitations;
#[path = "support/transaction_costs/lifetimes.rs"]
mod lifetimes;
#[path = "support/transaction_costs/messages.rs"]
mod messages;
#[path = "support/transaction_costs/reads.rs"]
mod reads;
