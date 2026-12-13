#![allow(clippy::unwrap_used)] // Behaviour assertions deliberately panic.
//! SIP and telephone behaviour through public client/server interfaces and a
//! real SIP peer only. No SQL, no table names, no fault triggers.
mod gate3_support;
#[path = "behaviour/sip_admission.rs"]
mod sip_admission;
#[path = "behaviour/sip_inbound.rs"]
mod sip_inbound;
#[path = "behaviour/sip_native.rs"]
mod sip_native;
#[path = "behaviour/sip_phone.rs"]
mod sip_phone;
#[path = "behaviour/sip_support.rs"]
mod sip_support;
