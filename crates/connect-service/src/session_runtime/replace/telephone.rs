//! Service-owned telephone calls and exact provider cleanup.
mod activation;
mod begin;
mod call;
mod handoff;
#[cfg(test)]
pub(crate) use handoff::Issued;
mod registration;
pub(crate) use call::{Call, RecordedCut, RecordedDial};
mod settlement;
pub(super) use begin::Request;
pub(super) use registration::Registration;
pub(super) use settlement::{Physical, Settlement};
