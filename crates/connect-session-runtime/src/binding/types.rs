//! Values that cross the binding index's boundary.
use crate::ids::{InvalidId, TenantId, MAX_ID_BYTES};
use std::fmt;

/// Most resources one binding may name. Same bound as today's
/// `terminal_reserve BETWEEN 1 AND 257` (resources plus one).
pub const MAX_RESOURCES: usize = 256;

macro_rules! bounded_id {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $name(Box<str>);

        impl $name {
            pub fn new(value: impl Into<String>) -> Result<Self, InvalidId> {
                let value = value.into();
                if value.is_empty() || value.len() > MAX_ID_BYTES {
                    return Err(InvalidId);
                }
                Ok(Self(value.into_boxed_str()))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

bounded_id!(
    /// The authenticated identity (owner) the entry acts for.
    IdentityId
);
bounded_id!(
    /// The credential that authorized the entry.
    CredentialId
);
bounded_id!(
    /// The peer signing key that proved the request.
    KeyId
);
bounded_id!(
    /// The device the key belongs to.
    DeviceId
);
bounded_id!(
    /// The `connection.prepare` (or consultation preparation) record the
    /// entry was admitted under.
    PreparationId
);
bounded_id!(
    /// One recipient the entry's facts are addressed to (today an element of
    /// `resources_json`).
    ResourceId
);

/// The frozen resource list: sorted, without duplicates, at most
/// [`MAX_RESOURCES`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Resources(Box<[ResourceId]>);

impl Resources {
    pub fn new(ids: impl IntoIterator<Item = ResourceId>) -> Result<Self, InvalidId> {
        let mut v: Vec<ResourceId> = ids.into_iter().collect();
        v.sort();
        v.dedup();
        if v.len() > MAX_RESOURCES {
            return Err(InvalidId);
        }
        Ok(Self(v.into_boxed_slice()))
    }

    pub fn as_slice(&self) -> &[ResourceId] {
        &self.0
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Terminal reserve: one journal unit per resource plus the operation's
    /// own fact. Between 1 and 257, as `terminal_reserve` is today.
    pub fn reserve(&self) -> u16 {
        // len <= 256 by construction.
        self.0.len() as u16 + 1
    }
}

/// The durable store's integer keys of the entry's tenant and identity,
/// assigned once at provisioning (credential or identity creation) and
/// carried here, so a command admitted under the binding writes them without
/// looking either up. A refresh keeps them: it never changes the identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct DurableKeys {
    /// `tenant_k` of the binding's tenant.
    pub tenant: i64,
    /// `principal_k` of the binding's identity, within that tenant.
    pub principal: i64,
}

/// The authority an entry was admitted under. Immutable except through
/// [`super::BindingIndex::refresh`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Binding {
    pub tenant: TenantId,
    pub identity: IdentityId,
    /// Durable keys of `tenant` and `identity` (provisioning assigned them).
    pub keys: DurableKeys,
    pub credential: CredentialId,
    pub key: KeyId,
    pub device: DeviceId,
    /// Source lease expiry in caller ticks: the earliest of the credential's
    /// and the key's expiry at admission. At this tick the entry is fenced.
    pub source_expires_at: u64,
    pub resources: Resources,
    pub preparation: PreparationId,
}

impl Binding {
    /// The four subjects whose revocation reaches this binding.
    pub fn subjects(&self) -> [Subject; 4] {
        let s = |kind| Subject {
            tenant: self.tenant.clone(),
            kind,
        };
        [
            s(SubjectKind::Identity(self.identity.clone())),
            s(SubjectKind::Credential(self.credential.clone())),
            s(SubjectKind::Key(self.key.clone())),
            s(SubjectKind::Device(self.device.clone())),
        ]
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum SubjectKind {
    Identity(IdentityId),
    Credential(CredentialId),
    Key(KeyId),
    Device(DeviceId),
}

/// Something that can be revoked, scoped to its tenant.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Subject {
    pub tenant: TenantId,
    pub kind: SubjectKind,
}

/// A credential refresh applied to a live entry (same identity and tenant).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refresh {
    pub credential: CredentialId,
    pub key: KeyId,
    pub device: DeviceId,
    pub source_expires_at: u64,
    /// Must be above the entry's current epoch (0 after bind).
    pub epoch: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FenceCause {
    Revoked(Subject),
    /// The source lease passed at `at`.
    Expired {
        at: u64,
    },
}

/// One holder that lost its authority. The host delivers it to the turn of
/// the Session that owns the holder, which fences the holder's routes
/// (`Session::detach` for a Connection) and retires the entry with
/// `RetireCause::Revoked`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fence<H> {
    pub holder: H,
    pub binding: Binding,
    pub cause: FenceCause,
}

/// An identity was revoked: every membership of that identity in the tenant
/// must be closed, including members with no live entry. The host routes
/// this to the conversation owners (identity to conversation lookup is
/// theirs) as a removal under the revocation's original.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemberNotice {
    pub tenant: TenantId,
    pub identity: IdentityId,
}

/// The result of one revocation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Revocation<H> {
    pub subject: Subject,
    /// Exactly the holders bound to the subject, already unbound.
    pub fences: Vec<Fence<H>>,
    /// Set for an identity revocation only.
    pub member: Option<MemberNotice>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BindError {
    AlreadyBound,
    Unbound,
    Expired,
    Revoked(Subject),
    StaleEpoch,
}

/// Why [`super::BindingIndex::grant`] refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// Never bound, released, revoked or expired and already fenced.
    Unbound,
    /// The source lease has passed; its fence may not have run yet.
    Expired,
}
