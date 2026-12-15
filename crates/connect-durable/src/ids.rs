//! External IDs: a keyed permutation of the integer key.
//!
//! A server-issued ID is `prefix` + 16 lowercase hex digits of a 64-bit
//! block cipher applied to the key under the installation's secret. The
//! cipher is a balanced Feistel network over two 32-bit halves with ten
//! rounds (the round count of NIST SP 800-38G FF1); each round function is
//! HMAC-SHA-256 (the workspace's RustCrypto `hmac` and `sha2` crates) keyed
//! with the secret, over the keyspace tweak, the round number and the right
//! half. Luby-Rackoff: a Feistel network with at least four rounds of a
//! pseudorandom function is a strong pseudorandom permutation, so no
//! primitive is invented here; only the construction is.
//!
//! Consequences:
//! - IDs cannot be enumerated: neighbouring keys have unrelated IDs.
//! - A forged or enumerated ID decodes to a uniformly random 64-bit value,
//!   which is a live key with probability `live keys / 2^64`; writers and
//!   reads then find no row (or refuse a key outside every reserved
//!   block), so it is refused.
//! - Decoding needs no read and no map.
use crate::keys::ServerKey;
use crate::{Error, Result};
use hmac::{Hmac, Mac};
use sha2::Sha256;

const ROUNDS: u8 = 10;

/// Encodes and decodes server-issued IDs under the installation secret.
#[derive(Clone)]
pub struct IdCodec {
    mac: Hmac<Sha256>,
}

impl std::fmt::Debug for IdCodec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("IdCodec(redacted)")
    }
}

impl IdCodec {
    pub(crate) fn movement_mac(
        &self,
        installation: &[u8; 16],
        header: &[u8],
        body: &[u8],
    ) -> Hmac<Sha256> {
        let mut mac = self.mac.clone();
        mac.update(b"connect:movement:fact:v1\0");
        mac.update(installation);
        mac.update(&(header.len() as u64).to_be_bytes());
        mac.update(header);
        mac.update(body);
        mac
    }

    pub(crate) fn retention_witness(&self, installation: &[u8; 16], canonical: &[u8]) -> [u8; 32] {
        let mut mac = self.mac.clone();
        mac.update(b"connect:journal:retention:v1\0");
        mac.update(installation);
        mac.update(canonical);
        mac.finalize().into_bytes().into()
    }

    /// Domain-separated material for the installation's protected SDP
    /// objects. Neither the root secret nor an object key enters SQLite.
    pub fn sdp_material(&self, purpose: &[u8]) -> [u8; 32] {
        let mut mac = self.mac.clone();
        mac.update(b"connect:private:sdp:v1\0");
        mac.update(purpose);
        mac.finalize().into_bytes().into()
    }

    /// The codec for this installation's 32-byte secret. An all-zero secret
    /// is refused: it would make IDs predictable.
    pub fn new(secret: &[u8; 32]) -> Result<Self> {
        if secret.iter().all(|b| *b == 0) {
            return Err(Error::Invalid("installation secret"));
        }
        let mac = <Hmac<Sha256> as Mac>::new_from_slice(secret)
            .map_err(|_| Error::Invalid("installation secret"))?;
        Ok(Self { mac })
    }

    /// Non-public equality witness for a canonical DTMF intent or adapter ID.
    /// The domain never overlaps the fixed-size ID permutation or video IDs.
    /// The caller serializes the exact scope and request with a purpose tag.
    pub fn signal_witness(&self, canonical: &[u8]) -> [u8; 32] {
        let mut mac = self.mac.clone();
        mac.update(b"connect:signal:dtmf:v1\0");
        mac.update(canonical);
        mac.finalize().into_bytes().into()
    }

    /// Authenticate private Conversation close evidence. The installation
    /// identifier prevents a roster from being transplanted to another store
    /// even if both stores were configured with the same ID secret.
    fn close_mac(&self, installation: &[u8; 16], canonical: &[u8]) -> Hmac<Sha256> {
        let mut mac = self.mac.clone();
        mac.update(b"connect:conversation:close:v1\0");
        mac.update(installation);
        mac.update(canonical);
        mac
    }

    pub fn close_witness(&self, installation: &[u8; 16], canonical: &[u8]) -> [u8; 32] {
        self.close_mac(installation, canonical)
            .finalize()
            .into_bytes()
            .into()
    }

    pub fn verify_close_witness(
        &self,
        installation: &[u8; 16],
        canonical: &[u8],
        witness: &[u8],
    ) -> bool {
        self.close_mac(installation, canonical)
            .verify_slice(witness)
            .is_ok()
    }

    /// A confirmed codec child remains independently verifiable after the
    /// physical operation ages out. This witness never grants dispatch.
    pub fn codec_witness(&self, canonical: &[u8]) -> [u8; 32] {
        let mut mac = self.mac.clone();
        mac.update(b"connect:session:codec:applied:v1\0");
        mac.update(canonical);
        mac.finalize().into_bytes().into()
    }

    /// Server setup IDs for one immutable WebRTC replacement. The same
    /// interrupted original must reproduce its stored reservation when it
    /// returns to admission. Neither ID confers authority or decoder proof.
    pub fn video_identifiers(
        &self,
        owner: crate::PrincipalKey,
        operation: &[u8],
        digest: &[u8; 32],
    ) -> Result<(String, String)> {
        crate::check::key_bytes(operation, "operation_id")?;
        if owner.tenant < 1 || owner.key < 1 {
            return Err(Error::Invalid("video reservation owner"));
        }
        let mut mac = self.mac.clone();
        mac.update(b"connect:webrtc:receive-reservation:v1\0");
        mac.update(&owner.tenant.to_be_bytes());
        mac.update(&owner.key.to_be_bytes());
        mac.update(digest);
        mac.update(operation);
        let material: [u8; 32] = mac.finalize().into_bytes().into();
        let id = u128::from_be_bytes(material[..16].try_into().map_err(|_| Error::Storage)?);
        let nonce = u128::from_be_bytes(material[16..].try_into().map_err(|_| Error::Storage)?);
        Ok((format!("pvr_{id:032x}"), format!("pvn_{nonce:032x}")))
    }

    fn round(&self, tweak: u8, round: u8, half: u32) -> u32 {
        let mut mac = self.mac.clone();
        mac.update(&[tweak, round]);
        mac.update(&half.to_be_bytes());
        let out = mac.finalize().into_bytes();
        u32::from_be_bytes([out[0], out[1], out[2], out[3]])
    }

    /// The permutation of one 64-bit block.
    pub fn permute(&self, tweak: u8, block: u64) -> u64 {
        let (mut left, mut right) = ((block >> 32) as u32, block as u32);
        for round in 0..ROUNDS {
            let next = left ^ self.round(tweak, round, right);
            left = right;
            right = next;
        }
        (u64::from(left) << 32) | u64::from(right)
    }

    /// The inverse permutation.
    pub fn unpermute(&self, tweak: u8, block: u64) -> u64 {
        let (mut left, mut right) = ((block >> 32) as u32, block as u32);
        for round in (0..ROUNDS).rev() {
            let previous = right ^ self.round(tweak, round, left);
            right = left;
            left = previous;
        }
        (u64::from(left) << 32) | u64::from(right)
    }

    /// The external ID of a key.
    pub fn encode<K: ServerKey>(&self, key: K) -> String {
        let block = self.permute(K::TWEAK, key.raw() as u64);
        format!("{}{block:016x}", K::PREFIX)
    }

    /// The key an external ID names. Checks only the format and that the
    /// decoded value is a positive key; whether that key is live is the
    /// writer's or the read's answer.
    pub fn decode<K: ServerKey>(&self, text: &str) -> Result<K> {
        let digits = text
            .strip_prefix(K::PREFIX)
            .ok_or(Error::Invalid("external ID prefix"))?;
        if digits.len() != 16
            || !digits
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(Error::Invalid("external ID"));
        }
        let block = u64::from_str_radix(digits, 16).map_err(|_| Error::Invalid("external ID"))?;
        let key = i64::try_from(self.unpermute(K::TWEAK, block))
            .ok()
            .filter(|k| *k > 0)
            .ok_or(Error::Invalid("external ID"))?;
        Ok(K::from_raw(key))
    }
}

#[cfg(test)]
mod custody {
    use super::IdCodec;

    #[test]
    fn protected_description_references_survive_reopen_but_not_reinitialization() {
        let original = IdCodec::new(&[17; 32]).expect("installation");
        let reopened = IdCodec::new(&[17; 32]).expect("same installation");
        let reset = IdCodec::new(&[73; 32]).expect("new installation");
        for purpose in [b"reference".as_slice(), b"cipher"] {
            assert!(original.sdp_material(purpose) == reopened.sdp_material(purpose));
            assert!(original.sdp_material(purpose) != reset.sdp_material(purpose));
            assert!(original.sdp_material(purpose) != original.signal_witness(purpose));
        }
        assert!(original.sdp_material(b"reference") != original.sdp_material(b"cipher"));
    }
}
