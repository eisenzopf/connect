//! Seeded random histories against a brute-force model of the index.
//!
//! The model keeps every binding in a flat list and answers each question by
//! scanning it, as the SQL joins did. After every step the index must agree
//! with the model: same live holders, same subject sets, same next deadline,
//! same grant answers, no live holder bound to a revoked subject, and every
//! revocation or expiry fences exactly the model's set.
use super::*;
use crate::ids::TenantId;
use std::collections::{BTreeMap, BTreeSet};

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

type H = (u8, u8); // (session, entry)

#[derive(Default)]
struct Model {
    live: BTreeMap<H, (Binding, u64)>,
    revoked: BTreeMap<Subject, u64>,
}

impl Model {
    fn prune(&mut self, now: u64) {
        self.revoked.retain(|_, until| *until > now);
    }
    fn blocked(&self, b: &Binding) -> Option<Subject> {
        b.subjects()
            .into_iter()
            .find(|s| self.revoked.contains_key(s))
    }
    fn holders(&self, s: &Subject) -> BTreeSet<H> {
        self.live
            .iter()
            .filter(|(_, (b, _))| b.subjects().contains(s))
            .map(|(h, _)| *h)
            .collect()
    }
    fn next_deadline(&self) -> Option<u64> {
        self.live.values().map(|(b, _)| b.source_expires_at).min()
    }
}

fn tenant(i: u64) -> TenantId {
    TenantId::new(format!("t{}", i % 2)).unwrap()
}

fn random_binding(r: &mut Rng, now: u64) -> Binding {
    // Small pools so subjects are shared and revocations hit several holders.
    let t = r.below(2);
    let i = r.below(4);
    Binding {
        tenant: tenant(t),
        identity: IdentityId::new(format!("i{i}")).unwrap(),
        keys: DurableKeys {
            tenant: t as i64 + 1,
            principal: i as i64 + 1,
        },
        credential: CredentialId::new(format!("c{}", r.below(6))).unwrap(),
        key: KeyId::new(format!("k{}", r.below(6))).unwrap(),
        device: DeviceId::new(format!("d{}", r.below(5))).unwrap(),
        // Occasionally already expired.
        source_expires_at: now + r.below(60),
        resources: Resources::default(),
        preparation: PreparationId::new(format!("p{}", r.below(1000))).unwrap(),
    }
}

fn random_subject(r: &mut Rng) -> Subject {
    let tenant = tenant(r.below(2));
    let kind = match r.below(4) {
        0 => SubjectKind::Identity(IdentityId::new(format!("i{}", r.below(4))).unwrap()),
        1 => SubjectKind::Credential(CredentialId::new(format!("c{}", r.below(6))).unwrap()),
        2 => SubjectKind::Key(KeyId::new(format!("k{}", r.below(6))).unwrap()),
        _ => SubjectKind::Device(DeviceId::new(format!("d{}", r.below(5))).unwrap()),
    };
    Subject { tenant, kind }
}

fn check(ix: &BindingIndex<H>, m: &Model, now: u64) -> Result<(), String> {
    if ix.len() != m.live.len() {
        return Err(format!("len {} != model {}", ix.len(), m.live.len()));
    }
    for (h, (b, epoch)) in &m.live {
        if ix.get(h) != Some(b) || ix.epoch(h) != Some(*epoch) {
            return Err(format!("{h:?} differs"));
        }
        let want = if b.source_expires_at <= now {
            Err(Refusal::Expired)
        } else {
            Ok(b)
        };
        if ix.grant(h, now) != want {
            return Err(format!("grant {h:?} wrong at {now}"));
        }
        if let Some(s) = m.blocked(b) {
            return Err(format!("{h:?} live under revoked {s:?}"));
        }
    }
    if ix.next_deadline() != m.next_deadline() {
        return Err(format!(
            "deadline {:?} != model {:?}",
            ix.next_deadline(),
            m.next_deadline()
        ));
    }
    for s in m.live.values().flat_map(|(b, _)| b.subjects()) {
        let got: BTreeSet<H> = ix.holders(&s).copied().collect();
        if got != m.holders(&s) {
            return Err(format!("holders of {s:?} differ"));
        }
    }
    Ok(())
}

fn run(seed: u64, steps: usize, coverage: &mut [u64; 6]) -> Result<(), String> {
    let mut r = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut ix: BindingIndex<H> = BindingIndex::new();
    let mut m = Model::default();
    let mut now = 0u64;
    for step in 0..steps {
        now += r.below(4);
        m.prune(now);
        let h: H = (r.below(4) as u8, r.below(6) as u8);
        match r.below(10) {
            0..=3 => {
                let b = random_binding(&mut r, now);
                let want = if m.live.contains_key(&h) {
                    Err(BindError::AlreadyBound)
                } else if b.source_expires_at <= now {
                    Err(BindError::Expired)
                } else if let Some(s) = m.blocked(&b) {
                    Err(BindError::Revoked(s))
                } else {
                    Ok(())
                };
                let got = ix.bind(h, b.clone(), now).map(|_| ());
                if got != want {
                    return Err(format!("step {step}: bind {got:?} != {want:?}"));
                }
                if got.is_ok() {
                    coverage[0] += 1;
                    m.live.insert(h, (b, 0));
                }
            }
            4 => {
                let epoch = r.below(4);
                let fresh = random_binding(&mut r, now);
                let refresh = Refresh {
                    credential: fresh.credential.clone(),
                    key: fresh.key.clone(),
                    device: fresh.device.clone(),
                    source_expires_at: fresh.source_expires_at,
                    epoch,
                };
                let got = ix.refresh(&h, refresh, now).map(|_| ());
                let want = match m.live.get(&h) {
                    None => Err(BindError::Unbound),
                    Some((_, e)) if epoch <= *e => Err(BindError::StaleEpoch),
                    Some(_) if fresh.source_expires_at <= now => Err(BindError::Expired),
                    Some((b, _)) => {
                        let mut next = b.clone();
                        next.credential = fresh.credential;
                        next.key = fresh.key;
                        next.device = fresh.device;
                        next.source_expires_at = fresh.source_expires_at;
                        match m.blocked(&next) {
                            Some(s) => Err(BindError::Revoked(s)),
                            None => {
                                m.live.insert(h, (next, epoch));
                                coverage[1] += 1;
                                Ok(())
                            }
                        }
                    }
                };
                if got != want {
                    return Err(format!("step {step}: refresh {got:?} != {want:?}"));
                }
            }
            5 => {
                let got = ix.release(&h);
                let want = m.live.remove(&h).map(|(b, _)| b);
                if got != want {
                    return Err(format!("step {step}: release differs"));
                }
            }
            6 | 7 => {
                let s = random_subject(&mut r);
                let until = now + r.below(40);
                let want = m.holders(&s);
                let rev = ix.revoke(s.clone(), until, now);
                let got: BTreeSet<H> = rev.fences.iter().map(|f| f.holder).collect();
                if got != want || rev.fences.len() != want.len() {
                    return Err(format!(
                        "step {step}: revoke {s:?} fenced {got:?}, model {want:?}"
                    ));
                }
                if rev.member.is_some() != matches!(s.kind, SubjectKind::Identity(_)) {
                    return Err(format!("step {step}: member notice wrong"));
                }
                for f in &rev.fences {
                    if Some(&f.binding) != m.live.get(&f.holder).map(|(b, _)| b) {
                        return Err(format!("step {step}: fence carries wrong binding"));
                    }
                }
                coverage[2] += want.len() as u64;
                for h in &want {
                    m.live.remove(h);
                }
                if until > now {
                    let u = m.revoked.entry(s).or_insert(until);
                    *u = (*u).max(until);
                }
            }
            _ => {
                let want: BTreeSet<H> = m
                    .live
                    .iter()
                    .filter(|(_, (b, _))| b.source_expires_at <= now)
                    .map(|(h, _)| *h)
                    .collect();
                let (fences, next) = ix.expire(now);
                let got: BTreeSet<H> = fences.iter().map(|f| f.holder).collect();
                if got != want || fences.len() != want.len() {
                    return Err(format!(
                        "step {step}: expire fenced {got:?}, model {want:?}"
                    ));
                }
                coverage[3] += want.len() as u64;
                for h in &want {
                    m.live.remove(h);
                }
                if next != m.next_deadline() {
                    return Err(format!("step {step}: rearm {next:?}"));
                }
            }
        }
        // Expired-but-not-yet-fenced entries exist between timer turns; the
        // grant guard must already refuse them (checked in `check`).
        coverage[4] += m
            .live
            .values()
            .filter(|(b, _)| b.source_expires_at <= now)
            .count() as u64;
        check(&ix, &m, now).map_err(|e| format!("seed {seed} step {step}: {e}"))?;
    }
    coverage[5] += ix.remembered_revocations() as u64;
    Ok(())
}

#[test]
fn random_histories_match_the_brute_force_model() {
    let mut coverage = [0u64; 6];
    for seed in 1..=400 {
        if let Err(e) = run(seed, 400, &mut coverage) {
            panic!("{e}");
        }
    }
    let [binds, refreshes, revoked, expired, unfenced_expired, _] = coverage;
    // The histories must really reach the interesting states.
    assert!(binds > 20_000, "binds {binds}");
    assert!(refreshes > 1_000, "refreshes {refreshes}");
    assert!(revoked > 5_000, "revocation fences {revoked}");
    assert!(expired > 2_000, "expiry fences {expired}");
    assert!(
        unfenced_expired > 1_000,
        "grant guard exercised {unfenced_expired}"
    );
}

/// The checker itself must be able to fail: a corrupted index is caught.
#[test]
fn the_checker_catches_a_holder_left_under_a_revoked_subject() {
    let mut ix: BindingIndex<H> = BindingIndex::new();
    let mut m = Model::default();
    let mut r = Rng(7);
    let b = random_binding(&mut r, 0);
    let b = Binding {
        source_expires_at: 100,
        ..b
    };
    ix.bind((0, 0), b.clone(), 0).unwrap();
    m.live.insert((0, 0), (b.clone(), 0));
    check(&ix, &m, 1).unwrap();
    // The model revokes; the index is (deliberately) not told.
    m.revoked.insert(b.subjects()[1].clone(), 50);
    assert!(check(&ix, &m, 1).unwrap_err().contains("revoked"));
}
