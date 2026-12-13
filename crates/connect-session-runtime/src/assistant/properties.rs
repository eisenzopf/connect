//! Seeded random histories. After every turn, whatever happened:
//!
//! * a session awaits at most one effect, and an effect is sent only after
//!   its begin was committed;
//! * every effect ID is begun at most once (never resubmitted);
//! * each operation finishes at most once, and nothing is begun after;
//! * a provider reference, once captured, never changes;
//! * a delivered receipt has a confirmed creation and delivery;
//! * an expired operation never began an effect.
use super::tests::{binding, credential, request};
use super::*;
use std::collections::{HashMap, HashSet};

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

#[derive(Default)]
struct Ledger {
    begun: HashSet<String>,
    finished: HashSet<Key>,
    expired: HashSet<String>,
    with_effect: HashSet<String>,
    references: HashMap<String, String>,
}

impl Ledger {
    fn apply(&mut self, intents: &[Intent]) {
        for intent in intents {
            match intent {
                Intent::BeginEffect {
                    effect,
                    operation,
                    delivery,
                    ..
                } => {
                    assert!(self.begun.insert(effect.id.clone()), "effect begun twice");
                    assert!(!self.finished.contains(operation), "begun after the finish");
                    self.with_effect.insert(delivery.clone());
                }
                Intent::Finish { operation, receipt } => {
                    assert!(self.finished.insert(operation.clone()), "finished twice");
                    if receipt.state == ReceiptState::Delivered {
                        assert!(receipt.lifecycle.delivery_confirmed);
                        if receipt.phase != ReceiptPhase::Update {
                            assert!(receipt.lifecycle.creation_confirmed);
                        }
                    }
                }
                Intent::Expire {
                    operation,
                    delivery,
                } => {
                    assert!(self.finished.insert(operation.clone()), "expired twice");
                    assert!(
                        !self.with_effect.contains(delivery),
                        "expired after an effect"
                    );
                    self.expired.insert(delivery.clone());
                }
                Intent::SettleEffect { .. } | Intent::Accept { .. } => {}
            }
        }
    }
}

const TIMINGS: [Timing; 2] = [Timing::AfterCreation, Timing::Initialization];
const KINDS: [EffectKind; 4] = [
    EffectKind::Create,
    EffectKind::Export,
    EffectKind::End,
    EffectKind::Update(1),
];

#[test]
fn random_histories_keep_every_invariant() {
    for seed in 1..=400u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let mut a = Assistants::new();
        let mut ledger = Ledger::default();
        let mut deliveries: Vec<String> = Vec::new();
        let mut now = 0u64;
        for step in 0..120u32 {
            now += rng.below(200);
            let pick = |rng: &mut Rng, list: &Vec<String>| -> Option<String> {
                (!list.is_empty()).then(|| list[rng.below(list.len() as u64) as usize].clone())
            };
            let out: Result<Vec<Intent>, Refusal> = match rng.below(16) {
                0 => {
                    let op = format!("op{}", rng.below(6));
                    let delivery = format!("actx_{seed}_{step}");
                    let mut req = request(&op, TIMINGS[rng.below(2) as usize]);
                    req.expires_at = now + 500 + rng.below(4_000);
                    let cred = format!("cred{}", rng.below(3));
                    req.credential = cred.clone();
                    match a.admit(req, delivery.clone(), binding(&cred, now + 6_000), now) {
                        Ok(Admit::New(i)) => {
                            deliveries.push(delivery);
                            Ok(i)
                        }
                        Ok(Admit::Live { .. }) => Ok(Vec::new()),
                        Err(e) => Err(e),
                    }
                }
                1 => pick(&mut rng, &deliveries)
                    .map_or(Ok(Vec::new()), |d| a.accepted(&d).map(|_| Vec::new())),
                2 => pick(&mut rng, &deliveries).map_or(Ok(Vec::new()), |d| a.begin_create(&d)),
                3 => pick(&mut rng, &deliveries).map_or(Ok(Vec::new()), |d| a.begin_export(&d)),
                4 => pick(&mut rng, &deliveries).map_or(Ok(Vec::new()), |d| a.begin_end(&d)),
                5 => pick(&mut rng, &deliveries).map_or(Ok(Vec::new()), |d| {
                    let kind = KINDS[rng.below(3) as usize];
                    a.committed(&d, kind).map(|send| {
                        assert_eq!(send.kind, kind);
                        Vec::new()
                    })
                }),
                6 => pick(&mut rng, &deliveries).map_or(Ok(Vec::new()), |d| {
                    let before = a.provider_ref(&d).map(str::to_owned);
                    let r = a.created(&d, &format!("ref{}", rng.below(4)));
                    if let Some(before) = before {
                        assert_eq!(a.provider_ref(&d), Some(before.as_str()));
                    }
                    if let Some(now_ref) = a.provider_ref(&d) {
                        let old = ledger.references.insert(d.clone(), now_ref.to_owned());
                        assert!(old.is_none_or(|o| o == now_ref), "reference replaced");
                    }
                    r
                }),
                7 => pick(&mut rng, &deliveries).map_or(Ok(Vec::new()), |d| a.create_rejected(&d)),
                8 => pick(&mut rng, &deliveries).map_or(Ok(Vec::new()), |d| a.create_unknown(&d)),
                9 => pick(&mut rng, &deliveries).map_or(Ok(Vec::new()), |d| a.delivered(&d)),
                10 => pick(&mut rng, &deliveries).map_or(Ok(Vec::new()), |d| {
                    a.not_delivered(
                        &d,
                        [
                            Problem::Unknown,
                            Problem::Rejected,
                            Problem::Truncated,
                            Problem::Incomplete,
                        ][rng.below(4) as usize],
                    )
                }),
                11 => pick(&mut rng, &deliveries).map_or(Ok(Vec::new()), |d| {
                    if rng.below(2) == 0 {
                        a.closed(&d)
                    } else {
                        a.end_unknown(&d)
                    }
                }),
                12 => pick(&mut rng, &deliveries)
                    .map_or(Ok(Vec::new()), |d| a.cancel(&d).map(|(_, i)| i)),
                13 => {
                    a.revoke(
                        credential(&format!("cred{}", rng.below(3))),
                        now + 1_000,
                        now,
                    );
                    Ok(Vec::new())
                }
                14 => {
                    let done = a.expire(now);
                    Ok(done.intents)
                }
                _ => pick(&mut rng, &deliveries).map_or(Ok(Vec::new()), |d| {
                    let u = format!("upd_{seed}_{step}");
                    match a.admit_update(&d, super::tests::key(&format!("u{step}")), u.clone()) {
                        Ok(Admit::New(mut i)) => {
                            let begin = a.update_accepted(&u)?;
                            if let Some(Intent::BeginEffect { kind, .. }) = begin.first() {
                                a.committed(&u, *kind)?;
                                i.extend(begin);
                                i.extend(a.update_answered(
                                    &u,
                                    [
                                        Ok(()),
                                        Err(Problem::Rejected),
                                        Err(Problem::Truncated),
                                        Err(Problem::Incomplete),
                                        Err(Problem::Unknown),
                                    ][rng.below(5) as usize],
                                )?);
                            } else {
                                i.extend(begin);
                            }
                            Ok(i)
                        }
                        Ok(Admit::Live { .. }) => Ok(Vec::new()),
                        Err(e) => Err(e),
                    }
                }),
            };
            if let Ok(intents) = out {
                ledger.apply(&intents);
            }
            for d in &deliveries {
                if let Some(Phase::Awaiting(EffectKind::Create)) = a.phase(d) {
                    assert!(ledger.begun.contains(&format!("create_{d}")));
                }
            }
        }
    }
}
