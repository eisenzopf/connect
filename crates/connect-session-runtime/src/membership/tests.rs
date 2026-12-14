//! Shared fixtures and the randomized property test for the membership
//! module. The property test drives one conversation and several Sessions
//! with random commands from random actors, delivers the messages between
//! owners (revocations, releases) in random order and late, holds grants
//! across other commands, and checks the invariants after every step.
use super::*;
use crate::ids::{ConnectionId, TrackId};
use crate::session::{Edge, Session};

pub(crate) fn ident(s: &str) -> IdentityId {
    IdentityId::new(s).unwrap()
}
pub(crate) fn a(s: &str) -> Actor {
    Actor::member(ident(s))
}
pub(crate) fn admin(s: &str) -> Actor {
    Actor {
        identity: ident(s),
        admin: true,
        manage_sessions: false,
    }
}
pub(crate) fn cid(s: &str) -> ConversationId {
    ConversationId::new(s).unwrap()
}
pub(crate) fn inv(s: &str) -> InvitationId {
    InvitationId::new(s).unwrap()
}
pub(crate) fn p(s: &str) -> ParticipantId {
    ParticipantId::new(s).unwrap()
}
pub(crate) fn sid(s: &str) -> SessionId {
    SessionId::new(s).unwrap()
}
pub(crate) fn orig(s: &str) -> Original {
    Original {
        id: OriginalId::new(s).unwrap(),
        digest: format!("digest-{s}"),
    }
}
/// Some valid slot handle, for routing effects in tests.
pub(crate) fn slot() -> crate::SlotRef {
    crate::Runtime::new(1, 4)
        .open(crate::SessionKey {
            tenant: crate::TenantId::new("t").unwrap(),
            session: sid("s1"),
        })
        .unwrap()
}

/// A grant in conversation c1 for Session s1, participant ID = identity.
pub(crate) fn grant(name: &str, epoch: u64) -> Grant {
    Grant {
        conversation: cid("c1"),
        session: sid("s1"),
        participant: p(name),
        identity: ident(name),
        epoch,
        role: Role::participant(),
    }
}

// ---- property test ----------------------------------------------------------

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        // xorshift64*
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn chance(&mut self, percent: u64) -> bool {
        self.next() % 100 < percent
    }
}

enum Msg {
    Revoke(SessionId, Revocation),
    Release(Release),
}

const USERS: [&str; 5] = ["u0", "u1", "u2", "u3", "u4"];
const OWNER: &str = "owner";

struct Live {
    membership: SessionMembership,
    routes: Session,
    connections: Vec<ConnectionId>,
    /// Source lease deadlines the host passed (`Session::lease`).
    leases: std::collections::HashMap<ConnectionId, u64>,
    /// Connections a binding fence reached (`Session::fence_connection`).
    fenced: std::collections::HashSet<ConnectionId>,
    /// The latest tick passed to `Session::at`.
    clock: u64,
}

struct World {
    rng: Rng,
    conv: Conversation,
    sessions: Vec<Live>,
    queue: Vec<Msg>,
    held: Vec<Grant>,
    invitations: Vec<InvitationId>,
    now: u64,
    serial: u64,
    last: Option<(Original, u64, bool)>,
    applied: u64,
    refused: u64,
    revocations_delivered: u64,
    routes_installed: u64,
    routes_fenced: u64,
}

fn participant_of(identity: &str) -> ParticipantId {
    p(&format!("p-{identity}"))
}

impl World {
    fn new(seed: u64) -> Self {
        Self {
            rng: Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1),
            conv: Conversation::new(
                cid("c1"),
                ident(OWNER),
                participant_of(OWNER),
                Role::new("owner").unwrap(),
                ConversationLimits {
                    members: 5,
                    pending_invitations: 4,
                    member_records: 16,
                    originals: 64,
                },
            ),
            sessions: Vec::new(),
            queue: Vec::new(),
            held: Vec::new(),
            invitations: Vec::new(),
            now: 0,
            serial: 0,
            last: None,
            applied: 0,
            refused: 0,
            revocations_delivered: 0,
            routes_installed: 0,
            routes_fenced: 0,
        }
    }

    fn original(&mut self) -> Original {
        self.serial += 1;
        orig(&format!("op{}", self.serial))
    }

    fn user(&mut self) -> &'static str {
        USERS[self.rng.below(USERS.len())]
    }

    fn actor(&mut self) -> Actor {
        if self.rng.chance(25) {
            a(OWNER)
        } else {
            let u = self.user();
            a(u)
        }
    }

    fn active_members(&self) -> Vec<ParticipantId> {
        std::iter::once(OWNER)
            .chain(USERS)
            .map(participant_of)
            .filter(|p| self.conv.member(p).is_some_and(|m| m.active))
            .collect()
    }

    /// Check one conversation answer against the revision and intent rules.
    fn conv_answer(&mut self, before: u64, o: &Original, answer: Result<Answer, Refusal>) {
        match answer {
            Ok(Answer::Applied(d)) => {
                self.applied += 1;
                assert_eq!(d.revision, before + 1, "one revision per command");
                assert_eq!(self.conv.revision(), d.revision);
                let intent = d.intent.expect("an accepted command writes one intent");
                assert_eq!(intent.revision, d.revision);
                assert_eq!(intent.original, o.id);
                assert_eq!(intent.session, None);
                for r in d.revocations {
                    for s in &r.sessions {
                        self.queue.push(Msg::Revoke(s.clone(), r.clone()));
                    }
                }
                self.last = Some((o.clone(), d.revision, true));
            }
            Ok(Answer::Replay { .. }) => panic!("fresh originals never replay"),
            Err(_) => {
                self.refused += 1;
                assert_eq!(self.conv.revision(), before, "a refusal changes nothing");
            }
        }
    }

    fn session_answer(
        &mut self,
        i: usize,
        before: u64,
        o: &Original,
        answer: Result<Answer, Refusal>,
        grants: Vec<Grant>,
    ) {
        match answer {
            Ok(Answer::Applied(d)) => {
                self.applied += 1;
                let m = &self.sessions[i].membership;
                assert!(d.revision == before + 1 || (before == 0 && d.revision == 0));
                assert_eq!(m.revision(), d.revision);
                let intent = d.intent.expect("an accepted command writes one intent");
                assert_eq!(intent.revision, d.revision);
                assert_eq!(intent.session.as_ref(), Some(m.session()));
                self.routes_fenced += fenced(&d.effects);
                for r in d.releases {
                    self.queue.push(Msg::Release(r));
                }
                self.last = Some((o.clone(), d.revision, false));
            }
            Ok(Answer::Replay { .. }) => panic!("fresh originals never replay"),
            Err(_) => {
                self.refused += 1;
                assert_eq!(self.sessions[i].membership.revision(), before);
                // The host gives back grants a refused Session command did
                // not use.
                for g in grants {
                    self.queue.push(Msg::Release(Release {
                        session: g.session,
                        participant: g.participant,
                        epoch: g.epoch,
                    }));
                }
            }
        }
    }

    /// Mostly a Session that has not ended; sometimes any.
    fn pick_session(&mut self) -> Option<usize> {
        if self.sessions.is_empty() {
            return None;
        }
        let open: Vec<usize> = (0..self.sessions.len())
            .filter(|i| !matches!(self.sessions[*i].membership.phase(), Phase::Ended(_)))
            .collect();
        if !open.is_empty() && self.rng.chance(90) {
            Some(open[self.rng.below(open.len())])
        } else {
            Some(self.rng.below(self.sessions.len()))
        }
    }

    fn step(&mut self) {
        let choice = self.rng.below(24);
        match choice {
            0 => {
                let o = self.original();
                let actor = self.actor();
                let u = self.user();
                let before = self.conv.revision();
                let r = self.conv.add(
                    &o,
                    &actor,
                    before,
                    ident(u),
                    participant_of(u),
                    Role::participant(),
                );
                self.conv_answer(before, &o, r);
            }
            1 => {
                let o = self.original();
                let actor = self.actor();
                let u = self.user();
                self.serial += 1;
                let id = inv(&format!("inv{}", self.serial));
                let expires = self.now + 1 + self.rng.below(20) as u64;
                let before = self.conv.revision();
                let r = self.conv.invite(
                    &o,
                    &actor,
                    before,
                    id.clone(),
                    ident(u),
                    Role::participant(),
                    expires,
                    self.now,
                );
                if r.as_ref().is_ok_and(|a| a.decision().is_some()) {
                    self.invitations.push(id);
                }
                self.conv_answer(before, &o, r);
            }
            2 if !self.invitations.is_empty() => {
                let o = self.original();
                let u = self.user();
                let id = self.invitations[self.rng.below(self.invitations.len())].clone();
                let before = self.conv.revision();
                let r = self
                    .conv
                    .join(&o, &a(u), before, &id, participant_of(u), self.now);
                self.conv_answer(before, &o, r);
            }
            3 => {
                let o = self.original();
                let actor = self.actor();
                let before = self.conv.revision();
                let r = self.conv.leave(&o, &actor, before);
                self.conv_answer(before, &o, r);
            }
            4 | 5 => {
                let o = self.original();
                let actor = if self.rng.chance(70) {
                    a(OWNER)
                } else {
                    self.actor()
                };
                let u = self.user();
                let before = self.conv.revision();
                let r = self
                    .conv
                    .remove(&o, &actor, before, &participant_of(u), None);
                self.conv_answer(before, &o, r);
            }
            6 if self
                .sessions
                .iter()
                .filter(|l| !matches!(l.membership.phase(), Phase::Ended(_)))
                .count()
                < 3 =>
            {
                let s = sid(&format!("s{}", self.sessions.len()));
                self.sessions.push(Live {
                    membership: SessionMembership::new(
                        cid("c1"),
                        s,
                        SessionLimits {
                            participants: 4,
                            reconnect_grace_ms: 3,
                            originals: 32,
                        },
                    ),
                    routes: Session::new(16),
                    connections: Vec::new(),
                    leases: Default::default(),
                    fenced: Default::default(),
                    clock: 0,
                });
            }
            7 => {
                let Some(i) = self.pick_session() else { return };
                self.open(i);
            }
            8 => {
                // Take a grant now, use it later.
                let Some(i) = self.pick_session() else { return };
                let s = self.sessions[i].membership.session().clone();
                let members = self.active_members();
                if members.is_empty() {
                    return;
                }
                let m = &members[self.rng.below(members.len())];
                if let Ok(g) = self.conv.grant(&s, m) {
                    self.held.push(g);
                }
            }
            9 if !self.held.is_empty() => {
                let g = self.held.swap_remove(self.rng.below(self.held.len()));
                let Some(i) = self
                    .sessions
                    .iter()
                    .position(|l| *l.membership.session() == g.session)
                else {
                    return;
                };
                let o = self.original();
                let actor = if self.rng.chance(70) {
                    a(OWNER)
                } else {
                    self.actor()
                };
                let actor = Actor {
                    manage_sessions: true,
                    ..actor
                };
                let live = &mut self.sessions[i];
                let before = live.membership.revision();
                let r = live.membership.invite(
                    &mut live.routes,
                    &o,
                    &actor,
                    Some(before),
                    vec![g.clone()],
                );
                self.session_answer(i, before, &o, r, vec![g]);
            }
            10..=19 => {
                let Some(i) = self.pick_session() else { return };
                // Media gates (attach, subscribe) three times as often as
                // each lifecycle command, so routes exist to be fenced.
                const WEIGHTED: [usize; 21] = [
                    20, 21, 22, 10, 11, 11, 12, 13, 14, 15, 16, 17, 17, 17, 18, 18, 18, 19, 13, 23,
                    24,
                ];
                let _ = choice;
                let command = WEIGHTED[self.rng.below(WEIGHTED.len())];
                self.session_command(i, command);
            }
            20 | 21 if !self.queue.is_empty() => {
                let msg = self.queue.swap_remove(self.rng.below(self.queue.len()));
                self.deliver(msg);
            }
            22 => {
                self.now += 1 + self.rng.below(5) as u64;
                for l in &mut self.sessions {
                    let Some(timer) = l
                        .membership
                        .grace_timer()
                        .cloned()
                        .filter(|t| t.at <= self.now)
                    else {
                        continue;
                    };
                    l.routes.at(self.now);
                    l.clock = self.now;
                    let effects = l
                        .membership
                        .grace_expiry(&mut l.routes, &timer, false)
                        .unwrap();
                    self.routes_fenced += fenced(&effects);
                    let end = l
                        .membership
                        .grace_joined(&mut l.routes, &timer, &orig("expired").id, true)
                        .unwrap();
                    assert!(matches!(
                        end.intent.unwrap().fact,
                        Fact::SessionEnded { .. }
                    ));
                    self.queue
                        .extend(end.releases.into_iter().map(Msg::Release));
                }
            }
            23 => self.replay_last(),
            _ => {}
        }
    }

    fn open(&mut self, i: usize) {
        let s = self.sessions[i].membership.session().clone();
        // Usually a current member opens; sometimes a stranger tries.
        let members = self.active_members();
        let actor = if !members.is_empty() && self.rng.chance(85) {
            let m = &members[self.rng.below(members.len())];
            Actor::member(self.conv.member(m).unwrap().identity.clone())
        } else {
            self.actor()
        };
        let Ok(creator) = self.conv.grant_actor(&s, &actor) else {
            return;
        };
        let mut grants = vec![creator.clone()];
        let mut invited = Vec::new();
        for m in self.active_members() {
            if m != creator.participant && self.rng.chance(40) {
                let g = self.conv.grant(&s, &m).unwrap();
                invited.push(g.clone());
                grants.push(g);
            }
        }
        let o = self.original();
        let before = self.sessions[i].membership.revision();
        let l = &mut self.sessions[i];
        let r = l.membership.open(&mut l.routes, &o, creator, invited);
        self.session_answer(i, before, &o, r, grants);
    }

    fn replay_last(&mut self) {
        let Some((o, revision, conversation)) = self.last.clone() else {
            return;
        };
        // Same original and digest: the answer is the recorded revision,
        // whatever the arguments, and nothing changes.
        let actor = a(OWNER);
        if conversation {
            let before = self.conv.revision();
            let r = self.conv.leave(&o, &actor, 0);
            assert_eq!(r, Ok(Answer::Replay { revision }));
            assert_eq!(self.conv.revision(), before);
        } else {
            for l in &mut self.sessions {
                if let Ok(Some(rev)) = l.membership.replay(&o) {
                    let before = l.membership.revision();
                    let r = l.membership.accept(&mut l.routes, &o, &actor, None);
                    assert_eq!(r, Ok(Answer::Replay { revision: rev }));
                    assert_eq!(rev, revision);
                    assert_eq!(l.membership.revision(), before);
                }
            }
        }
    }

    fn session_command(&mut self, i: usize, choice: usize) {
        if self.sessions[i].membership.phase() == Phase::Reserved && self.rng.chance(80) {
            return self.open(i);
        }
        let o = self.original();
        // Mostly act as someone the Session knows, so commands get past the
        // permission check often enough to reach deep states.
        let known: Vec<(ParticipantId, IdentityId)> = {
            let mut v: Vec<_> = self.sessions[i]
                .membership
                .presences()
                .map(|(p, pr)| (p.clone(), pr.identity.clone()))
                .collect();
            v.sort();
            v
        };
        let actor = if !known.is_empty() && self.rng.chance(75) {
            Actor::member(known[self.rng.below(known.len())].1.clone())
        } else {
            self.actor()
        };
        let target = if !known.is_empty() && self.rng.chance(75) {
            known[self.rng.below(known.len())].0.clone()
        } else {
            participant_of(self.user())
        };
        let use_expected = self.rng.chance(90);
        let r = self.rng.below(USERS.len() + 2);
        let connection = ConnectionId::new(format!("c{}-{}", i, self.serial)).unwrap();
        // Mostly connections the owner still holds, so subscriptions are
        // attempted between live ends; sometimes stale ones.
        let pair = {
            let l = &self.sessions[i];
            let held: Vec<&ConnectionId> = l
                .connections
                .iter()
                .filter(|c| l.membership.owner_of(c).is_some())
                .collect();
            let pool: Vec<&ConnectionId> = if held.len() >= 2 && self.rng.chance(85) {
                held
            } else {
                l.connections.iter().collect()
            };
            (pool.len() >= 2).then(|| {
                let x = self.rng.below(pool.len());
                let y = (x + 1 + self.rng.below(pool.len() - 1)) % pool.len();
                (pool[x].clone(), pool[y].clone())
            })
        };
        let now = self.now;
        let l = &mut self.sessions[i];
        // The host passes the turn's tick before any install site.
        l.routes.at(now);
        l.clock = now;
        let m = &mut l.membership;
        let before = m.revision();
        let expected = use_expected.then_some(before);
        let answer = match choice {
            10 => {
                // Invite fresh grants from the conversation.
                let s = m.session().clone();
                let members = self.active_members();
                let Some(member) = members.get(r % members.len().max(1)) else {
                    return;
                };
                let Ok(g) = self.conv.grant(&s, member) else {
                    return;
                };
                let live = &mut self.sessions[i];
                let answer =
                    live.membership
                        .invite(&mut live.routes, &o, &actor, expected, vec![g.clone()]);
                self.session_answer(i, before, &o, answer, vec![g]);
                return;
            }
            11 => m.accept(&mut l.routes, &o, &actor, expected),
            12 => m.reject(&mut l.routes, &o, &actor, expected, "busy"),
            13 => m.leave(&mut l.routes, &o, &actor, expected, &target),
            14 if self.rng.chance(30) => m
                .begin_end(&mut l.routes, &o, &actor, expected, 0, "done")
                .and_then(|dispatch| match dispatch {
                    EndDispatch::Replay { revision } => Ok(Answer::Replay { revision }),
                    EndDispatch::Join { ticket, effects } => {
                        self.routes_fenced += fenced(&effects);
                        m.end_joined(&mut l.routes, &ticket, true)
                    }
                }),
            15 => self
                .conv
                .participant_of(&actor.identity)
                .and_then(|by| {
                    self.conv
                        .member(by)
                        .filter(|member| member.active)
                        .map(|member| (by, member.epoch))
                })
                .ok_or(Refusal::Forbidden)
                .and_then(|(by, epoch)| {
                    m.cancel(
                        &mut l.routes,
                        &o,
                        &actor,
                        expected,
                        CancelInvitation {
                            by,
                            epoch,
                            reason_code: 487,
                            reason: "cancel",
                            cancelled_at: 1_840_000_000 + now as i64,
                        },
                    )
                }),
            16 => {
                let role = if self.rng.chance(50) {
                    Role::observer()
                } else {
                    Role::participant()
                };
                m.set_role(&mut l.routes, &o, &actor, expected, &target, role)
            }
            17 => {
                if m.attach(&mut l.routes, &actor, connection.clone()).is_ok() {
                    let generation = l.routes.attachment(&connection).unwrap().generation;
                    m.public_flow(&mut l.routes, &connection, generation)
                        .unwrap();
                    l.connections.push(connection);
                }
                return;
            }
            18 => {
                if let Some((source, receiver)) = pair {
                    self.routes_installed += u64::from(
                        m.subscribe(
                            &mut l.routes,
                            Edge {
                                source,
                                receiver,
                                track: TrackId::new("audio").unwrap(),
                            },
                        ) == Ok(true),
                    );
                }
                return;
            }
            19 => {
                if let Some((c, _)) = pair {
                    if self.rng.chance(30) {
                        m.detach(&mut l.routes, &c).unwrap();
                    }
                }
                return;
            }
            // Unguarded callers: straight at the route owner, as another
            // runtime module would, with any participant and connection.
            20 => {
                let who = if self.rng.chance(20) {
                    p("stranger")
                } else {
                    target.clone()
                };
                // The host records the binding's lease, sometimes one that
                // passes soon, sometimes before the attach.
                let lease = now + 1 + (r as u64 % 12);
                let before_attach = self.rng.chance(50);
                if before_attach {
                    l.routes.lease(&connection, lease);
                }
                if l.routes.attach(connection.clone(), who).is_ok() {
                    if !before_attach {
                        l.routes.lease(&connection, lease);
                    }
                    l.leases.insert(connection.clone(), lease);
                    l.connections.push(connection);
                }
                return;
            }
            // A binding fence (revocation of its credential, key or device).
            23 => {
                if !l.connections.is_empty() {
                    let c = l.connections[r % l.connections.len()].clone();
                    let effects = l.routes.fence_connection(&c);
                    self.routes_fenced += fenced(&effects);
                    l.fenced.insert(c);
                }
                return;
            }
            // The binding's expiry timer turn for passed leases (the gate
            // already refuses them before it runs).
            24 => {
                let due: Vec<ConnectionId> = l
                    .leases
                    .iter()
                    .filter(|(c, t)| **t <= now && !l.fenced.contains(*c))
                    .map(|(c, _)| c.clone())
                    .collect();
                for c in due {
                    l.routes.fence_connection(&c);
                    l.fenced.insert(c);
                }
                return;
            }
            21 => {
                if let Some((source, receiver)) = pair {
                    let _ = l.routes.subscribe(Edge {
                        source,
                        receiver,
                        track: TrackId::new("audio").unwrap(),
                    });
                }
                return;
            }
            22 => {
                if let Some((source, receiver)) = pair {
                    let sources: Vec<(ConnectionId, TrackId)> = l
                        .connections
                        .iter()
                        .filter(|c| **c != receiver && (**c == source || r.is_multiple_of(2)))
                        .map(|c| (c.clone(), TrackId::new("audio").unwrap()))
                        .collect();
                    let _ = l.routes.set_programme(&receiver, &sources);
                }
                return;
            }
            _ => return,
        };
        self.session_answer(i, before, &o, answer, Vec::new());
    }

    fn deliver(&mut self, msg: Msg) {
        match msg {
            Msg::Release(r) => self.conv.release(&r),
            Msg::Revoke(s, r) => {
                if let Some(l) = self
                    .sessions
                    .iter_mut()
                    .find(|l| *l.membership.session() == s)
                {
                    let before = l.membership.revision();
                    let d = l.membership.revoke(&mut l.routes, &r).unwrap();
                    self.revocations_delivered += 1;
                    self.routes_fenced += fenced(&d.effects);
                    if let Some(intent) = &d.intent {
                        assert_eq!(d.revision, before + 1);
                        assert_eq!(intent.original, r.original);
                    } else {
                        assert_eq!(l.membership.revision(), before);
                    }
                    for rel in d.releases {
                        self.queue.push(Msg::Release(rel));
                    }
                }
            }
        }
    }

    fn drain(&mut self) {
        for g in std::mem::take(&mut self.held) {
            self.conv.release(&Release {
                session: g.session,
                participant: g.participant,
                epoch: g.epoch,
            });
        }
        while !self.queue.is_empty() {
            let msg = self.queue.swap_remove(self.rng.below(self.queue.len()));
            self.deliver(msg);
        }
    }
}

fn fenced(effects: &[crate::session::Effect]) -> u64 {
    effects
        .iter()
        .map(|e| match e {
            crate::session::Effect::FenceRoutes { removed, .. } => removed.len() as u64,
            _ => 0,
        })
        .sum()
}

/// Invariants that hold after every step, whatever is still in flight.
fn check_step(w: &World) -> Result<(), String> {
    for l in &w.sessions {
        let m = &l.membership;
        let s = m.session();
        let live = m
            .presences()
            .filter(|(_, p)| matches!(p.state, PresenceState::Invited | PresenceState::Accepted))
            .count();
        if live != m.live_participants() {
            return Err(format!(
                "{s}: live count {live} != {}",
                m.live_participants()
            ));
        }
        // No route survives without current permission, by direction,
        // whoever installed it: the source's participant may send and its
        // gate is open, the receiver's participant may receive.
        let participant = |c: &ConnectionId| l.routes.attachment(c).map(|a| a.participant.clone());
        for e in l.routes.edges() {
            let src = participant(&e.source);
            if !src.is_some_and(|p| m.permits(&p, Permission::Send))
                || !l.routes.attachment(&e.source).is_some_and(|a| a.sends)
            {
                return Err(format!(
                    "{s}: route from {} without send permission",
                    e.source
                ));
            }
            if !participant(&e.receiver).is_some_and(|p| m.permits(&p, Permission::Receive)) {
                return Err(format!(
                    "{s}: route to {} without receive permission",
                    e.receiver
                ));
            }
        }
        // Binding authority: nothing reaches or leaves a fenced connection,
        // and once the owner's clock passes a lease the published table
        // delivers nothing to or from it, before its timer turn runs.
        let lapsed = |c: &ConnectionId| l.leases.get(c).is_some_and(|t| *t <= l.clock);
        for e in l.routes.edges() {
            if l.fenced.contains(&e.source) || l.fenced.contains(&e.receiver) {
                return Err(format!("{s}: route {e:?} survives a binding fence"));
            }
        }
        l.routes.publish_routes();
        let table = l.routes.route_view().current();
        for c in &l.connections {
            if (l.fenced.contains(c) || lapsed(c))
                && !(table.fences_receive(c.as_str()) && table.fences_send(c.as_str()))
                && l.routes.attachment(c).is_some()
            {
                return Err(format!(
                    "{s}: fenced or lapsed {c} still in the published table"
                ));
            }
        }
        // Send gates follow permission, for every attachment.
        for c in &l.connections {
            if let Some(a) = l.routes.attachment(c) {
                if a.sends && !m.permits(&a.participant, Permission::Send) {
                    return Err(format!("{s}: {c} may still send"));
                }
            }
        }
        // The route owner's permits are exactly what membership allows.
        for (p, _) in l.routes.permits() {
            if m.presence(p).is_none() {
                return Err(format!("{s}: permit of {p} that membership never granted"));
            }
        }
        for (p, presence) in m.presences() {
            let want = m
                .permits(p, Permission::Receive)
                .then(|| crate::session::Permit {
                    epoch: presence.epoch,
                    may_send: presence.role.may_send(),
                    may_receive: true,
                });
            if l.routes.permit_of(p) != want {
                return Err(format!(
                    "{s}: permit of {p} is {:?}, membership says {want:?}",
                    l.routes.permit_of(p)
                ));
            }
        }
        if matches!(m.phase(), Phase::Ended(_)) && (l.routes.edges().count() > 0 || live > 0) {
            return Err(format!("{s}: ended with routes or presence"));
        }
        // Registration: a live presence under the member's current epoch is
        // a dependent the conversation will name in a revocation; under a
        // closed epoch, its revocation is on the way.
        for (p, presence) in m.presences() {
            if !matches!(
                presence.state,
                PresenceState::Invited | PresenceState::Accepted
            ) {
                continue;
            }
            let current = w
                .conv
                .member(p)
                .is_some_and(|mm| mm.active && mm.epoch == presence.epoch);
            let registered = w.conv.grants_held(p, s) > 0;
            let pending = w.queue.iter().any(|msg| {
                matches!(msg, Msg::Revoke(to, r) if to == s && &r.participant == p && r.epoch >= presence.epoch)
            });
            if !(current && registered || !current && pending) {
                return Err(format!(
                    "{s}: {p} epoch {} escaped revocation (current {current}, registered {registered}, pending {pending})",
                    presence.epoch
                ));
            }
        }
    }
    Ok(())
}

/// Invariants once every message is delivered and every held grant returned.
fn check_quiescent(w: &World) -> Result<(), String> {
    for l in &w.sessions {
        let m = &l.membership;
        let s = m.session();
        for (p, presence) in m.presences() {
            let live = matches!(
                presence.state,
                PresenceState::Invited | PresenceState::Accepted
            );
            let current = w
                .conv
                .member(p)
                .is_some_and(|mm| mm.active && mm.epoch == presence.epoch);
            if live && !current {
                return Err(format!("{s}: {p} live under a closed epoch"));
            }
            let held = w.conv.grants_held(p, s);
            let expected = u32::from(live && current);
            if current && held != expected {
                return Err(format!("{s}: {p} holds {held} grants, expected {expected}"));
            }
        }
    }
    Ok(())
}

#[test]
fn random_histories_keep_membership_routes_and_epochs_consistent() {
    let mut totals = (0u64, 0u64, 0u64, 0u64, 0u64);
    for seed in 1..=800u64 {
        let mut w = World::new(seed);
        for step in 0..400 {
            w.step();
            if let Err(e) = check_step(&w) {
                panic!("seed {seed} step {step}: {e}");
            }
        }
        w.drain();
        if let Err(e) = check_step(&w).and_then(|_| check_quiescent(&w)) {
            panic!("seed {seed} after drain: {e}");
        }
        totals.0 += w.applied;
        totals.1 += w.refused;
        totals.2 += w.revocations_delivered;
        totals.3 += w.routes_installed;
        totals.4 += w.routes_fenced;
    }
    eprintln!(
        "applied, refused, revocations delivered, routes installed, routes fenced: {totals:?}"
    );
    // Fixed seeds make these counts deterministic. They guard against a
    // generator that stops reaching the states the invariants are about.
    assert!(totals.0 > 10_000, "applied commands: {}", totals.0);
    assert!(totals.1 > 20_000, "refused commands: {}", totals.1);
    assert!(totals.2 > 2_000, "revocations delivered: {}", totals.2);
    assert!(totals.3 > 500, "routes installed: {}", totals.3);
    assert!(
        totals.4 > 200,
        "routes fenced by membership decisions: {}",
        totals.4
    );
}

#[test]
fn the_step_check_catches_a_route_installed_around_the_gate() {
    let mut w = World::new(7);
    w.sessions.push(Live {
        membership: SessionMembership::new(cid("c1"), sid("s0"), SessionLimits::default()),
        routes: Session::new(4),
        connections: Vec::new(),
        leases: Default::default(),
        fenced: Default::default(),
        clock: 0,
    });
    let l = &mut w.sessions[0];
    let creator = w.conv.grant(&sid("s0"), &participant_of(OWNER)).unwrap();
    l.membership
        .open(&mut l.routes, &orig("o"), creator, vec![])
        .unwrap();
    l.membership
        .attach(&mut l.routes, &a(OWNER), ConnectionId::new("ok").unwrap())
        .unwrap();
    w.sessions[0]
        .connections
        .push(ConnectionId::new("ok").unwrap());
    assert_eq!(check_step(&w), Ok(()));
    // The gate refuses a stranger whoever calls...
    let l = &mut w.sessions[0];
    assert!(l
        .routes
        .attach(ConnectionId::new("rogue").unwrap(), p("rogue"))
        .is_err());
    // ...so plant the violation by forging a permit membership never gave:
    // the check must notice both the permit and the route.
    l.routes.permit(
        &p("rogue"),
        Some(crate::session::Permit {
            epoch: 1,
            may_send: true,
            may_receive: true,
        }),
    );
    assert!(check_step(&w).unwrap_err().contains("permit of"));
    let l = &mut w.sessions[0];
    l.routes
        .attach(ConnectionId::new("rogue").unwrap(), p("rogue"))
        .unwrap();
    l.routes
        .subscribe(Edge {
            source: ConnectionId::new("rogue").unwrap(),
            receiver: ConnectionId::new("ok").unwrap(),
            track: TrackId::new("audio").unwrap(),
        })
        .unwrap();
    assert!(check_step(&w)
        .unwrap_err()
        .contains("without send permission"));
}

#[test]
fn the_step_check_catches_a_presence_that_escaped_its_revocation() {
    let mut w = World::new(9);
    let o = orig("add");
    w.conv
        .add(
            &o,
            &a(OWNER),
            0,
            ident("u0"),
            participant_of("u0"),
            Role::participant(),
        )
        .unwrap();
    w.sessions.push(Live {
        membership: SessionMembership::new(cid("c1"), sid("s0"), SessionLimits::default()),
        routes: Session::new(4),
        connections: Vec::new(),
        leases: Default::default(),
        fenced: Default::default(),
        clock: 0,
    });
    let creator = w.conv.grant(&sid("s0"), &participant_of(OWNER)).unwrap();
    let g = w.conv.grant(&sid("s0"), &participant_of("u0")).unwrap();
    let l = &mut w.sessions[0];
    l.membership
        .open(&mut l.routes, &orig("o"), creator, vec![g])
        .unwrap();
    w.conv
        .remove(&orig("rm"), &a(OWNER), 1, &participant_of("u0"), None)
        .unwrap();
    // The revocation was dropped instead of queued: the check must notice.
    assert!(check_step(&w).unwrap_err().contains("escaped revocation"));
}
