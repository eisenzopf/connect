// Standalone design experiment. Run with rustc -O session-layout-probe.rs.
// One control owner, four fixed subscriptions, no network, persistence, or live readers.
use std::collections::HashMap;
use std::hint::black_box;
use std::mem::size_of;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Clone, Copy)]
struct Handle {
    slot: u32,
    generation: u32,
}

#[derive(Clone, Copy, Default)]
struct Edge {
    track: u32,
    subscription: u32,
}

struct Session {
    slot_generation: u32,
    edges: [[Edge; 4]; 2],
    published_epoch: AtomicU64,
}

#[derive(Default, Debug, PartialEq, Eq)]
struct Work {
    directory_lookups: u64,
    changed_edges_staged: u64,
    evidence_events: u64,
    requirements_satisfied: u64,
    publication_attempts: u64,
    publications: u64,
}

fn simulate_move(session: &mut Session, work: &mut Work) {
    let previous = session.published_epoch.load(Ordering::Acquire);
    let next = previous.checked_add(1).unwrap();
    let active = (previous % 2) as usize;
    let candidate = (next % 2) as usize;
    for i in 0..session.edges[active].len() {
        let old = session.edges[active][i];
        session.edges[candidate][i] = Edge {
            track: old.track,
            subscription: old.subscription.wrapping_add(1),
        };
        work.changed_edges_staged += 1;
    }

    // A stale observation and a duplicate are deliberately included in each move.
    let mut missing = 0b1111_u8;
    for (epoch, bit) in black_box([
        (previous, 0),
        (next, 0),
        (next, 0),
        (next, 2),
        (next, 3),
        (next, 1),
    ]) {
        work.evidence_events += 1;
        let flag = 1_u8 << bit;
        if epoch == next && missing & flag != 0 {
            missing &= !flag;
            work.requirements_satisfied += 1;
            if missing == 0 {
                work.publication_attempts += 1;
                session
                    .published_epoch
                    .compare_exchange(previous, next, Ordering::AcqRel, Ordering::Acquire)
                    .unwrap();
                work.publications += 1;
            }
        }
    }
    assert_eq!(session.published_epoch.load(Ordering::Acquire), next);
    black_box(&session.edges[candidate]);
}

fn run(population: u32, moves: u32) {
    let mut index = HashMap::with_capacity(population as usize);
    let mut sessions = Vec::with_capacity(population as usize);
    for n in 0..population {
        index.insert(
            (n % 64, n),
            Handle {
                slot: n,
                generation: 1,
            },
        );
        let edges = std::array::from_fn(|i| Edge {
            track: i as u32,
            subscription: n,
        });
        sessions.push(Session {
            slot_generation: 1,
            edges: [edges; 2],
            published_epoch: 0.into(),
        });
    }
    let mut work = Work::default();
    let mut visited = vec![false; population as usize];
    for i in 0..moves {
        // 65,537 is coprime to all three populations. Vary the accessed Session.
        let id = (u64::from(i) * 65_537 % u64::from(population)) as u32;
        visited[id as usize] = true;
        work.directory_lookups += 1;
        let key = black_box((id % 64, id));
        let handle = index.get(&key).unwrap();
        let session = &mut sessions[handle.slot as usize];
        assert_eq!(handle.generation, session.slot_generation);
        simulate_move(session, &mut work);
    }
    let m = u64::from(moves);
    assert_eq!(
        work,
        Work {
            directory_lookups: m,
            changed_edges_staged: 4 * m,
            evidence_events: 6 * m,
            requirements_satisfied: 4 * m,
            publication_attempts: m,
            publications: m,
        }
    );
    let distinct = visited.iter().filter(|v| **v).count();
    assert_eq!(distinct, population.min(moves) as usize);
    println!("resident={population} distinct={distinct} moves={moves} {work:?}");
}

fn main() {
    println!(
        "inline_session_bytes={} directory_handle_bytes={}",
        size_of::<Session>(),
        size_of::<Handle>()
    );
    for population in [1, 1_000, 100_000] {
        run(population, 100_000);
    }
}
