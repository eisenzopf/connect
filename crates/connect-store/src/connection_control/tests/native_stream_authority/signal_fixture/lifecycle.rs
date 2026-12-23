//! Lifecycle facts of the Session owner, such as a participant's first flow.
//! This fixture has no media, so a test says which connection carried it. The
//! original is appended and addressed to every accepted member as the service
//! does, and the ordinary inbox and history readers decide who sees it.
use super::*;
use connect_durable::session_journal::{Delivery, Fact, Phase};
use connect_protocol::events::JournalData;

impl TaskSessionHost {
    pub(crate) async fn publish_lifecycle_for_test(
        &self,
        store: &Store,
        sid: &str,
        data: JournalData,
    ) {
        let journal = crate::transitions::native_streams::witness::writer(store).unwrap();
        let (fact, issuer) = {
            let held = self.owners.0.lock().unwrap();
            let owner = &held[sid];
            let directory = owner._directory.as_ref().unwrap();
            let members: Vec<_> = owner
                .accepted
                .keys()
                .map(|pid| directory.resolve(pid).unwrap())
                .collect();
            let mut deliveries: Vec<_> = members
                .iter()
                .map(|member| Delivery {
                    recipient_k: member.principal_k,
                    membership_epoch: Some(member.member.membership_epoch.try_into().unwrap()),
                    projection: 1,
                })
                .collect();
            deliveries.sort_unstable_by_key(|d| d.recipient_k);
            let key = connect_durable::movement_ledger::session_address(
                directory.tenant_k,
                directory.conversation_k,
                sid,
            );
            let body = serde_json::to_vec(&data).unwrap();
            let digest: [u8; 32] = Sha256::digest(&body).into();
            let fact = Fact {
                tenant_k: directory.tenant_k,
                conversation_k: Some(directory.conversation_k),
                session_k: Some(key),
                subject_kind: 7,
                subject_k: key,
                actor_k: members[0].principal_k,
                revision: None,
                occurred_ms: chrono::Utc::now().timestamp_millis(),
                phase: Phase::Immediate {
                    mutation_id: format!("life_{}", hex::encode(digest)),
                    digest,
                },
                body,
                deliveries,
            };
            (fact, members[0].member.identity_id.clone())
        };
        let body = fact.body.clone();
        journal
            .write(move |tx| tx.append_session_facts(&[fact]).map(|_| ()))
            .await
            .unwrap();
        let mut held = self.owners.0.lock().unwrap();
        held.get_mut(sid).unwrap().committed.push(CommittedControl {
            body,
            issuer,
            operation: None,
            data,
        });
    }
}
