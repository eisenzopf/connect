//! Issue the exact durable device signal used by the shared physical
//! control tests. Media observations are supplied at the adapter boundary.
use crate::{ControlSlot, PreparedControl};
use connect_durable as d;
use connect_protocol::native_streams::Command;
use std::sync::{Arc, Mutex};

pub(super) struct Attempt {
    db: Arc<d::Durable>,
    handle: Arc<d::Accepted>,
    effect: d::EffectKey,
}

impl Attempt {
    pub(super) async fn begin(db: &Arc<d::Durable>, plan: &PreparedControl) -> Self {
        let (tenant, principal) = plan.keys();
        let owner = d::PrincipalKey::new(d::TenantKey::new(tenant), principal);
        let wire = plan.intent().clone();
        let address = plan.conversation_key();
        let audience = plan.audience();
        let digest = plan
            .binding()
            .unwrap()
            .seal(
                wire.command.name(),
                &wire.operation_id,
                audience.recipients(),
                audience.control_memberships(),
            )
            .unwrap();
        let actor = d::OfferAuthority {
            actor_participant_id: plan.origin().participant_id().into(),
            actor_epoch: plan.origin().membership_epoch(),
            initiator_identity: plan.owner().into(),
        };
        let (command, authority) = match wire.command {
            Command::End => (d::Command::ConnectionEnd, d::OperationAuthority::End(actor)),
            Command::Update => (
                d::Command::ConnectionUpdate,
                d::OperationAuthority::Update(actor),
            ),
            Command::Advertise => (
                d::Command::CapabilityAdvertise,
                d::OperationAuthority::Advertise(actor),
            ),
            Command::Subscribe => (
                d::Command::StreamSubscribe,
                d::OperationAuthority::Subscribe(actor),
            ),
            Command::Unsubscribe => (
                d::Command::StreamUnsubscribe,
                d::OperationAuthority::Unsubscribe(actor),
            ),
            Command::Reconcile => (
                d::Command::StreamReconcile,
                d::OperationAuthority::Reconcile {
                    actor,
                    subscription: plan.subscription_key().unwrap().unwrap(),
                },
            ),
            _ => unreachable!(),
        };
        let until = plan.expires_at() * 1000;
        let issued = db
            .write_retained(move |tx| {
                let source = d::OperationSource {
                    conversation_id: wire.conversation_id,
                    session_id: wire.session_id,
                    connection_id: Some(wire.connection_id),
                    expected_revision: wire.expected_revision,
                    authority: Some(authority),
                };
                let request = d::AcceptIntent {
                    owner,
                    command,
                    operation_id: wire.operation_id.as_bytes(),
                    digest: &digest,
                    session: None,
                    terminal_reserve: None,
                    expires_at: Some(until),
                    journal: Some(address),
                };
                let d::Accept::New(handle) = tx.accept_with_source(request, Some(&source))? else {
                    panic!("control already issued")
                };
                tx.begin_effect_kept(
                    &handle,
                    d::EffectIntent {
                        provider: d::Provider::DeviceSignal,
                        provider_ref: None,
                    },
                )
            })
            .await
            .unwrap();
        // Only a reconciliation checks the original public selection by key.
        assert_eq!(
            issued.cost.data_statements(),
            if command == d::Command::StreamReconcile {
                4
            } else {
                3
            }
        );
        let (handle, effect) = issued.value;
        Self {
            db: db.clone(),
            handle: Arc::new(handle),
            effect,
        }
    }

    pub(super) fn dispatch(
        &self,
        slot: &mut ControlSlot,
        plan: &PreparedControl,
    ) -> crate::Result<()> {
        slot.dispatch(plan, &self.handle, self.effect)
    }

    pub(super) async fn baseline(&self, outcome: &impl serde::Serialize) {
        let handle = self.handle.clone();
        let effect = self.effect;
        let bytes = serde_json::to_vec(outcome).unwrap();
        let done = self
            .db
            .write_retained(move |tx| {
                let row = tx.finish_kept(&handle, d::Outcome::Succeeded(Some(&bytes)))?;
                tx.settle_effect(effect, d::Settlement::Confirmed, None)?;
                Ok(row)
            })
            .await
            .unwrap();
        assert_eq!(
            done.cost.data_statements(),
            3,
            "operation UPDATE + outcome INSERT + effect UPDATE"
        );
    }

    pub(super) async fn finish(
        &self,
        outcome: &impl serde::Serialize,
        rollback: bool,
    ) -> (d::OperationRecord, d::ControlPublication) {
        let handle = self.handle.clone();
        let effect = self.effect;
        let bytes = serde_json::to_vec(outcome).unwrap();
        let leaked = Arc::new(Mutex::new(None));
        let captured = leaked.clone();
        let result = self
            .db
            .write_retained(move |tx| {
                let row = tx.finish_kept(&handle, d::Outcome::Succeeded(Some(&bytes)))?;
                assert!(
                    tx.control_publication(&handle, &row).is_err(),
                    "unconfirmed device"
                );
                tx.settle_effect(effect, d::Settlement::Confirmed, None)?;
                let mut altered = row.clone();
                altered.revision += 1;
                assert!(
                    tx.control_publication(&handle, &altered).is_err(),
                    "altered result"
                );
                let proof = tx.control_publication(&handle, &row)?;
                assert!(
                    tx.control_publication(&handle, &row).is_err(),
                    "second issuance"
                );
                if rollback {
                    *captured.lock().unwrap() = Some((row, proof));
                    Err(d::Error::Storage)
                } else {
                    Ok((row, proof))
                }
            })
            .await;
        if rollback {
            assert!(matches!(result, Err(d::Error::Storage)));
            leaked.lock().unwrap().take().unwrap()
        } else {
            let done = result.unwrap();
            assert_eq!(
                done.cost.data_statements(),
                3,
                "no extra statement for the proof"
            );
            done.value
        }
    }
}

impl Attempt {
    pub(super) async fn refuse_before_dispatch(&self) {
        let handle = self.handle.clone();
        let effect = self.effect;
        self.db
            .write_retained(move |tx| {
                tx.finish_kept(&handle, d::Outcome::Cancelled(None))?;
                tx.settle_effect(effect, d::Settlement::Failed, None)?;
                Ok(())
            })
            .await
            .unwrap();
    }
}
