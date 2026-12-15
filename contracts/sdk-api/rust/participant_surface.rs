// The same consumer code must type-check against both the portable declarations
// and connect_client::sdk. The caller supplies bounded request options and the
// original operation ID. These compile-only functions are never executed.
macro_rules! participant_surface {
    ($client:ident, $room:ident, $call:ident, $wait:ident, $options:ident, $value:ident,
     $reject:ident, $session:ty, $decision:ty) => {{
        fn owned<T: Send + Sync + 'static>(handle: T) -> T {
            handle
        }

        let capabilities = owned($client.capabilities());
        let raw = owned($client.raw());
        let _: CapabilitySnapshot = capabilities.refresh($wait.clone()).await?;
        let () = capabilities.require("raw-canonical", $wait.clone()).await?;
        let validated: ValidatedEnvelope = raw.validate($value)?;
        let _: Vec<ValidatedEnvelope> = raw.request(validated, $wait.clone()).await?;

        let room: ConversationSnapshot = $room.refresh($wait.clone()).await?;
        let _: (
            ConversationId,
            ConversationRevision,
            Vec<ParticipantSnapshot>,
            bool,
        ) = (room.id, room.revision, room.participants, room.closed);
        let snapshot: SessionSnapshot = $call.refresh($wait.clone()).await?;
        let _: Option<Json> = snapshot.capabilities_offer;
        let topology: TopologyRevision = snapshot.topology_revision;
        let kinds = $client.operation_kinds();
        let _: OperationKind<$decision> = kinds.session_reject;
        let _: OperationKind<$decision> = kinds.session_cancel;
        let decision: $decision = if $reject {
            let op = $call
                .reject(486_u16, "busy".into(), topology, $options)
                .await?;
            let _: OperationReference<$decision> = op.reference();
            op.wait($wait).await?.value
        } else {
            let op = $call
                .cancel_invitation(487_u16, "withdrawn".into(), topology, $options)
                .await?;
            let _: OperationReference<$decision> = op.reference();
            op.wait($wait).await?.value
        };
        let SessionDecision {
            session,
            state,
            topology_revision,
            reason_code,
            reason,
        } = decision;
        let _: &ConversationId = session.conversation_id();
        let _: &SessionId = session.id();
        let _: ($session, String, TopologyRevision, u16, String) =
            (session, state, topology_revision, reason_code, reason);
        Ok(())
    }};
}
