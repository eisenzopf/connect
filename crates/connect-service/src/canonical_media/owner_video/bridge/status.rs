//! Only current original status reads can expose bridge frame receipts.
//! The completed receipt retains the same bridge identities without
//! retaining the writer, challenge timer or its bounded keyframe history.
use super::*;
use connect_protocol::{
    replacement_receiver_video_release::ReceiverVideoRelease,
    transitions::{OperationRecord, OperationState},
};

impl NativeMove {
    pub(crate) fn bridge_snapshot(&self) -> Option<wire::Snapshot> {
        let bridge = self.video.as_ref()?.bridge.as_ref()?;
        Some(wire::Snapshot {
            opt_in: opt_in(),
            feeding: bridge.feeding.get().cloned(),
            decoded_ready: bridge.decoded.get().cloned(),
        })
    }

    fn observer(
        &self,
        record: &OperationRecord,
    ) -> Option<(&Video, &Bridge, &Arc<Scope>, &Arc<Output>)> {
        if record.state != OperationState::Preparing
            || record.cancel_requested
            || record.operation_id != self.operation
            || self.started.get()?.start.record != record.record_id
            || self.prepared.get()?.is_committed()
            || self.prepared.get()?.cancellation().is_cancelled()
            || !self.video_selected()
        {
            return None;
        }
        self.current().ok()?;
        let video = self.video.as_ref()?;
        let bridge = video.bridge.as_ref()?;
        let scope = bridge.scope.get()?;
        let output = bridge.output.get()?;
        if output.target() != scope.target()
            || output.primary_ssrc() != video.binding().ok()?.primary_ssrc
        {
            return None;
        }
        Some((video, bridge, scope, output))
    }

    pub(crate) fn pre_cut_keyframes(&self, record: &OperationRecord) -> Option<Vec<u32>> {
        let (video, bridge, scope, output) = self.observer(record)?;
        if !scope.is_current() || bridge.decoded.get().is_some() || video.public.cut.get().is_some()
        {
            return None;
        }
        output.pre_cut_keyframe_timestamps()
    }
    pub(crate) fn provisional_floor(
        &self,
        record: &OperationRecord,
    ) -> Option<ReceiverVideoRelease> {
        let (video, bridge, original, output) = self.observer(record)?;
        bridge.decoded.get()?;
        let cut = video.public.cut.get()?;
        if !cut.warm.matches_original_plan(&cut.plan)
            || !cut.warm.is_current()
            || !matches!(cut.warm.scopes().as_slice(),[s] if s.is_current() && !s.is_published()
                && Arc::ptr_eq(s.frontier_owner(),&cut.frontier) && s.target()==original.target())
        {
            return None;
        }
        let frame = output.first_complete()?;
        video
            .coordinate(
                self,
                frame.original_point(),
                cut.frontier.ordinal(),
                frame.rtp_timestamp(),
                false,
            )
            .ok()
    }
}
