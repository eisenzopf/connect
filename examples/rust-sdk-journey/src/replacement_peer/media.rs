//! One original packet programme progresses while signed control is pending.
use super::*;
use connect_client::canonical::{NativeDatagrams, NativeVideoDatagrams};
use std::future::Future;

// The application owns its original programme; protocol history and feedback
// validation belong to the explicitly selected public client IO owner.
pub(super) enum Io {
    Audio(NativeDatagrams),
    Video(NativeVideoDatagrams),
}
struct Received {
    bytes: Vec<u8>,
    epoch: Option<connect_client::sdk::VideoReceiveEpoch>,
    arrived: tokio::time::Instant,
}
impl Received {
    fn programme_arrival(
        &self,
        start: tokio::time::Instant,
        until: tokio::time::Instant,
    ) -> Option<u128> {
        // A ready IO poll can beat the timer wake by part of a millisecond.
        // Keep the original packet arrival clock and the half-open programme.
        (self.arrived < until).then(|| self.arrived.saturating_duration_since(start).as_micros())
    }
}
impl Io {
    fn send(&self, bytes: &[u8]) -> Result<()> {
        match self {
            Self::Audio(io) => io.send(bytes)?,
            Self::Video(io) => io.send(bytes)?,
        };
        Ok(())
    }
    async fn receive(&mut self) -> Result<Received> {
        match self {
            Self::Audio(io) => {
                let bytes = io.receive().await?;
                Ok(Received {
                    bytes,
                    epoch: None,
                    arrived: tokio::time::Instant::now(),
                })
            }
            Self::Video(io) => {
                let packet = io.receive().await?;
                Ok(Received {
                    bytes: packet.bytes,
                    epoch: packet.video_epoch,
                    arrived: packet.received_at,
                })
            }
        }
    }
    fn keyframe(&mut self, handle: u16, ssrc: u32) -> Result<bool> {
        Ok(match self {
            Self::Audio(_) => false,
            Self::Video(io) => io.take_keyframe_request(handle, ssrc)?,
        })
    }
}

#[derive(serde::Serialize)]
pub(super) struct PacketObservation {
    pub elapsed_us: u128,
    pub datagram: Vec<u8>,
    pub video_epoch: Option<connect_client::sdk::VideoReceiveEpoch>,
    pub original_root_completed_observed: bool,
    pub decoder_audio_samples: Option<u16>,
}

#[derive(Default)]
pub(super) struct SendCadence {
    audio: Option<(usize, u128)>,
    video: Option<(usize, u128)>,
    pub gaps: Vec<Value>,
}

impl SendCadence {
    fn record(&mut self, kind: &'static str, index: usize, elapsed_us: u128) {
        let previous = if kind == "audio" { &mut self.audio } else { &mut self.video };
        let Some((prior_index, prior_us)) = previous.replace((index, elapsed_us)) else { return; };
        if elapsed_us.saturating_sub(prior_us) >= 80_000 && self.gaps.len() < 24 {
            self.gaps.push(json!({"kind": kind, "prior_index": prior_index, "index": index,
                "prior_actual_send_us": prior_us, "actual_send_us": elapsed_us}));
        }
    }
}

#[derive(Default)]
pub(super) struct Observation {
    pub send_cadence: SendCadence,
    pub rows: Vec<PacketObservation>,
    pub sent: u32,
    pub skipped: u32,
    pub captured_bytes: usize,
    pub sent_video: u32,
    pub skipped_video: u32,
    pub video_open: bool,
    pub video_prepared: bool,
    pub private_decoder_started_programme_us: Option<u128>,
    pub root_observed: bool,
    pub root_observed_programme_us: Option<u128>,
    pub program_origin: Option<u128>,
    pub source_start_audio_index: usize,
    pub source_start_video_index: usize,
    pub control_packet_events: u32,
    pub video_feedback_requests: u32,
    pub fresh_public_video_key: Option<Value>,
}

// A request is fresh only when its ORIGINAL programme due coordinate is at
// or after the observed completed Root. This is not a grant or a new clock.
#[derive(Default)]
pub(super) struct FreshPublicVideoKey {
    floor: Option<usize>,
    pub(super) needed: bool,
}
impl FreshPublicVideoKey {
    pub(super) fn completed(&mut self, elapsed: Duration) {
        let mut index = (elapsed.as_micros() * 30 / 1_000_000) as usize;
        // Preserve sub-microsecond boundary precision and the actual schedule's
        // integer-microsecond division. A floor/rounded label can admit a frame
        // whose original capture coordinate precedes this completion.
        while Duration::from_micros(index as u64 * 1_000_000 / 30) < elapsed {
            index += 1;
        }
        self.floor = Some(index);
        self.needed = true;
    }
    pub(super) fn private_coordinate(&self, index: usize) -> bool {
        self.floor.is_some_and(|floor| index < floor)
    }
    pub(super) fn sent(&mut self, index: usize, key: bool, complete: bool) {
        if self.needed && !self.private_coordinate(index) && key && complete {
            self.needed = false;
        }
    }
}

pub(super) struct Pump<'a> {
    io: Io,
    source: &'a Source,
    audio: &'a selected::Binding,
    video: Option<&'a selected::Binding>,
    pub observation: &'a mut Observation,
    pub start: tokio::time::Instant,
    pub until: tokio::time::Instant,
    unix: u128,
    audio_index: usize,
    video_index: usize,
    datagram: u32,
    octets: u32,
    rtp_seq: u16,
    video_seq: u16,
    video_octets: u32,
    first_video_key: bool,
    fresh_public_key: FreshPublicVideoKey,
    last_video_clock: Option<usize>,
    encoder: Option<&'a mut encoder::Encoder>,
    encoded: Option<encoder::Frame>,
    pub readiness: &'a mut ready::Observer,
}
impl<'a> Pump<'a> {
    pub fn new(
        io: Io,
        source: &'a Source,
        audio: &'a selected::Binding,
        video: Option<&'a selected::Binding>,
        observation: &'a mut Observation,
        encoder: Option<&'a mut encoder::Encoder>,
        readiness: &'a mut ready::Observer,
    ) -> Result<Self> {
        let (program, start) = if let Some(clock) = &source.program_clock {
            clock.join(
                source
                    .program_start_unix_us
                    .ok_or("original wall label missing")?,
                source.seconds,
            )?
        } else {
            let start = tokio::time::Instant::now();
            let unix = SystemTime::now().duration_since(UNIX_EPOCH)?.as_micros();
            (
                timeline::Program::from_elapsed(unix, Duration::ZERO, source.seconds)?,
                start,
            )
        };
        readiness.bind_programme_start(start)?;
        let mut io = io;
        if let Some(handle) = readiness.receive_video_handle() {
            let Io::Video(video) = &mut io else {
                return Err("prepared decoder requires original video owner".into());
            };
            video.reset_video_receive_decoder(handle)?;
            observation.video_prepared = true;
        }
        observation.private_decoder_started_programme_us = Some(
            readiness
                .started()
                .saturating_duration_since(start)
                .as_micros(),
        );
        observation.program_origin = Some(program.unix);
        observation.source_start_audio_index = program.audio_index;
        observation.source_start_video_index = program.video_index;
        Ok(Self {
            io,
            source,
            audio,
            video,
            observation,
            start,
            until: start + Duration::from_secs(u64::from(source.seconds)),
            unix: program.unix,
            audio_index: program.audio_index,
            video_index: program.video_index,
            datagram: 0,
            octets: 0,
            rtp_seq: 0,
            video_seq: 0,
            video_octets: 0,
            first_video_key: true,
            fresh_public_key: FreshPublicVideoKey::default(),
            last_video_clock: None,
            encoder,
            encoded: None,
            readiness,
        })
    }

    /// Mark public ownership using the exact completion receipt. The original
    /// private receiver decoder continues; no precommit packet is relabelled.
    pub fn observe_root_completion(&mut self) -> Result<()> {
        if self.observation.root_observed {
            return Err("root completion already observed".into());
        }
        let elapsed = self.start.elapsed();
        if self.source.video.is_some() {
            self.fresh_public_key.completed(elapsed);
            self.observation.fresh_public_video_key = Some(json!({
                "boundary_programme_us":elapsed.as_micros(),
                "original_frame_floor":self.fresh_public_key.floor,
                "first_complete_fresh_key_index":null,
                "basis":"first original due coordinate at/after observed completed root; not exact server cut"
            }));
        }
        self.observation.root_observed_programme_us = Some(elapsed.as_micros());
        self.observation.root_observed = true;
        Ok(())
    }
    pub fn readiness_proof(
        &mut self,
    ) -> Result<Option<connect_client::canonical::NativeReplacementReady>> {
        let current = match (
            &self.io,
            self.readiness.receive_video_handle(),
            self.readiness.epoch(),
        ) {
            (Io::Video(io), Some(handle), Some(epoch)) => {
                io.is_current_video_receive_epoch(handle, epoch)?
            }
            (Io::Audio(_), None, None) => true,
            _ => false,
        };
        self.readiness.proof(current)
    }

    /// The original control future remains pinned and is never restarted. Its
    /// cancellation/uncertainty semantics remain the client's responsibility.
    pub async fn during<F: Future>(&mut self, control: F) -> Result<F::Output> {
        self.during_until(control, self.until).await
    }

    /// An already-started local stop-marker read may join after packet time
    /// ends. It cannot extend media or start another control operation.
    pub async fn joining_stop_read<F: Future>(&mut self, read: F) -> Result<F::Output> {
        self.during_until(read, self.until + Duration::from_secs(5))
            .await
    }

    async fn during_until<F: Future>(
        &mut self,
        control: F,
        cutoff: tokio::time::Instant,
    ) -> Result<F::Output> {
        tokio::pin!(control);
        loop {
            if tokio::time::Instant::now() >= cutoff {
                return Err("original media programme ended during control".into());
            }
            let before = self.observation.rows.len() as u32
                + self.observation.sent
                + self.observation.sent_video;
            tokio::select! {
                biased;
                value = &mut control => return Ok(value),
                _ = tokio::time::sleep_until(cutoff) => return Err("original control cutoff expired".into()),
                result = self.step(self.until), if tokio::time::Instant::now() < self.until => {
                    result?;
                    let after = self.observation.rows.len() as u32
                        + self.observation.sent + self.observation.sent_video;
                    self.observation.control_packet_events += after - before;
                }
            }
            tokio::task::consume_budget().await;
        }
    }

    pub async fn step(&mut self, control_tick: tokio::time::Instant) -> Result<()> {
        if tokio::time::Instant::now() >= self.until {
            return Ok(());
        }
        let next_audio = if self.audio_index < self.source.audio_packets.len() {
            self.start + Duration::from_millis(self.audio_index as u64 * 20)
        } else {
            self.until
        };
        let next_video = self
            .source
            .video
            .as_ref()
            .filter(|v| self.video_index < v.program.frame_count as usize)
            .map(|_| {
                if self
                    .encoder
                    .as_ref()
                    .is_some_and(|encoder| encoder.pending())
                {
                    self.until
                } else {
                    self.start + Duration::from_micros(self.video_index as u64 * 1_000_000 / 30)
                }
            })
            .unwrap_or(self.until);
        let next = next_audio.min(next_video).min(control_tick).min(self.until);
        let pending = self
            .encoder
            .as_ref()
            .is_some_and(|encoder| encoder.pending());
        let packet = tokio::select! {
            biased;
            _ = tokio::time::sleep_until(next) => None,
            frame = async { self.encoder.as_mut().ok_or("missing live encoder")?.receive().await }, if pending => {
                // No await between taking the retained reply and storing it in
                // Pump. A control event can cancel the wait, never its ownership.
                self.encoded = Some(frame?);
                None
            },
            result = self.readiness.decoded(), if self.readiness.pending() => { result?; None },
            packet = self.io.receive() => Some(packet),
        };
        if let Some(packet) = packet {
            let packet = packet?;
            let Some(elapsed) = packet.programme_arrival(self.start, self.until) else {
                return Ok(());
            };
            self.observation.captured_bytes += packet.bytes.len();
            let maximum_rows = if self.source.video.is_some() {
                16000
            } else {
                4000
            };
            if self.observation.rows.len() >= maximum_rows
                || self.observation.captured_bytes > 16 * 1024 * 1024
            {
                return Err("replacement receive observation bound exceeded".into());
            }
            let completed = self
                .observation
                .root_observed_programme_us
                .is_some_and(|at| elapsed >= at);
            // Preserve the original bytes before decode, including a refusal.
            // Keep them in their compact wire representation until serialization.
            self.observation.rows.push(PacketObservation {
                elapsed_us: elapsed,
                datagram: packet.bytes,
                video_epoch: packet.epoch,
                original_root_completed_observed: completed,
                decoder_audio_samples: None,
            });
            let row = self
                .observation
                .rows
                .last_mut()
                .ok_or("original packet observation missing")?;
            row.decoder_audio_samples = self.readiness.packet(
                &row.datagram,
                row.video_epoch.as_ref(),
                packet.arrived,
                self.until,
            )?;
            return Ok(());
        }
        if tokio::time::Instant::now() >= self.until {
            return Ok(());
        }
        if self.audio_index < self.source.audio_packets.len()
            && tokio::time::Instant::now() >= next_audio
        {
            let elapsed = self.start.elapsed().as_millis();
            let timestamp = self.audio_index as u32 * 960;
            if elapsed.saturating_sub(self.audio_index as u128 * 20) >= 200 {
                self.observation.skipped += 1;
            } else {
                let bytes = &self.source.audio_packets[self.audio_index];
                self.io.send(&wire(
                    self.audio.handle,
                    self.datagram,
                    self.rtp_seq,
                    timestamp,
                    self.source.ssrc,
                    self.audio
                        .pt
                        .ok_or("original audio RTP payload type missing")?,
                    bytes,
                ))?;
                self.observation.send_cadence.record("audio", self.audio_index, self.start.elapsed().as_micros());
                self.datagram += 1;
                self.rtp_seq = self.rtp_seq.wrapping_add(1);
                self.observation.sent += 1;
                self.octets += bytes.len() as u32;
                if self.observation.sent == 1 || self.audio_index % 25 == 0 {
                    self.io
                        .send(&pack_sender_clock_datagram(&SenderClockDatagram {
                            stream_local_id: self.audio.handle,
                            seq: self.datagram,
                            report: SenderClockReport {
                                ssrc: self.source.ssrc,
                                rtp: timestamp,
                                ntp: ntp(self.unix + self.audio_index as u128 * 20_000),
                                packets: self.observation.sent,
                                octets: self.octets,
                                cname: "g6-replacement-target".into(),
                            },
                        })?)?;
                    self.datagram += 1;
                }
            }
            self.audio_index += 1;
        }
        if let (Some(video), Some(binding)) = (&self.source.video, self.video) {
            let pending = self
                .encoder
                .as_ref()
                .is_some_and(|encoder| encoder.pending());
            let original_us = self.video_index as u128 * 1_000_000 / 30;
            let due = self.start + Duration::from_micros(original_us as u64);
            if self.video_index < video.program.frame_count as usize
                && tokio::time::Instant::now() >= due
                && !pending
            {
                if !self.observation.video_prepared
                    || self.fresh_public_key.private_coordinate(self.video_index)
                    || self.start.elapsed().as_micros().saturating_sub(original_us) >= 200_000
                {
                    self.encoded = None;
                    self.observation.skipped_video += 1;
                    self.video_index += 1;
                    self.first_video_key = true;
                } else if let Some(frame) = self.encoded.take() {
                    if frame.index as usize != self.video_index {
                        return Err("encoder changed original programme position".into());
                    }
                    let key = video::key(&frame.bytes);
                    if self.fresh_public_key.needed && !key {
                        return Err(
                            "fresh public original video request returned a delta frame".into()
                        );
                    }
                    let timestamp = frame.index * 3000;
                    let mut complete = true;
                    for packet in video::packets(
                        binding,
                        video.ssrc,
                        timestamp,
                        &mut self.video_seq,
                        &mut self.datagram,
                        &frame.bytes,
                    ) {
                        if self.start.elapsed().as_micros().saturating_sub(original_us) >= 200_000 {
                            complete = false;
                            self.observation.skipped_video += 1;
                            break;
                        }
                        self.io.send(&packet)?;
                        self.observation.sent_video += 1;
                        self.video_octets += (packet.len() - 20) as u32;
                    }
                    self.first_video_key = !complete;
                    let needed = self.fresh_public_key.needed;
                    self.fresh_public_key.sent(self.video_index, key, complete);
                    if needed && !self.fresh_public_key.needed {
                        if let Some(row) = &mut self.observation.fresh_public_video_key {
                            row["first_complete_fresh_key_index"] = json!(self.video_index);
                        }
                    }
                    if complete {
                        self.observation.send_cadence.record("video", self.video_index, self.start.elapsed().as_micros());
                    }
                    if complete
                        && self
                            .last_video_clock
                            .is_none_or(|last| self.video_index - last >= 15)
                    {
                        self.io
                            .send(&pack_sender_clock_datagram(&SenderClockDatagram {
                                stream_local_id: binding.handle,
                                seq: self.datagram,
                                report: SenderClockReport {
                                    ssrc: video.ssrc,
                                    rtp: timestamp,
                                    ntp: ntp(self.unix + original_us),
                                    packets: self.observation.sent_video,
                                    octets: self.video_octets,
                                    cname: "g6-replacement-target".into(),
                                },
                            })?)?;
                        self.datagram += 1;
                        self.last_video_clock = Some(self.video_index);
                    }
                    self.video_index += 1;
                } else {
                    let deadline = (tokio::time::Instant::now() + Duration::from_millis(100))
                        .min(due + Duration::from_millis(200));
                    let feedback = self.io.keyframe(binding.handle, video.ssrc)?;
                    self.observation.video_feedback_requests += u32::from(feedback);
                    self.encoder
                        .as_mut()
                        .ok_or("missing live video encoder")?
                        .request(
                            self.video_index as u32,
                            self.first_video_key || self.fresh_public_key.needed || feedback,
                            deadline,
                        )?;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packet_poll_cannot_extend_original_programme() {
        let start = tokio::time::Instant::now();
        let until = start + Duration::from_secs(62);
        let mut packet = Received {
            bytes: Vec::new(),
            epoch: None,
            arrived: until - Duration::from_micros(1),
        };
        assert_eq!(packet.programme_arrival(start, until), Some(61_999_999));
        packet.arrived = until;
        assert_eq!(packet.programme_arrival(start, until), None);
        packet.arrived = until + Duration::from_micros(13);
        assert_eq!(packet.programme_arrival(start, until), None);
    }

    #[test]
    fn fresh_public_key_floor_preserves_every_original_due_coordinate_and_submicro_boundary() {
        for index in 0..1860 {
            let due = Duration::from_micros(index * 1_000_000 / 30);
            let mut state = FreshPublicVideoKey::default();
            state.completed(due);
            assert_eq!(state.floor, Some(index as usize));
            state.completed(due + Duration::from_nanos(1));
            assert_eq!(state.floor, Some(index as usize + 1));
        }
    }

    #[test]
    fn fresh_public_key_rejects_private_pending_reply_and_survives_partial_or_expired_output() {
        let mut state = FreshPublicVideoKey::default();
        // A private key and its following P request precede the completed Root.
        state.sent(0, true, true);
        state.completed(Duration::from_millis(50));
        assert_eq!(state.floor, Some(2));
        assert!(state.private_coordinate(1));
        state.sent(1, false, true); // Retained original pending reply, not fresh.
        assert!(state.needed);
        state.sent(1, true, true); // Even a private key cannot satisfy it.
        assert!(state.needed);
        state.sent(2, true, false); // Partial/expired eligible original key.
        assert!(state.needed);
        state.sent(3, false, true); // Delta cannot overwrite the sticky request.
        assert!(state.needed);
        state.sent(4, true, true);
        assert!(!state.needed);
    }

    #[test]
    fn fresh_public_key_does_not_retime_or_reuse_the_discarded_original_coordinate() {
        let mut state = FreshPublicVideoKey::default();
        state.completed(Duration::from_micros(33_334));
        let indices: Vec<_> = (1..5)
            .filter(|index| !state.private_coordinate(*index))
            .collect();
        assert_eq!(indices, [2, 3, 4]);
        // Packet timestamps remain the exact existing programme coordinates.
        assert_eq!(
            indices.iter().map(|index| index * 3000).collect::<Vec<_>>(),
            [6000, 9000, 12000]
        );
        assert!(state.needed);
    }
}
