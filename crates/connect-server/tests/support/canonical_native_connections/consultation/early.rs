//! What happens between the recorded private switch and the first private sound.
//! The pair's audio follows the switch. The operation's own answer follows the
//! sound that the consultant decodes.
use super::*;
use connect_protocol::transitions::{OperationRecord, OperationState};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Case {
    /// The customer loses access instead of hanging up.
    RemoteRevoked,
    /// The same, long after the private talk was completed.
    RemoteRevokedLater,
    /// The customer and the consultant leave together.
    RemoteAndConsultantLeave,
    /// The customer and the agent leave together.
    RemoteAndAgentLeave,
    /// The consultant loses access.
    ConsultantRevoked,
    /// Nobody speaks until the operation gives up waiting.
    Unheard,
    /// The agent returns to the customer before anybody spoke.
    ReturnedUnheard,
}

pub(super) struct Scene {
    pub f: Fixture,
    /// Consultant, agent, customer, and the consultant's public device.
    pub probes: Vec<CanonicalClient>,
    pub cid: String,
    pub handles: [u16; 3],
    pub record: String,
    pub issuer: String,
    pub operation: String,
    pub consultant: String,
}

impl Scene {
    async fn state(&self, state: OperationState, within: u64) -> OperationRecord {
        let record = observe_control(
            &self.f,
            &self.issuer,
            &self.operation,
            ControlNeed::State(state),
            Duration::from_secs(within),
        )
        .await;
        assert_eq!(record.record_id, self.record);
        record
    }

    /// The agent and the consultant hear each other.
    async fn pair_talks(&mut self, sequence: u32) {
        let [consultant, agent, _] = self.handles;
        assert_audio_reaches_other_participant(&mut self.probes, consultant, &[agent], sequence)
            .await;
        self.probes.swap(0, 1);
        assert_audio_reaches_other_participant(
            &mut self.probes,
            agent,
            &[consultant],
            sequence + 1000,
        )
        .await;
        self.probes.swap(0, 1);
    }

    /// The agent speaks and the customer on hold hears nothing.
    async fn customer_hears_nothing(&mut self) {
        let [_, agent, customer] = self.handles;
        self.probes.swap(0, 1);
        self.probes.swap(1, 2);
        assert_audio_is_silent_after_unsubscribe(&mut self.probes, agent, customer).await;
        self.probes.swap(1, 2);
        self.probes.swap(0, 1);
    }

    /// A revoked person has no connection left to hear anything on.
    async fn connection_is_gone(&mut self, probe: usize) {
        let heard = async {
            while self.probes[probe]
                .receive_native_media_datagram()
                .await
                .is_ok()
            {}
        };
        tokio::time::timeout(Duration::from_secs(3), heard)
            .await
            .expect("a revoked person still holds a connection");
    }

    fn revoke(&self, credential: &str) {
        let operator = self.f.server.store.authenticate(&self.f.admin).unwrap();
        self.f.server.store.revoke(&operator, credential).unwrap();
    }

    /// The credential that the server admitted this connection with.
    fn credential_of(&self, connection: &str) -> String {
        rusqlite::Connection::open(self.f.server.store.path())
            .unwrap()
            .query_row(
                "SELECT credential_id FROM native_admission_sources WHERE connection_id=?1",
                [connection],
                |row| row.get(0),
            )
            .unwrap()
    }

    async fn restore(&self, continuing: bool, retired: Vec<&str>) -> String {
        let revision = session_now(&self.f).topology_revision;
        let returned = perform_return(
            &self.f,
            &self.cid,
            &self.record,
            revision,
            continuing,
            retired,
        )
        .await;
        returned["record_id"].as_str().unwrap().to_owned()
    }

    pub(super) async fn run(mut self, case: Case) {
        match case {
            Case::RemoteRevoked | Case::RemoteRevokedLater => {
                if case == Case::RemoteRevokedLater {
                    self.pair_talks(80000).await;
                    self.state(OperationState::Completed, 5).await;
                    // The private routes were renewed and the Session owner
                    // took over. Nothing of the handover is still under way.
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    self.pair_talks(81500).await;
                }
                self.revoke(&self.credential_of("codec-source"));
                wait_slots(&self.f, 3).await;
                self.pair_talks(83000).await;
                self.connection_is_gone(2).await;
                self.state(OperationState::Completed, 5).await;
                evidence::attempt(&self.f, &self.record, evidence::Observation::Decoded);
                self.restore(false, vec!["codec-source", "private-consultant"])
                    .await;
            }
            Case::RemoteAndConsultantLeave => {
                self.probes[2].close();
                self.probes[0].close();
                wait_slots(&self.f, 2).await;
                self.state(OperationState::Unknown, 5).await;
                let lost = evidence::Observation::Unheard("consultant-ended");
                evidence::attempt(&self.f, &self.record, lost);
            }
            Case::RemoteAndAgentLeave => {
                self.probes[2].close();
                self.probes[1].close();
                wait_slots(&self.f, 2).await;
                self.state(OperationState::Unknown, 5).await;
                let lost = evidence::Observation::Unheard("primary-ended");
                evidence::attempt(&self.f, &self.record, lost);
            }
            Case::ConsultantRevoked => {
                self.revoke(&self.consultant);
                wait_slots(&self.f, 3).await;
                self.connection_is_gone(0).await;
                // Whether the customer hears the agent again at once is not
                // this test's subject.
                self.state(OperationState::Unknown, 5).await;
            }
            Case::Unheard => {
                self.state(OperationState::Unknown, 40).await;
                let silent = evidence::Observation::Unheard("timeout");
                evidence::attempt(&self.f, &self.record, silent);
                // The recorded switch stands, so the pair can talk and the
                // customer on hold hears none of it.
                self.pair_talks(83000).await;
                self.customer_hears_nothing().await;
                // The late sound does not rewrite a finished answer.
                self.state(OperationState::Unknown, 1).await;
                self.restore(true, vec!["private-consultant"]).await;
                self.public_talk().await;
            }
            Case::ReturnedUnheard => {
                let returned = self.restore(true, vec!["private-consultant"]).await;
                self.public_talk().await;
                evidence::cancelled(&self.f, &self.record, &returned);
            }
        }
        for client in self.probes {
            client.close();
        }
        self.f.server.shutdown().await.unwrap();
    }

    /// The agent and the customer hear each other again.
    async fn public_talk(&mut self) {
        let [_, agent, customer] = self.handles;
        self.probes.swap(0, 2);
        assert_audio_reaches_other_participant(&mut self.probes, customer, &[agent], 88000).await;
        self.probes.swap(0, 1);
        assert_audio_reaches_other_participant(&mut self.probes, agent, &[customer], 89000).await;
        self.probes.swap(0, 1);
        self.probes.swap(0, 2);
    }
}

async fn case(case: Case) {
    private_candidate_case_with_auxiliary_checks(
        true,
        false,
        false,
        false,
        false,
        None,
        false,
        false,
        Some(Auxiliary::Early(case)),
    )
    .await;
}

#[tokio::test]
async fn production_private_talk_goes_on_when_the_customer_loses_access_before_the_first_sound() {
    case(Case::RemoteRevoked).await;
}

#[tokio::test]
async fn production_private_talk_goes_on_when_the_customer_loses_access_long_after_completion() {
    case(Case::RemoteRevokedLater).await;
}

#[tokio::test]
async fn production_private_talk_is_not_completed_when_the_consultant_leaves_with_the_customer() {
    case(Case::RemoteAndConsultantLeave).await;
}

#[tokio::test]
async fn production_private_talk_is_not_completed_when_the_agent_leaves_with_the_customer() {
    case(Case::RemoteAndAgentLeave).await;
}

#[tokio::test]
async fn production_private_talk_ends_when_the_consultant_loses_access_before_the_first_sound() {
    case(Case::ConsultantRevoked).await;
}

#[tokio::test]
async fn production_private_talk_stays_open_and_returnable_after_nobody_spoke_in_time() {
    case(Case::Unheard).await;
}

#[tokio::test]
async fn production_private_talk_returned_before_the_first_sound_is_never_completed() {
    case(Case::ReturnedUnheard).await;
}
