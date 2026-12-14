#![allow(clippy::unwrap_used)]
use connect_session_runtime::{
    ModelMismatch, Runtime, RuntimeModel, SessionId, SessionKey, TenantId,
};

const CHART: &[u8] = include_bytes!("../../../orchestration/connect.yaml");

#[test]
fn startup_accepts_only_the_compiler_input() {
    let model = RuntimeModel::from_yaml(CHART).unwrap();
    assert_eq!(model.version(), 3);
    assert_eq!(model.sha256(), connect_orchestration::compiler::MODEL_HASH);
    let runtime = Runtime::with_model(model, 2, 16);
    let slot = runtime
        .open(SessionKey {
            tenant: TenantId::new("tenant").unwrap(),
            session: SessionId::new("meeting").unwrap(),
        })
        .unwrap();
    assert_eq!(
        runtime.read(slot, |session| session.model()).unwrap(),
        model
    );
    let mut changed = CHART.to_vec();
    changed.push(b' ');
    for bytes in [
        include_bytes!("../../../orchestration/history/v2.yaml").as_slice(),
        changed.as_slice(),
        &CHART[1..],
        &[],
    ] {
        assert_eq!(RuntimeModel::from_yaml(bytes), Err(ModelMismatch));
    }
}
