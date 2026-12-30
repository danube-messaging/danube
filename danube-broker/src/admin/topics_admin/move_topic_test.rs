use super::*;

/// Every state that takes no topics has a reason to show.
#[test]
fn a_reason_for_every_state_that_takes_no_topics() {
    for desired in [DesiredState::Active, DesiredState::Drained] {
        for (stopping, lakehouse) in [(false, false), (true, false), (false, true), (true, true)] {
            let state = BrokerState {
                desired,
                stopping,
                lakehouse,
                ..Default::default()
            };
            assert_eq!(refusal(&state).is_none(), state.accepts_topics());
        }
    }
}
