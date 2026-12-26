use anvai_io_plan::aggregate::{
    assess, Assessment, Demand, HashState, Order, Pressure, Priority, Shape,
};

fn shape() -> Shape {
    Shape {
        demand: Demand::Full,
        order: Order::Disposable,
        hash: Some(HashState {
            groups_per_instance: 10,
            bytes_per_group: 8,
            fixed_bytes: 20,
            instances: 3,
            instance_limit: 100,
            remaining_bytes: 300,
        }),
    }
}

#[test]
fn both_budgets_include_fixed_state_and_accept_equality() {
    let mut input = shape();
    let decision = assess(input);
    assert_eq!(decision.pressure, Pressure::FitsEstimate);
    assert_eq!(decision.priority, Priority::TryHash);
    assert_eq!(decision.instance_bytes, Some(100));
    assert_eq!(decision.total_bytes, Some(300));
    input.hash.as_mut().unwrap().remaining_bytes = 299;
    assert_eq!(assess(input).pressure, Pressure::Concurrent);
    assert_eq!(assess(input).priority, Priority::Abstain);
    input.hash.as_mut().unwrap().instance_limit = 99;
    assert_eq!(assess(input).pressure, Pressure::Both);
    input.hash.as_mut().unwrap().remaining_bytes = 300;
    assert_eq!(assess(input).pressure, Pressure::Instance);
    assert_eq!(assess(input).priority, Priority::Abstain);
}

#[test]
fn preserve_order_and_decline_unknowns() {
    let mut input = shape();
    input.order = Order::Presorted;
    assert_eq!(assess(input).priority, Priority::TrySorted);
    input.order = Order::Useful;
    assert_eq!(assess(input).priority, Priority::Abstain);
    input.demand = Demand::MayStop;
    assert_eq!(assess(input).priority, Priority::TrySorted);
    input.order = Order::Disposable;
    assert_eq!(assess(input).priority, Priority::Abstain);
    input.order = Order::Unknown;
    input.demand = Demand::Full;
    assert_eq!(assess(input).priority, Priority::Abstain);
    input.order = Order::Presorted;
    input.demand = Demand::Unknown;
    assert_eq!(assess(input).priority, Priority::Abstain);
    input.hash = None;
    assert_eq!(assess(input).pressure, Pressure::Unknown);
}

#[test]
fn missing_estimates_and_overflow_never_look_like_a_fit() {
    let h = shape().hash.unwrap();
    for hash in [
        None,
        Some(HashState {
            groups_per_instance: 0,
            ..h
        }),
        Some(HashState {
            bytes_per_group: 0,
            ..h
        }),
        Some(HashState { instances: 0, ..h }),
        Some(HashState {
            groups_per_instance: u64::MAX,
            ..h
        }),
        Some(HashState {
            fixed_bytes: u64::MAX,
            ..h
        }),
        Some(HashState {
            instances: u64::MAX,
            ..h
        }),
    ] {
        let unknown = assess(Shape { hash, ..shape() });
        assert_eq!(unknown.priority, Priority::Abstain);
        assert_eq!(unknown.pressure, Pressure::Unknown);
        assert_eq!(unknown.total_bytes, None);
    }
}

// stock-cte-memory.json. Only the planned count, configured memory and
// consumer paths are inputs. Sweep hypothetical state sizes independently.
#[test]
fn replay_serial_grouped_cte() {
    for width in [64, 128] {
        for mem in [512, 32768] {
            for demand in [Demand::Full, Demand::MayStop] {
                for order in [Order::Useful, Order::Disposable] {
                    let budget = mem * 1024 * 2;
                    let result = assess(Shape {
                        demand,
                        order,
                        hash: Some(HashState {
                            groups_per_instance: 26214,
                            bytes_per_group: width,
                            fixed_bytes: 0,
                            instances: 1,
                            instance_limit: budget,
                            remaining_bytes: budget,
                        }),
                    });
                    let Assessment {
                        priority, pressure, ..
                    } = result;
                    assert_eq!(
                        pressure,
                        if mem == 512 {
                            Pressure::Both
                        } else {
                            Pressure::FitsEstimate
                        }
                    );
                    assert_eq!(
                        priority,
                        match (demand, order, mem) {
                            (Demand::MayStop, Order::Useful, _) => Priority::TrySorted,
                            (Demand::Full, Order::Disposable, 32768) => Priority::TryHash,
                            _ => Priority::Abstain,
                        }
                    );
                }
            }
        }
    }
}
