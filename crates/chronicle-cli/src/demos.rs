use chronicle_core::{ActivityError, RetryPolicy, WorkflowError};
use chronicle_engine::{ActivityRegistry, WorkflowRegistry};
use chronicle_sdk::{ActivityContext, ActivityOptions, Saga, WorkflowContext, select_first};
use futures_util::future::Either;
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Shared execution log for demos so we can verify no duplicate activity execution after crash recovery.
#[derive(Debug, Default, Clone)]
pub struct DemoTrace {
    pub events: Arc<Mutex<Vec<String>>>,
    pub payment_attempts: Arc<Mutex<u32>>,
}

impl DemoTrace {
    pub fn record(&self, msg: impl Into<String>) {
        if let Ok(mut guard) = self.events.lock() {
            guard.push(msg.into());
        }
    }

    pub fn snapshot(&self) -> Vec<String> {
        self.events.lock().map(|g| g.clone()).unwrap_or_default()
    }
}

pub fn register_demo_workflows(registry: &mut WorkflowRegistry) {
    registry.register("order_saga", |ctx: WorkflowContext, input: Value| async move {
        let order_id = input
            .get("order_id")
            .and_then(Value::as_str)
            .unwrap_or("ord-0")
            .to_owned();
        let amount = input.get("amount").and_then(Value::as_u64).unwrap_or(100);
        let fail_shipment = input
            .get("fail_shipment")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let hold_ms = input.get("hold_ms").and_then(Value::as_u64).unwrap_or(5_000);

        let _ver = ctx.get_version("order_saga_outbox_v1", 1, 1)?;
        // Runs from before `idempotency_key` keep the ID they have already sent out.
        let tx_id = match ctx.get_version("order_saga_tx_id", 0, 1)? {
            0 => ctx.new_uuid(),
            _ => ctx.idempotency_key()?,
        }
        .to_string();

        ctx.emit_outbox(
            "orders.events",
            &order_id,
            json!({ "event": "OrderCreated", "order_id": order_id, "amount": amount, "tx_id": tx_id }),
        )?;

        let mut saga = Saga::new(ctx.clone());

        // 1. Reserve inventory on the "inventory" task queue.
        let inv = ctx
            .activity_with_options(
                ActivityOptions::new(
                    "reserve_inventory",
                    json!({ "order_id": order_id, "sku": "SKU-42" }),
                )
                .task_queue("inventory"),
            )
            .await?;
        saga.add_compensation_with_options(
            "release_inventory",
            "release_inventory",
            Some("inventory".into()),
            json!({ "order_id": order_id, "reservation_id": inv.get("reservation_id") }),
            RetryPolicy::default(),
        )?;

        // 2. Charge payment on the "payments" task queue (retries transient failures with backoff).
        let pay_policy = RetryPolicy {
            initial_interval_ms: 10,
            backoff_coefficient: 2.0,
            maximum_interval_ms: 100,
            maximum_attempts: 4,
            non_retryable_errors: vec!["CardDeclined".into()],
            jitter_ratio: 0.0,
        };
        let payment = ctx
            .activity_with_options(
                ActivityOptions::new(
                    "charge_payment",
                    json!({ "order_id": order_id, "amount": amount, "tx_id": tx_id }),
                )
                .task_queue("payments")
                .retry_policy(pay_policy),
            )
            .await?;
        saga.add_compensation_with_options(
            "refund_payment",
            "refund_payment",
            Some("payments".into()),
            json!({ "order_id": order_id, "charge_id": payment.get("charge_id"), "amount": amount }),
            RetryPolicy::default(),
        )?;

        // 3. Durable fraud/settlement hold timer.
        ctx.sleep_named("settlement-hold", Duration::from_millis(hold_ms))
            .await?;

        // 4. Book shipment on the "shipping" task queue.
        let ship_policy = RetryPolicy {
            initial_interval_ms: 10,
            backoff_coefficient: 2.0,
            maximum_interval_ms: 50,
            maximum_attempts: 2,
            non_retryable_errors: Vec::new(),
            jitter_ratio: 0.0,
        };
        match ctx
            .activity_with_options(
                ActivityOptions::new(
                    "book_shipment",
                    json!({ "order_id": order_id, "fail": fail_shipment }),
                )
                .task_queue("shipping")
                .retry_policy(ship_policy),
            )
            .await
        {
            Ok(shipment) => {
                ctx.emit_outbox(
                    "orders.events",
                    &order_id,
                    json!({
                        "event": "OrderFulfilled",
                        "order_id": order_id,
                        "shipment_id": shipment.get("shipment_id")
                    }),
                )?;
                Ok(json!({
                    "status": "fulfilled",
                    "order_id": order_id,
                    "tx_id": tx_id,
                    "shipment": shipment
                }))
            }
            Err(err) => {
                // Run LIFO durable compensations: refund_payment -> release_inventory.
                let report = saga.compensate().await;
                ctx.emit_outbox(
                    "orders.events",
                    &order_id,
                    json!({
                        "event": "OrderCompensated",
                        "order_id": order_id,
                        "reason": err.to_string(),
                        "compensations": report.executed
                    }),
                )?;
                Err(WorkflowError::new(
                    "OrderCompensated",
                    format!(
                        "shipment failed ({err}); LIFO compensations all_succeeded={}",
                        report.all_succeeded
                    ),
                ))
            }
        }
    });

    registry.register(
        "approval_timer",
        |ctx: WorkflowContext, input: Value| async move {
            let request_id = input
                .get("request_id")
                .and_then(Value::as_str)
                .unwrap_or("req-0")
                .to_owned();
            let timeout_ms = input
                .get("timeout_ms")
                .and_then(Value::as_u64)
                .unwrap_or(60_000);

            let approve_fut = Box::pin(ctx.next_signal("approve"));
            let timer_fut =
                Box::pin(ctx.sleep_named("approval-deadline", Duration::from_millis(timeout_ms)));

            match select_first(approve_fut, timer_fut).await {
                Either::Left(payload) => {
                    ctx.cancel_timer("approval-deadline")?;
                    let action = ctx
                        .activity(
                            "execute_approved_action",
                            json!({ "request_id": request_id, "approval": payload }),
                        )
                        .await?;
                    ctx.emit_outbox(
                        "approvals.events",
                        &request_id,
                        json!({ "event": "Approved", "request_id": request_id, "action": action }),
                    )?;
                    Ok(json!({ "status": "approved", "request_id": request_id, "action": action }))
                }
                Either::Right(_) => {
                    ctx.emit_outbox(
                        "approvals.events",
                        &request_id,
                        json!({ "event": "ApprovalExpired", "request_id": request_id }),
                    )?;
                    Ok(json!({ "status": "expired", "request_id": request_id }))
                }
            }
        },
    );
}

pub fn register_demo_activities(registry: &mut ActivityRegistry, trace: DemoTrace) {
    let t = trace.clone();
    registry.register(
        "reserve_inventory",
        move |_ctx: ActivityContext, input: Value| {
            let t = t.clone();
            async move {
                let order_id = input.get("order_id").and_then(Value::as_str).unwrap_or("?");
                t.record(format!("reserve_inventory({order_id})"));
                Ok(json!({ "reservation_id": format!("res-{order_id}") }))
            }
        },
    );

    let t = trace.clone();
    registry.register(
        "release_inventory",
        move |_ctx: ActivityContext, input: Value| {
            let t = t.clone();
            async move {
                let order_id = input.get("order_id").and_then(Value::as_str).unwrap_or("?");
                t.record(format!("COMPENSATE release_inventory({order_id})"));
                Ok(json!({ "released": true }))
            }
        },
    );

    let t = trace.clone();
    registry.register(
        "charge_payment",
        move |ctx: ActivityContext, input: Value| {
            let t = t.clone();
            async move {
                let order_id = input.get("order_id").and_then(Value::as_str).unwrap_or("?");
                let attempt = {
                    let mut guard = t.payment_attempts.lock().unwrap_or_else(|e| e.into_inner());
                    *guard += 1;
                    *guard
                };
                if attempt == 1 {
                    t.record(format!(
                        "charge_payment({order_id}) attempt={} -> transient error (will retry)",
                        ctx.attempt
                    ));
                    return Err(ActivityError::retryable(
                        "GatewayTimeout",
                        "upstream payment gateway timed out",
                    ));
                }
                ctx.heartbeat(Some(json!({ "stage": "captured" }))).await;
                t.record(format!(
                    "charge_payment({order_id}) attempt={} -> OK",
                    ctx.attempt
                ));
                Ok(json!({ "charge_id": format!("chg-{order_id}") }))
            }
        },
    );

    let t = trace.clone();
    registry.register(
        "refund_payment",
        move |_ctx: ActivityContext, input: Value| {
            let t = t.clone();
            async move {
                let order_id = input.get("order_id").and_then(Value::as_str).unwrap_or("?");
                t.record(format!("COMPENSATE refund_payment({order_id})"));
                Ok(json!({ "refunded": true }))
            }
        },
    );

    let t = trace.clone();
    registry.register(
        "book_shipment",
        move |ctx: ActivityContext, input: Value| {
            let t = t.clone();
            async move {
                let order_id = input.get("order_id").and_then(Value::as_str).unwrap_or("?");
                let fail = input.get("fail").and_then(Value::as_bool).unwrap_or(false);
                if fail {
                    t.record(format!(
                        "book_shipment({order_id}) attempt={} -> carrier unavailable",
                        ctx.attempt
                    ));
                    return Err(ActivityError::retryable(
                        "CarrierUnavailable",
                        "no shipping slots available",
                    ));
                }
                t.record(format!("book_shipment({order_id}) -> OK"));
                Ok(json!({ "shipment_id": format!("shp-{order_id}") }))
            }
        },
    );

    let t = trace;
    registry.register(
        "execute_approved_action",
        move |_ctx: ActivityContext, input: Value| {
            let t = t.clone();
            async move {
                let req_id = input
                    .get("request_id")
                    .and_then(Value::as_str)
                    .unwrap_or("?");
                t.record(format!("execute_approved_action({req_id})"));
                Ok(json!({ "executed": true, "request_id": req_id }))
            }
        },
    );
}
