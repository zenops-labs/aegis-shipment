//! The Tonic `ShipmentService` implementation.
//!
//! Each handler does the same five things in the same order, so a reviewer can
//! compare them line by line:
//!
//! 1. derive the deadline from the caller's `grpc-timeout`, capped at the domain
//!    ceiling (`deadline.rs`);
//! 2. open a span carrying the propagated trace context;
//! 3. validate the request into domain types (no `unwrap`, every failure typed);
//! 4. do the work inside the deadline, so a stalled dependency produces
//!    `DEADLINE_EXCEEDED` rather than a hung connection;
//! 5. map any failure through `error.rs`, which owns the status codes.

use chrono::Utc;
use tonic::{Request, Response, Status};
use tracing::Instrument;
use uuid::Uuid;

use shipment_contract::pb::shipment_service_server::ShipmentService;
use shipment_contract::pb::{
    AdvanceStatusRequest, AdvanceStatusResponse, CreateShipmentRequest, CreateShipmentResponse,
    GetShipmentRequest, GetShipmentResponse, ListEventsRequest, ListEventsResponse,
};
use shipment_contract::{CreatedPayload, StatusChangedPayload, convert};
use shipment_domain::{IdempotencyKey, NewShipment, Reference, SiteCode};
use shipment_store::StoreError;
use sqlx::PgPool;

use crate::deadline::{effective_timeout, with_deadline_service};
use crate::error::{ServiceError, invalid_argument};

/// Default page size for `ListEvents` when the caller does not ask.
const DEFAULT_PAGE_SIZE: i32 = 50;
/// Hard ceiling on `ListEvents` page size, so a caller cannot ask for the whole
/// timeline in one response and turn a read into a memory event.
const MAX_PAGE_SIZE: i32 = 200;

#[derive(Clone)]
pub struct ShipmentServiceImpl {
    pool: PgPool,
}

impl ShipmentServiceImpl {
    pub fn new(pool: PgPool) -> ShipmentServiceImpl {
        ShipmentServiceImpl { pool }
    }
}

/// Parse a uuid, attributing the failure to the field the caller sent.
fn parse_uuid(field: &'static str, value: &str) -> Result<Uuid, ServiceError> {
    Uuid::parse_str(value).map_err(|_| invalid_argument(&format!("{field} must be a uuid")))
}

/// The cursor for `ListEvents` keyset pagination: `<recorded_at rfc3339>:<uuid>`.
///
/// An opaque token rather than two exposed fields, so the pagination shape can
/// change without breaking a client. Marked provisional in the contract; see
/// `docs/CONTRACT_PROVENANCE.md`.
fn decode_page_token(token: &str) -> Result<Option<(chrono::DateTime<Utc>, Uuid)>, ServiceError> {
    if token.is_empty() {
        return Ok(None);
    }
    let (timestamp, id) = token
        .split_once(':')
        .ok_or_else(|| invalid_argument("page_token is malformed"))?;
    let timestamp = chrono::DateTime::parse_from_rfc3339(timestamp)
        .map_err(|_| invalid_argument("page_token is malformed"))?
        .with_timezone(&Utc);
    let id = Uuid::parse_str(id).map_err(|_| invalid_argument("page_token is malformed"))?;
    Ok(Some((timestamp, id)))
}

fn encode_page_token(recorded_at: chrono::DateTime<Utc>, id: Uuid) -> String {
    format!("{}:{id}", convert::timestamp_to_wire(recorded_at))
}

/// Record one finished RPC.
///
/// Called at the single return point of each handler rather than inside the
/// business logic, so a rejection and a success are both counted. A metric that
/// only counts successes hides exactly the traffic an operator needs to see.
fn record<T>(method: &str, started: std::time::Instant, result: &Result<T, Status>) {
    let code: i32 = match result {
        Ok(_) => 0,
        Err(status) => status.code() as i32,
    };
    crate::metrics::Metrics::global().observe(method, code, started.elapsed().as_secs_f64());
}

#[tonic::async_trait]
impl ShipmentService for ShipmentServiceImpl {
    async fn create_shipment(
        &self,
        request: Request<CreateShipmentRequest>,
    ) -> Result<Response<CreateShipmentResponse>, Status> {
        let timeout = effective_timeout(request.metadata());

        // Adopt the caller's trace. Without this the span below starts a new
        // trace and the edge's span is unrelated, so one request appears as two
        // disconnected traces -- the failure mode this whole module exists to
        // prevent.
        let parent: opentelemetry::Context = request
            .metadata()
            .get(crate::telemetry::TRACEPARENT)
            .and_then(|value| value.to_str().ok())
            .map(crate::telemetry::parent_from_traceparent)
            .unwrap_or_default();

        let started = std::time::Instant::now();
        let span = tracing::info_span!("create_shipment");
        {
            use tracing_opentelemetry::OpenTelemetrySpanExt as _;
            // Failure here means no exporter is installed, which is a supported
            // local configuration, so it is not an error.
            let _ = span.set_parent(parent);
        }

        let outcome_result = async move {
            let inner = request.into_inner();

            let reference = Reference::parse(&inner.reference)?;
            let origin = SiteCode::parse(&inner.origin)?;
            let destination = SiteCode::parse(&inner.destination)?;
            let idempotency_key = IdempotencyKey::parse(&inner.idempotency_key)?;

            let new = NewShipment {
                reference,
                origin,
                destination,
            };

            let occurred_at = Utc::now();

            // The payload is built from the id the store is about to use, inside the
            // store's transaction, so `shipment_event`, the outbox row and the
            // shipment cannot disagree about which id they describe. Building it here
            // with an id chosen here was a real defect: the event named an id no
            // shipment had.
            let outcome = with_deadline_service(timeout, async {
                shipment_store::create(
                    &self.pool,
                    &new,
                    idempotency_key.as_str(),
                    |shipment_id| {
                        serde_json::to_value(CreatedPayload {
                            shipment_id,
                            reference: new.reference.as_str().to_owned(),
                            origin: new.origin.as_str().to_owned(),
                            destination: new.destination.as_str().to_owned(),
                            occurred_at,
                        })
                    },
                    occurred_at,
                )
                .await
                .map_err(ServiceError::from)
            })
            .await?;

            Ok(Response::new(CreateShipmentResponse {
                shipment: Some(convert::shipment_to_wire(&outcome.shipment)),
                replayed: outcome.replayed,
            }))
        }
        .instrument(span)
        .await;

        // Record both outcomes at one place. Counting only errors would make a
        // healthy service look idle, and counting only successes would hide the
        // rejections an operator needs to see.
        let result = outcome_result.map_err(ServiceError::into_status);
        record("CreateShipment", started, &result);
        result
    }

    async fn get_shipment(
        &self,
        request: Request<GetShipmentRequest>,
    ) -> Result<Response<GetShipmentResponse>, Status> {
        let timeout = effective_timeout(request.metadata());
        let span = tracing::info_span!("get_shipment");

        async move {
            let inner = request.into_inner();
            let id = parse_uuid("id", &inner.id)?;

            let shipment = with_deadline_service(timeout, async {
                shipment_store::get(&self.pool, id)
                    .await
                    .map_err(ServiceError::from)
            })
            .await?;

            let shipment = shipment.ok_or_else(|| ServiceError::from(StoreError::NotFound(id)))?;

            Ok(Response::new(GetShipmentResponse {
                shipment: Some(convert::shipment_to_wire(&shipment)),
            }))
        }
        .instrument(span)
        .await
        .map_err(ServiceError::into_status)
    }

    async fn advance_status(
        &self,
        request: Request<AdvanceStatusRequest>,
    ) -> Result<Response<AdvanceStatusResponse>, Status> {
        let timeout = effective_timeout(request.metadata());
        let span = tracing::info_span!("advance_status");

        async move {
            let inner = request.into_inner();
            let id = parse_uuid("id", &inner.id)?;
            let idempotency_key = IdempotencyKey::parse(&inner.idempotency_key)?;

            // Read the current status, then let the table decide. The table is the
            // authority; this handler never compares statuses itself.
            let current = with_deadline_service(timeout, async {
                shipment_store::get(&self.pool, id)
                    .await
                    .map_err(ServiceError::from)
            })
            .await?
            .ok_or_else(|| ServiceError::from(StoreError::NotFound(id)))?;

            let applied = shipment_domain::transition_by_name(current.status, &inner.to_status)?;

            let occurred_at = Utc::now();
            let payload = serde_json::to_value(StatusChangedPayload {
                shipment_id: id,
                from: applied.from.as_db_str().to_owned(),
                to: applied.to.as_db_str().to_owned(),
                occurred_at,
            })
            .map_err(|e| {
                tracing::error!(error = %e, "could not serialise the status_changed payload");
                ServiceError::new(Status::internal("request could not be completed"))
            })?;

            let outcome = with_deadline_service(timeout, async {
                shipment_store::advance_status(
                    &self.pool,
                    id,
                    applied.from,
                    applied.to,
                    idempotency_key.as_str(),
                    &payload,
                    occurred_at,
                )
                .await
                .map_err(ServiceError::from)
            })
            .await?;

            Ok(Response::new(AdvanceStatusResponse {
                shipment: Some(convert::shipment_to_wire(&outcome.shipment)),
                from_status: applied.from.as_db_str().to_owned(),
                replayed: outcome.replayed,
            }))
        }
        .instrument(span)
        .await
        .map_err(ServiceError::into_status)
    }

    async fn list_events(
        &self,
        request: Request<ListEventsRequest>,
    ) -> Result<Response<ListEventsResponse>, Status> {
        let timeout = effective_timeout(request.metadata());
        let span = tracing::info_span!("list_events");

        async move {
            let inner = request.into_inner();
            let shipment_id = parse_uuid("shipment_id", &inner.shipment_id)?;

            let page_size = match inner.page_size {
                0 => DEFAULT_PAGE_SIZE,
                n if n < 0 => return Err(invalid_argument("page_size must be positive")),
                n => n.min(MAX_PAGE_SIZE),
            };
            let before = decode_page_token(&inner.page_token)?;

            // One extra row tells us whether there is a next page without a count.
            let fetch = i64::from(page_size) + 1;

            let mut events = with_deadline_service(timeout, async {
                shipment_store::list_events(&self.pool, shipment_id, fetch, before)
                    .await
                    .map_err(ServiceError::from)
            })
            .await?;

            let next_page_token = if events.len() as i64 > i64::from(page_size) {
                events.truncate(page_size as usize);
                events
                    .last()
                    .map(|last| encode_page_token(last.recorded_at, last.id))
                    .unwrap_or_default()
            } else {
                String::new()
            };

            Ok(Response::new(ListEventsResponse {
                events: events.iter().map(convert::event_to_wire).collect(),
                next_page_token,
            }))
        }
        .instrument(span)
        .await
        .map_err(ServiceError::into_status)
    }
}
