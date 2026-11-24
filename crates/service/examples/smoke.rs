//! A manual smoke client for the running server.
//!
//! Not a test: the tests start their own server. This exists so a person can drive a
//! real request at a running process without installing grpcurl, which is not in the
//! verified toolchain. Run with:
//!
//!     cargo run -p shipment-service --example smoke -- http://127.0.0.1:50153 REF-1 KEY-1
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use shipment_contract::pb::CreateShipmentRequest;
use shipment_contract::pb::shipment_service_client::ShipmentServiceClient;

#[tokio::main]
async fn main() {
    let mut args = std::env::args().skip(1);
    let addr = args
        .next()
        .expect("usage: smoke <addr> <reference> <idempotency-key>");
    let reference = args.next().expect("reference");
    let key = args.next().expect("idempotency key");

    let mut client = ShipmentServiceClient::connect(addr).await.expect("connect");

    let response = client
        .create_shipment(CreateShipmentRequest {
            reference,
            origin: "LHR1".to_owned(),
            destination: "NYC1".to_owned(),
            idempotency_key: key,
        })
        .await
        .expect("create_shipment")
        .into_inner();

    println!(
        "replayed={} shipment={:?}",
        response.replayed, response.shipment
    );
}
