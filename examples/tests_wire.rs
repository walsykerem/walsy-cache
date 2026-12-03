#![allow(dead_code)]
use super::harness::*;

#[tokio::test]
async fn placeholder() {
    let fixture = Fixture::plain().await;
    assert_eq!(status(&fixture.get("/metrics").await), 200);
}
