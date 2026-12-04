// Surface checks for the WebAssembly-friendly helpers.  These run on the host
// target; the helpers themselves are dependency-free and also compile for
// `wasm32-unknown-unknown`.
use walsy_cache::{command_body, WalsyError, WasmRequest};

fn main() {}

#[test]
fn wasm_error_implements_display_and_std_error() {
    let error = WalsyError::message("boom");
    assert_eq!(error.to_string(), "boom");
    let _: &dyn std::error::Error = &error;
}

#[test]
fn wasm_builders_accept_str_and_byte_slices() {
    let request = WasmRequest::new()
        .url("https://example.invalid")
        .header("authorization", b"Bearer token".as_slice())
        .body(b"{\"hello\":1}".as_slice());

    assert_eq!(request.url, "https://example.invalid");
    assert_eq!(
        request.headers,
        vec![("authorization".to_owned(), "Bearer token".to_owned())]
    );
    assert_eq!(request.body, b"{\"hello\":1}".as_slice());

    let text = WasmRequest::new().body_text("ping");
    assert_eq!(text.body, b"ping");

    let body = command_body(vec![serde_json::json!("SET"), serde_json::json!("k")]);
    assert_eq!(body, serde_json::json!(["SET", "k"]));
}