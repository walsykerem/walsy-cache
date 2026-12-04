// Native-only modules: they pull in the HTTP client stack (reqwest/tokio) and
// are therefore not compiled for the `wasm32-unknown-unknown` target.
#[cfg(not(target_arch = "wasm32"))]
pub mod command;
#[cfg(not(target_arch = "wasm32"))]
pub mod commands;
#[cfg(not(target_arch = "wasm32"))]
pub mod http;
#[cfg(not(target_arch = "wasm32"))]
pub mod pipeline;
#[cfg(not(target_arch = "wasm32"))]
pub mod pubsub;
#[cfg(not(target_arch = "wasm32"))]
pub mod search;
#[cfg(not(target_arch = "wasm32"))]
pub mod vector;
#[cfg(not(target_arch = "wasm32"))]
pub mod walsy;

// Modules that are safe on every target.
pub mod error;
pub mod util;
pub mod wasm;

// Re-exports for the native target (unchanged public surface).
#[cfg(not(target_arch = "wasm32"))]
pub use command::{Cmd, Deserializer, ExecOptions, MessageHandler, StreamOptions};
#[cfg(not(target_arch = "wasm32"))]
pub use commands::array::{
    ArGrepCombine, ArGrepOptions, ArGrepPredicate, ArInfoOptions, ArOpOperation, ArrayNamespace,
};
#[cfg(not(target_arch = "wasm32"))]
pub use commands::bit::{BitFieldOp, BitFieldOverflow, BitOp, BitRange, BitRangeMode};
#[cfg(not(target_arch = "wasm32"))]
pub use commands::geo::{
    GeoAddOptions, GeoCenter, GeoOrder, GeoRadiusType, GeoSearchCount, GeoSearchOptions,
    GeoSearchStoreOptions, GeoShape, GeoUnit,
};
#[cfg(not(target_arch = "wasm32"))]
pub use commands::hashes::{HGetExOptions, HSetExConditional, HSetExExpiration, HSetExOptions};
#[cfg(not(target_arch = "wasm32"))]
pub use commands::json::{JsonGetOptions, JsonNamespace, JsonSetCondition};
#[cfg(not(target_arch = "wasm32"))]
pub use commands::keys::ExpireCondition;
#[cfg(not(target_arch = "wasm32"))]
pub use commands::keys::ScanOptions;
#[cfg(not(target_arch = "wasm32"))]
pub use commands::lists::{LMPopDirection, LPosOptions};
#[cfg(not(target_arch = "wasm32"))]
pub use commands::scripts::{Script, ScriptRO};
#[cfg(not(target_arch = "wasm32"))]
pub use commands::server::FunctionsNamespace;
#[cfg(not(target_arch = "wasm32"))]
pub use commands::streams::{
    XAddOptions, XAutoClaimOptions, XClaimOptions, XGroupOptions, XInfoOptions, XPendingOptions,
    XReadGroupOptions, XReadOptions, XRefPolicy, XTrimOptions,
};
#[cfg(not(target_arch = "wasm32"))]
pub use commands::strings::{GetExOptions, SetOptions};
#[cfg(not(target_arch = "wasm32"))]
pub use commands::zsets::{
    PopMode, StoreAggregate, ZAddOptions, ZRangeByOptions, ZRangeOptions, ZSetOptions,
};
pub use error::WalsyError;
#[cfg(not(target_arch = "wasm32"))]
pub use http::{
    Headers, HttpClient, HttpClientConfig, MiddlewareClient, MiddlewareFn, MiddlewareHook, Request,
    Requester, Response, ResponseEncoding, RetryConfig, Telemetry,
};
#[cfg(not(target_arch = "wasm32"))]
pub use pipeline::{AutoPipeline, Pipeline};
#[cfg(not(target_arch = "wasm32"))]
pub use pubsub::Subscriber;
#[cfg(not(target_arch = "wasm32"))]
pub use search::{
    AggregateOptions, CreateIndexParams, FlatField, HighlightOptions, QueryOptions, ScoreFunc,
    ScoreFuncField, SearchIndex, SearchNamespace,
};
#[cfg(not(target_arch = "wasm32"))]
pub use vector::{VectorCreateOptions, VectorIndex, VectorInput, VectorNamespace};
#[cfg(not(target_arch = "wasm32"))]
pub use walsy::{Walsy, WalsyOptions};

// Wasm surface is available on every target.
pub use wasm::*;
