#![allow(dead_code)]

// Standalone example builds (autoexamples) only need a no-op main; the test
// suite below is compiled when cache_server includes this file.
#[cfg(not(test))]
fn main() {}

#[cfg(test)]
mod suite {
    use std::collections::HashMap;
    use std::net::SocketAddr;
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use serde_json::{json, Value};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    use crate::*;

    struct Fixture {
        addr: SocketAddr,
        store: Store,
        task: tokio::task::JoinHandle<()>,
    }

    impl Fixture {
        async fn new(config: Config) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let store: Store = Arc::new(Mutex::new(State::default()));
            let shared = Arc::new(config);
            let limiter: Limiter = Arc::new(Mutex::new(HashMap::new()));
            let accepted = store.clone();
            let task = tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        break;
                    };
                    let store = accepted.clone();
                    let config = shared.clone();
                    let limiter = limiter.clone();
                    tokio::spawn(async move { serve(stream, store, config, limiter).await });
                }
            });
            Self { addr, store, task }
        }

        async fn plain() -> Self {
            Self::new(Config {
                token: None,
                admin_token: None,
                rate_limit: 0,
                stale_window: Duration::ZERO,
                max_entries: 1_000,
            })
            .await
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    fn request(method: &str, path: &str, headers: &[(&str, &str)], body: Option<&str>) -> String {
        let mut raw = format!("{method} {path} HTTP/1.1\r\nHost: fixture\r\nConnection: close\r\n");
        for (name, value) in headers {
            raw.push_str(name);
            raw.push_str(": ");
            raw.push_str(value);
            raw.push_str("\r\n");
        }
        if let Some(body) = body {
            raw.push_str(&format!("Content-Length: {}\r\n", body.len()));
        }
        raw.push_str("\r\n");
        if let Some(body) = body {
            raw.push_str(body);
        }
        raw
    }

    async fn exchange(addr: SocketAddr, raw: &str) -> String {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(raw.as_bytes()).await.unwrap();
        stream.flush().await.unwrap();
        let mut bytes = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut bytes))
            .await
            .expect("response before deadline")
            .unwrap();
        String::from_utf8_lossy(&bytes).into_owned()
    }

    fn status(raw: &str) -> u16 {
        raw.split_whitespace()
            .nth(1)
            .and_then(|value| value.parse().ok())
            .expect("status line")
    }

    fn header(raw: &str, wanted: &str) -> Option<String> {
        raw.split("\r\n")
            .skip(1)
            .take_while(|line| !line.is_empty())
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case(wanted))
            .map(|(_, value)| value.trim().to_owned())
    }

    fn body(raw: &str) -> &str {
        raw.split_once("\r\n\r\n")
            .map(|(_, body)| body)
            .unwrap_or("")
    }

    fn json_body(raw: &str) -> Value {
        serde_json::from_str(body(raw)).expect("json body")
    }

    const LANGUAGE_CLIENTS: [(&str, &str); 23] = [
        ("python", "python.py"),
        ("fastapi", "fastapi_client.py"),
        ("javascript", "javascript.js"),
        ("typescript", "typescript.ts"),
        ("nextjs", "nextjs.js"),
        ("cloudflare_workers", "cloudflare_workers.js"),
        ("bun", "bun.js"),
        ("deno", "deno.js"),
        ("java", "java.java"),
        ("csharp", "csharp.cs"),
        ("dotnet_minimal_api", "dotnet_minimal_api.cs"),
        ("php", "php.php"),
        ("go", "go.go"),
        ("ruby", "ruby.rb"),
        ("swift", "swift.swift"),
        ("kotlin", "kotlin.kt"),
        ("cpp", "cpp.cpp"),
        ("rust", "rust.rs"),
        ("dart", "dart.dart"),
        ("elixir", "elixir.exs"),
        ("lua", "lua.lua"),
        ("r", "r.R"),
        ("scala", "scala.scala"),
    ];

    fn tool_exists(tool: &str) -> bool {
        let Some(paths) = std::env::var_os("PATH") else {
            return false;
        };
        std::env::split_paths(&paths).any(|dir| dir.join(tool).is_file())
    }

    fn available(language: &str) -> bool {
        match language {
            "python" | "fastapi" => tool_exists("python3") || tool_exists("python"),
            "javascript" | "typescript" | "nextjs" | "cloudflare_workers" => tool_exists("node"),
            "bun" => tool_exists("bun") || tool_exists("node"),
            "deno" => tool_exists("deno") || tool_exists("bun"),
            "java" => tool_exists("java"),
            "csharp" => tool_exists("dotnet"),
            "dotnet_minimal_api" => tool_exists("dotnet"),
            "php" => tool_exists("php"),
            "go" => tool_exists("go"),
            "ruby" => tool_exists("ruby"),
            "swift" => tool_exists("swift"),
            "kotlin" => tool_exists("kotlinc"),
            "cpp" => tool_exists("g++") || tool_exists("clang++") || tool_exists("c++"),
            "rust" => tool_exists("rustc"),
            "dart" => tool_exists("dart"),
            "elixir" => tool_exists("elixir"),
            "lua" => {
                (tool_exists("lua") || tool_exists("lua5.4") || tool_exists("lua5.3"))
                    && tool_exists("curl")
            }
            "r" => tool_exists("Rscript"),
            "scala" => tool_exists("scala") || tool_exists("scalac"),
            _ => false,
        }
    }

    fn scratch(language: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("walsy-e2e-{language}"));
        let _ = std::fs::create_dir_all(&dir);
        dir
    }

    fn run_snippet(language: &str, path: &Path) -> std::io::Result<std::process::Output> {
        let scratch = scratch(language);
        match language {
            "python" | "fastapi" => {
                let tool = if tool_exists("python3") {
                    "python3"
                } else {
                    "python"
                };
                Command::new(tool).arg(path).output()
            }
            "nextjs" => {
                let abs = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
                let script = format!(
                    "import('file://{}').then(m => m.check()).catch(e => {{ console.error(e); process.exitCode = 1; }})",
                    abs.display()
                );
                Command::new("node").arg("--input-type=module").arg("-e").arg(script).output()
            }
            "cloudflare_workers" => {
                let abs = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
                let script = format!(
                    "import('file://{}').then(m => m.default.fetch(new Request('http://localhost/'), process.env, {{}})).then(r => {{ if (!r.ok) process.exitCode = 1; }}).catch(e => {{ console.error(e); process.exitCode = 1; }})",
                    abs.display()
                );
                Command::new("node").arg("--input-type=module").arg("-e").arg(script).output()
            }
            "bun" => {
                if tool_exists("bun") {
                    Command::new("bun").arg(path).output()
                } else {
                    Command::new("node").arg(path).output()
                }
            }
            "deno" => {
                if tool_exists("deno") {
                    Command::new("deno").arg("run").arg("--allow-net").arg("--allow-env").arg(path).output()
                } else {
                    Command::new("bun").arg(path).output()
                }
            }
            "javascript" | "typescript" | "elixir" | "swift" | "php" | "ruby" | "java" => {
                let tool = match language {
                    "javascript" | "typescript" => "node",
                    "elixir" => "elixir",
                    "swift" => "swift",
                    "php" => "php",
                    "ruby" => "ruby",
                    _ => "java",
                };
                Command::new(tool).arg(path).output()
            }
            "csharp" => Command::new("dotnet").arg("run").arg(path).output(),
            "dotnet_minimal_api" => Command::new("dotnet").arg("run").arg(path).output(),
            "go" => Command::new("go").arg("run").arg(path).output(),
            "dart" => Command::new("dart").arg("run").arg(path).output(),
            "r" => Command::new("Rscript").arg(path).output(),
            "lua" => {
                let tool = if tool_exists("lua") {
                    "lua"
                } else if tool_exists("lua5.4") {
                    "lua5.4"
                } else {
                    "lua5.3"
                };
                Command::new(tool).arg(path).output()
            }
            "kotlin" => {
                let jar = scratch.join("main.jar");
                let compiled = Command::new("kotlinc")
                    .arg(path)
                    .arg("-include-runtime")
                    .arg("-d")
                    .arg(&jar)
                    .output()?;
                if !compiled.status.success() {
                    return Ok(compiled);
                }
                Command::new("java").arg("-jar").arg(jar).output()
            }
            "cpp" => {
                let compiler = if tool_exists("g++") {
                    "g++"
                } else if tool_exists("clang++") {
                    "clang++"
                } else {
                    "c++"
                };
                let binary = scratch.join("main");
                let compiled = Command::new(compiler)
                    .arg("-std=c++17")
                    .arg(path)
                    .arg("-o")
                    .arg(&binary)
                    .output()?;
                if !compiled.status.success() {
                    return Ok(compiled);
                }
                Command::new(binary).output()
            }
            "rust" => {
                let binary = scratch.join("main");
                let compiled = Command::new("rustc")
                    .arg(path)
                    .arg("-o")
                    .arg(&binary)
                    .output()?;
                if !compiled.status.success() {
                    return Ok(compiled);
                }
                Command::new(binary).output()
            }
            "scala" => {
                if tool_exists("scala") {
                    Command::new("scala").arg(path).output()
                } else {
                    let classes = scratch.join("classes");
                    let _ = std::fs::create_dir_all(&classes);
                    let compiled = Command::new("scalac")
                        .arg("-d")
                        .arg(&classes)
                        .arg(path)
                        .output()?;
                    if !compiled.status.success() {
                        return Ok(compiled);
                    }
                    Command::new("scala")
                        .arg("-cp")
                        .arg(&classes)
                        .arg("Main")
                        .output()
                }
            }
            _ => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "unknown language",
            )),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn language_clients_against_real_server() {
        let fixture = Fixture::plain().await;
        std::env::set_var("WALSY_ADDR", fixture.addr.to_string());
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        for (language, file) in LANGUAGE_CLIENTS {
            if !available(language) {
                eprintln!("skip {language} (tool missing)");
                continue;
            }
            let path = root.join("tests/language_clients").join(file);
            let output = run_snippet(language, &path)
                .unwrap_or_else(|error| panic!("{language} could not run: {error}"));
            if !output.status.success() {
                eprintln!("{}", String::from_utf8_lossy(&output.stdout));
                eprintln!("{}", String::from_utf8_lossy(&output.stderr));
                panic!("{language} failed against the real server");
            }
            eprintln!("ok {language} against real server");
        }
    }

    #[tokio::test]
    async fn rest_get_head_and_cache_headers() {
        let fixture = Fixture::plain().await;
        let put = exchange(
            fixture.addr,
            &request(
                "PUT",
                "/k/head",
                &[("Content-Type", "application/json")],
                Some(r#"{"value":"head"}"#),
            ),
        )
        .await;
        assert_eq!(status(&put), 201);
        let etag = header(&put, "etag").expect("put etag");
        assert!(etag.starts_with('"') && etag.ends_with('"'));
        assert!(header(&put, "last-modified").is_some());
        assert_eq!(header(&put, "cache-control").as_deref(), Some("max-age=0"));

        let get = exchange(fixture.addr, &request("GET", "/k/head", &[], None)).await;
        assert_eq!(status(&get), 200);
        assert_eq!(json_body(&get), json!("head"));
        assert_eq!(header(&get, "etag").as_deref(), Some(etag.as_str()));
        assert_eq!(header(&get, "cache-control").as_deref(), Some("max-age=0"));
        assert_eq!(
            header(&get, "content-type").as_deref(),
            Some("application/json")
        );

        let head = exchange(fixture.addr, &request("HEAD", "/k/head", &[], None)).await;
        assert_eq!(status(&head), 200);
        assert!(body(&head).is_empty());
        assert_eq!(
            header(&head, "content-length").as_deref(),
            header(&get, "content-length").as_deref()
        );
        assert_eq!(header(&head, "etag").as_deref(), Some(etag.as_str()));
    }

    #[tokio::test]
    async fn options_and_method_errors_use_allow() {
        let fixture = Fixture::plain().await;
        let put = exchange(
            fixture.addr,
            &request(
                "PUT",
                "/k/options",
                &[("Content-Type", "application/json")],
                Some(r#"{"value":1}"#),
            ),
        )
        .await;
        assert_eq!(status(&put), 201);

        let options = exchange(fixture.addr, &request("OPTIONS", "/k/options", &[], None)).await;
        assert_eq!(status(&options), 405);
        assert_eq!(
            header(&options, "allow").as_deref(),
            Some("GET, HEAD, PUT, DELETE")
        );

        let root = exchange(fixture.addr, &request("GET", "/", &[], None)).await;
        assert_eq!(status(&root), 405);
        assert_eq!(header(&root, "allow").as_deref(), Some("POST"));

        let health = exchange(fixture.addr, &request("POST", "/health", &[], None)).await;
        assert_eq!(status(&health), 405);
        assert_eq!(header(&health, "allow").as_deref(), Some("GET, HEAD"));

        let missing = exchange(fixture.addr, &request("GET", "/no-such-route", &[], None)).await;
        assert_eq!(status(&missing), 404);

        let live = exchange(fixture.addr, &request("GET", "/health", &[], None)).await;
        assert_eq!(status(&live), 200);
        assert_eq!(json_body(&live)["status"], json!("ok"));
    }

    #[tokio::test]
    async fn conditional_get_answers_304_with_validators() {
        let fixture = Fixture::plain().await;
        let put = exchange(
            fixture.addr,
            &request(
                "PUT",
                "/k/cond",
                &[("Content-Type", "application/json")],
                Some(r#"{"value":"v1"}"#),
            ),
        )
        .await;
        assert_eq!(status(&put), 201);
        let etag = header(&put, "etag").expect("etag");
        let modified = header(&put, "last-modified").expect("last-modified");

        let not_modified = exchange(
            fixture.addr,
            &request("GET", "/k/cond", &[("If-None-Match", &etag)], None),
        )
        .await;
        assert_eq!(status(&not_modified), 304);
        assert!(body(&not_modified).is_empty());
        assert_eq!(
            header(&not_modified, "etag").as_deref(),
            Some(etag.as_str())
        );
        assert_eq!(
            header(&not_modified, "cache-control").as_deref(),
            Some("max-age=0")
        );
        assert!(header(&not_modified, "content-length").is_none());

        let date_hit = exchange(
            fixture.addr,
            &request("GET", "/k/cond", &[("If-Modified-Since", &modified)], None),
        )
        .await;
        assert_eq!(status(&date_hit), 304);
        assert_eq!(header(&date_hit, "etag").as_deref(), Some(etag.as_str()));
    }

    #[tokio::test]
    async fn if_none_match_guards_put_and_delete() {
        let fixture = Fixture::plain().await;
        let put = exchange(
            fixture.addr,
            &request(
                "PUT",
                "/k/guard",
                &[("Content-Type", "application/json")],
                Some(r#"{"value":"one"}"#),
            ),
        )
        .await;
        assert_eq!(status(&put), 201);
        let first = header(&put, "etag").expect("first etag");

        let repeat = exchange(
            fixture.addr,
            &request(
                "PUT",
                "/k/guard",
                &[
                    ("Content-Type", "application/json"),
                    ("If-None-Match", &first),
                ],
                Some(r#"{"value":"two"}"#),
            ),
        )
        .await;
        assert_eq!(status(&repeat), 412);

        let wildcard = exchange(
            fixture.addr,
            &request(
                "PUT",
                "/k/guard",
                &[("Content-Type", "application/json"), ("If-None-Match", "*")],
                Some(r#"{"value":"two"}"#),
            ),
        )
        .await;
        assert_eq!(status(&wildcard), 412);

        let update = exchange(
            fixture.addr,
            &request(
                "PUT",
                "/k/guard",
                &[("Content-Type", "application/json"), ("If-Match", &first)],
                Some(r#"{"value":"two"}"#),
            ),
        )
        .await;
        assert_eq!(status(&update), 200);
        let second = header(&update, "etag").expect("second etag");

        let stale = exchange(
            fixture.addr,
            &request(
                "PUT",
                "/k/guard",
                &[("Content-Type", "application/json"), ("If-Match", &first)],
                Some(r#"{"value":"three"}"#),
            ),
        )
        .await;
        assert_eq!(status(&stale), 412);

        let guarded_delete = exchange(
            fixture.addr,
            &request("DELETE", "/k/guard", &[("If-None-Match", &second)], None),
        )
        .await;
        assert_eq!(status(&guarded_delete), 412);

        let delete = exchange(
            fixture.addr,
            &request("DELETE", "/k/guard", &[("If-Match", &second)], None),
        )
        .await;
        assert_eq!(status(&delete), 204);

        let gone = exchange(fixture.addr, &request("GET", "/k/guard", &[], None)).await;
        assert_eq!(status(&gone), 404);
    }

    #[tokio::test]
    async fn auth_runs_before_command_execution() {
        let fixture = Fixture::new(Config {
            token: Some("public".into()),
            admin_token: None,
            rate_limit: 0,
            stale_window: Duration::ZERO,
            max_entries: 1_000,
        })
        .await;
        let command = request(
            "POST",
            "/",
            &[("Content-Type", "application/json")],
            Some(r#"["SET","auth","1"]"#),
        );

        let denied = exchange(fixture.addr, &command).await;
        assert_eq!(status(&denied), 401);
        assert_eq!(
            header(&denied, "www-authenticate").as_deref(),
            Some("Bearer")
        );

        let absent = exchange(
            fixture.addr,
            &request(
                "GET",
                "/k/auth",
                &[("Authorization", "Bearer public")],
                None,
            ),
        )
        .await;
        assert_eq!(status(&absent), 404);

        let wrong = exchange(
            fixture.addr,
            &request(
                "POST",
                "/",
                &[
                    ("Content-Type", "application/json"),
                    ("Authorization", "Bearer nope"),
                ],
                Some(r#"["SET","auth","1"]"#),
            ),
        )
        .await;
        assert_eq!(status(&wrong), 401);

        let allowed = exchange(
            fixture.addr,
            &request(
                "POST",
                "/",
                &[
                    ("Content-Type", "application/json"),
                    ("Authorization", "Bearer public"),
                ],
                Some(r#"["SET","auth","1"]"#),
            ),
        )
        .await;
        assert_eq!(status(&allowed), 200);
        assert_eq!(json_body(&allowed), json!({ "result": "OK" }));

        let stored = exchange(
            fixture.addr,
            &request(
                "GET",
                "/k/auth",
                &[("Authorization", "Bearer public")],
                None,
            ),
        )
        .await;
        assert_eq!(status(&stored), 200);
        assert_eq!(json_body(&stored), json!("1"));
    }

    #[tokio::test]
    async fn oversized_batch_is_rejected_before_any_command_runs() {
        let fixture = Fixture::plain().await;
        let mut commands = Vec::with_capacity(MAX_BATCH_COMMANDS + 1);
        commands.push(json!(["SET", "budget", "1"]));
        for _ in 1..=MAX_BATCH_COMMANDS {
            commands.push(json!(["PING"]));
        }
        let payload = serde_json::to_string(&commands).unwrap();
        let rejected = exchange(
            fixture.addr,
            &request(
                "POST",
                "/",
                &[("Content-Type", "application/json")],
                Some(&payload),
            ),
        )
        .await;
        assert_eq!(status(&rejected), 400);
        assert_eq!(
            json_body(&rejected),
            json!({ "error": "ERR batch too large" })
        );

        let probe = exchange(
            fixture.addr,
            &request(
                "POST",
                "/",
                &[("Content-Type", "application/json")],
                Some(r#"["GET","budget"]"#),
            ),
        )
        .await;
        assert_eq!(status(&probe), 200);
        assert_eq!(json_body(&probe), json!({ "result": null }));
    }

    #[tokio::test]
    async fn chunked_upload_is_decoded_and_stored() {
        let fixture = Fixture::plain().await;
        let body = r#"{"value":"chunked"}"#;
        let split = 7;
        let raw = format!(
        "PUT /k/chunk HTTP/1.1\r\nHost: fixture\r\nConnection: close\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{}\r\n{:x}\r\n{}\r\n0\r\n\r\n",
        split,
        &body[..split],
        body.len() - split,
        &body[split..]
    );
        let put = exchange(fixture.addr, &raw).await;
        assert_eq!(status(&put), 201);
        assert_eq!(json_body(&put), json!({ "ok": true }));

        let get = exchange(fixture.addr, &request("GET", "/k/chunk", &[], None)).await;
        assert_eq!(status(&get), 200);
        assert_eq!(json_body(&get), json!("chunked"));
    }

    #[tokio::test]
    async fn bad_expiry_syntax_rejects_without_writing() {
        let fixture = Fixture::plain().await;
        let bad_ex = exchange(
            fixture.addr,
            &request(
                "POST",
                "/",
                &[("Content-Type", "application/json")],
                Some(r#"["SET","exp","v","EX","nope"]"#),
            ),
        )
        .await;
        assert_eq!(status(&bad_ex), 200);
        assert_eq!(json_body(&bad_ex), json!({ "error": "ERR syntax error" }));

        let absent = exchange(
            fixture.addr,
            &request(
                "POST",
                "/",
                &[("Content-Type", "application/json")],
                Some(r#"["GET","exp"]"#),
            ),
        )
        .await;
        assert_eq!(json_body(&absent), json!({ "result": null }));

        let bad_setex = exchange(
            fixture.addr,
            &request(
                "POST",
                "/",
                &[("Content-Type", "application/json")],
                Some(r#"["SETEX","exp2","nope","v"]"#),
            ),
        )
        .await;
        assert_eq!(
            json_body(&bad_setex),
            json!({ "error": "ERR syntax error" })
        );

        let bad_ttl = exchange(
            fixture.addr,
            &request(
                "PUT",
                "/k/exp3",
                &[("Content-Type", "application/json")],
                Some(r#"{"value":"v","ttl_ms":"nope"}"#),
            ),
        )
        .await;
        assert_eq!(status(&bad_ttl), 400);
        assert_eq!(json_body(&bad_ttl), json!({ "error": "invalid ttl_ms" }));

        let negative = exchange(
            fixture.addr,
            &request(
                "PUT",
                "/k/exp4",
                &[("Content-Type", "application/json")],
                Some(r#"{"value":"v","ttl_ms":-1}"#),
            ),
        )
        .await;
        assert_eq!(status(&negative), 400);
        assert_eq!(json_body(&negative), json!({ "error": "invalid ttl_ms" }));
    }

    #[tokio::test]
    async fn metrics_require_admin_token_when_configured() {
        let fixture = Fixture::new(Config {
            token: Some("public".into()),
            admin_token: Some("admin".into()),
            rate_limit: 0,
            stale_window: Duration::ZERO,
            max_entries: 1_000,
        })
        .await;

        let anonymous = exchange(fixture.addr, &request("GET", "/metrics", &[], None)).await;
        assert_eq!(status(&anonymous), 401);

        let public = exchange(
            fixture.addr,
            &request(
                "GET",
                "/metrics",
                &[("Authorization", "Bearer public")],
                None,
            ),
        )
        .await;
        assert_eq!(status(&public), 401);

        let admin = exchange(
            fixture.addr,
            &request(
                "GET",
                "/metrics",
                &[("Authorization", "Bearer admin")],
                None,
            ),
        )
        .await;
        assert_eq!(status(&admin), 200);
        let payload = json_body(&admin);
        assert!(payload.get("hits").is_some());
        assert!(payload.get("entries").is_some());
        assert!(payload.get("hit_ratio").is_some());

        let admin_alias = exchange(
            fixture.addr,
            &request(
                "GET",
                "/admin/metrics",
                &[("Authorization", "Bearer admin")],
                None,
            ),
        )
        .await;
        assert_eq!(status(&admin_alias), 200);
        assert_eq!(
            header(&admin_alias, "cache-control").as_deref(),
            Some("no-store")
        );

        let health = exchange(
            fixture.addr,
            &request(
                "GET",
                "/health",
                &[("Authorization", "Bearer public")],
                None,
            ),
        )
        .await;
        assert_eq!(status(&health), 200);
    }
}
