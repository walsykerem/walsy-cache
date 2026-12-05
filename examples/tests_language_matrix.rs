#![allow(dead_code)]
// Language matrix: every snippet in `tests/language_clients/` writes a value
// with `PUT /k/<key>`, reads it back, then revalidates with `If-None-Match`
// and expects `304`. The fixture below is a minimal stdlib HTTP/1.1 cache face
// so the suite does not depend on the bench example's command-only server.
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};
use std::thread;
#[cfg(test)]
use std::time::{Duration, Instant};

const SNIPPETS: [(&str, &str); 23] = [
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

type Store = Arc<Mutex<HashMap<String, (Vec<u8>, String)>>>;

fn fnv(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

fn reason(code: u16) -> &'static str {
    match code {
        200 => "OK",
        201 => "Created",
        304 => "Not Modified",
        _ => "Error",
    }
}

fn respond(stream: &mut TcpStream, code: u16, etag: Option<&str>, body: &[u8]) {
    let mut head = format!("HTTP/1.1 {} {}\r\n", code, reason(code));
    if let Some(tag) = etag {
        head.push_str(&format!("ETag: {tag}\r\n"));
    }
    if code != 304 {
        head.push_str("Content-Type: application/json\r\n");
        head.push_str(&format!("Content-Length: {}\r\n", body.len()));
    }
    head.push_str("Connection: close\r\n\r\n");
    let _ = stream.write_all(head.as_bytes());
    if code != 304 {
        let _ = stream.write_all(body);
    }
}

fn handle(store: &Store, stream: &mut TcpStream) {
    let mut raw = Vec::new();
    let mut chunk = [0u8; 4096];
    let head_end = loop {
        match stream.read(&mut chunk) {
            Ok(0) | Err(_) => return,
            Ok(count) => raw.extend_from_slice(&chunk[..count]),
        }
        if let Some(at) = raw.windows(4).position(|window| window == b"\r\n\r\n") {
            break at;
        }
        if raw.len() > 64 * 1024 {
            return;
        }
    };
    let head = String::from_utf8_lossy(&raw[..head_end]).into_owned();
    let mut lines = head.split("\r\n");
    let Some(start) = lines.next() else { return };
    let mut parts = start.split_whitespace();
    let (Some(method), Some(path)) = (parts.next(), parts.next()) else {
        return;
    };
    let mut length = 0usize;
    let mut if_none_match = String::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            if name.trim().eq_ignore_ascii_case("content-length") {
                length = value.trim().parse().unwrap_or(0);
            } else if name.trim().eq_ignore_ascii_case("if-none-match") {
                if_none_match = value.trim().to_owned();
            }
        }
    }
    let body_start = head_end + 4;
    while raw.len() < body_start + length {
        match stream.read(&mut chunk) {
            Ok(0) | Err(_) => return,
            Ok(count) => raw.extend_from_slice(&chunk[..count]),
        }
    }
    let body = raw[body_start..body_start + length].to_vec();

    let Some(key) = path.strip_prefix("/k/") else {
        respond(stream, 404, None, b"{\"error\":\"not found\"}");
        return;
    };
    let key = key.to_owned();
    let mut store = store.lock().unwrap();
    match method {
        "PUT" => {
            let etag = format!("\"{:016x}\"", fnv(&body));
            let created = store.insert(key, (body.clone(), etag.clone())).is_none();
            respond(
                stream,
                if created { 201 } else { 200 },
                Some(&etag),
                b"{\"ok\":true}",
            );
        }
        "GET" => match store.get(&key) {
            Some((value, etag)) => {
                if !if_none_match.is_empty() && if_none_match == *etag {
                    respond(stream, 304, Some(etag), b"");
                } else {
                    respond(stream, 200, Some(etag), value);
                }
            }
            None => respond(stream, 404, None, b"{\"error\":\"not found\"}"),
        },
        _ => {
            respond(stream, 405, None, b"{\"error\":\"method not allowed\"}");
        }
    }
}

fn start_fixture() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind fixture");
    let addr = listener.local_addr().expect("fixture addr").to_string();
    let store: Store = Arc::new(Mutex::new(HashMap::new()));
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let store = Arc::clone(&store);
            thread::spawn(move || handle(&store, &mut stream));
        }
    });
    addr
}

// Resolve on PATH instead of running `--version`: not every toolchain accepts
// that flag (`go` only knows `go version`).
fn tool_exists(tool: &str) -> bool {
    let Some(paths) = std::env::var_os("PATH") else {
        return false;
    };
    std::env::split_paths(&paths).any(|dir| {
        let candidate = dir.join(tool);
        candidate.is_file()
    })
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

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("walsy-language-{name}"));
    let _ = std::fs::create_dir_all(&dir);
    dir
}

fn run_snippet(language: &str, path: &Path) -> std::io::Result<Output> {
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
        "javascript" => Command::new("node").arg(path).output(),
        "typescript" => Command::new("node").arg(path).output(),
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
        "java" => Command::new("java").arg(path).output(),
        "csharp" => Command::new("dotnet").arg("run").arg(path).output(),
        "dotnet_minimal_api" => Command::new("dotnet").arg("run").arg(path).output(),
        "php" => Command::new("php").arg(path).output(),
        "go" => Command::new("go").arg("run").arg(path).output(),
        "ruby" => Command::new("ruby").arg(path).output(),
        "swift" => Command::new("swift").arg(path).output(),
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
        "dart" => Command::new("dart").arg("run").arg(path).output(),
        "elixir" => Command::new("elixir").arg(path).output(),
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
        "r" => Command::new("Rscript").arg(path).output(),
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
        _ => std::io::Result::Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "unknown language",
        )),
    }
}

fn main() {
    // The matrix runs under `cargo test`; building the example alone does nothing.
}

#[test]
fn snippets_declare_conditional_request() {
    for (language, file) in SNIPPETS {
        let path = Path::new("tests/language_clients").join(file);
        assert!(path.exists(), "missing snippet: {}", path.display());
        let source = std::fs::read_to_string(&path).expect("read snippet");
        assert!(
            source.contains("If-None-Match"),
            "{} snippet lacks the conditional header",
            language
        );
        assert!(
            source.contains("304"),
            "{} snippet lacks the 304 expectation",
            language
        );
    }
}

#[test]
fn language_matrix() {
    let addr = start_fixture();
    // Snippets read the endpoint from the environment so no address is baked in.
    std::env::set_var("WALSY_ADDR", &addr);
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if TcpStream::connect(&addr).is_ok() {
            break;
        }
        thread::sleep(Duration::from_millis(100));
    }

    for (language, file) in SNIPPETS {
        if !available(language) {
            eprintln!("skip {} (tool missing)", language);
            continue;
        }
        let path = Path::new("tests/language_clients").join(file);
        let output = run_snippet(language, &path)
            .unwrap_or_else(|error| panic!("{language} could not run: {error}"));
        if !output.status.success() {
            eprintln!("{}", String::from_utf8_lossy(&output.stdout));
            eprintln!("{}", String::from_utf8_lossy(&output.stderr));
            panic!("{language} snippet failed");
        }
        eprintln!("ok {language}");
    }
}
