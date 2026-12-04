use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};

fn addr() -> String {
    std::env::var("WALSY_ADDR").unwrap_or_else(|_| "127.0.0.1:8123".to_owned())
}

fn send(request: &str) -> String {
    let mut stream = TcpStream::connect(addr()).expect("connect");
    stream.write_all(request.as_bytes()).expect("write");
    let _ = stream.shutdown(Shutdown::Write);
    let mut response = String::new();
    stream.read_to_string(&mut response).expect("read");
    response
}

fn status_code(response: &str) -> u16 {
    response
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .unwrap_or(0)
}

fn header_value(response: &str, name: &str) -> String {
    let mut lines = response.split("\r\n");
    lines.next();
    for line in lines {
        if line.is_empty() {
            break;
        }
        if let Some((field, value)) = line.split_once(':') {
            if field.trim().eq_ignore_ascii_case(name) {
                return value.trim().to_owned();
            }
        }
    }
    String::new()
}

fn main() {
    let put = send(
        "PUT /k/lang-rust HTTP/1.1\r\n\
         Host: local\r\n\
         Content-Type: application/json\r\n\
         Content-Length: 16\r\n\
         Connection: close\r\n\r\n\
         {\"value\":\"rust\"}",
    );
    if status_code(&put) / 100 != 2 {
        eprintln!("put failed: {}", status_code(&put));
        std::process::exit(1);
    }

    let get = send("GET /k/lang-rust HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n");
    if status_code(&get) != 200 {
        eprintln!("get failed: {}", status_code(&get));
        std::process::exit(1);
    }
    let etag = header_value(&get, "ETag");
    if etag.is_empty() {
        eprintln!("missing etag");
        std::process::exit(1);
    }

    let cond = send(&format!(
        "GET /k/lang-rust HTTP/1.1\r\nHost: local\r\nIf-None-Match: {}\r\nConnection: close\r\n\r\n",
        etag
    ));
    if status_code(&cond) != 304 {
        eprintln!("conditional get failed: {}", status_code(&cond));
        std::process::exit(1);
    }

    println!("rust ok");
}
