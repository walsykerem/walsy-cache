import Foundation

let addr = ProcessInfo.processInfo.environment["WALSY_ADDR"] ?? "127.0.0.1:8123"
let base = "http://\(addr)/k/lang-swift"

let session: URLSession = {
    let config = URLSessionConfiguration.ephemeral
    config.requestCachePolicy = .reloadIgnoringLocalCacheData
    config.urlCache = nil
    return URLSession(configuration: config)
}()

func send(method: String, body: String? = nil, headers: [String: String] = [:]) -> (Int, [String: String], String) {
    var request = URLRequest(url: URL(string: base)!)
    request.httpMethod = method
    request.cachePolicy = .reloadIgnoringLocalCacheData
    for (name, value) in headers { request.setValue(value, forHTTPHeaderField: name) }
    if let body = body { request.httpBody = body.data(using: .utf8) }
    let semaphore = DispatchSemaphore(value: 0)
    var result = (0, [String: String](), "")
    let task = session.dataTask(with: request) { data, response, _ in
        if let http = response as? HTTPURLResponse {
            var parsed: [String: String] = [:]
            for (key, value) in http.allHeaderFields {
                if let name = key as? String, let text = value as? String {
                    parsed[name.lowercased()] = text
                }
            }
            result = (http.statusCode, parsed, String(data: data ?? Data(), encoding: .utf8) ?? "")
        }
        semaphore.signal()
    }
    task.resume()
    semaphore.wait()
    return result
}

let put = send(method: "PUT", body: "{\"value\":\"swift\"}", headers: ["Content-Type": "application/json"])
if put.0 / 100 != 2 { fatalError("put failed: \(put.0)") }

let got = send(method: "GET")
if got.0 != 200 { fatalError("get failed: \(got.0)") }
guard let etag = got.1["etag"], !etag.isEmpty else { fatalError("missing etag") }

let cond = send(method: "GET", headers: ["If-None-Match": etag])
if cond.0 != 304 { fatalError("conditional get failed: \(cond.0)") }

print("swift ok")
