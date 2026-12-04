#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>

static std::string addr() {
    const char *value = std::getenv("WALSY_ADDR");
    return value ? value : "127.0.0.1:8123";
}

static std::string send_raw(const std::string &request) {
    std::string target = addr();
    std::size_t split = target.find(':');
    std::string host = target.substr(0, split);
    int num = std::stoi(target.substr(split + 1));
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) {
        std::perror("socket");
        std::exit(1);
    }
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(num);
    inet_pton(AF_INET, host.c_str(), &address.sin_addr);
    if (connect(sock, reinterpret_cast<sockaddr *>(&address), sizeof(address)) < 0) {
        std::perror("connect");
        std::exit(1);
    }
    send(sock, request.c_str(), request.size(), 0);
    shutdown(sock, SHUT_WR);
    char buffer[4096];
    std::string response;
    ssize_t count;
    while ((count = recv(sock, buffer, sizeof(buffer), 0)) > 0) {
        response.append(buffer, count);
    }
    close(sock);
    return response;
}

static int status_code(const std::string &response) {
    std::size_t end = response.find(' ');
    std::size_t next = response.find(' ', end + 1);
    return std::stoi(response.substr(end + 1, next - end - 1));
}

static std::string header_value(const std::string &response, const std::string &name) {
    std::string needle = "\r\n" + name + ":";
    std::size_t pos = response.find(needle);
    if (pos == std::string::npos) return "";
    pos += needle.size();
    std::size_t end = response.find("\r\n", pos);
    std::string value = response.substr(pos, end - pos);
    while (!value.empty() && (value[0] == ' ' || value[0] == '\t')) value.erase(value.begin());
    return value;
}

int main() {
    std::string put_request =
        "PUT /k/lang-cpp HTTP/1.1\r\n"
        "Host: local\r\n"
        "Content-Type: application/json\r\n"
        "Content-Length: 15\r\n"
        "Connection: close\r\n\r\n"
        "{\"value\":\"cpp\"}";
    std::string put_response = send_raw(put_request);
    if (status_code(put_response) / 100 != 2) {
        std::fprintf(stderr, "put failed: %d\n", status_code(put_response));
        return 1;
    }

    std::string get_request =
        "GET /k/lang-cpp HTTP/1.1\r\n"
        "Host: local\r\n"
        "Connection: close\r\n\r\n";
    std::string get_response = send_raw(get_request);
    if (status_code(get_response) != 200) {
        std::fprintf(stderr, "get failed: %d\n", status_code(get_response));
        return 1;
    }
    std::string etag = header_value(get_response, "ETag");
    if (etag.empty()) {
        std::fputs("missing etag\n", stderr);
        return 1;
    }

    std::string cond_request =
        "GET /k/lang-cpp HTTP/1.1\r\n"
        "Host: local\r\n"
        "If-None-Match: " + etag + "\r\n"
        "Connection: close\r\n\r\n";
    std::string cond_response = send_raw(cond_request);
    if (status_code(cond_response) != 304) {
        std::fprintf(stderr, "conditional get failed: %d\n", status_code(cond_response));
        return 1;
    }

    std::puts("cpp ok");
    return 0;
}
