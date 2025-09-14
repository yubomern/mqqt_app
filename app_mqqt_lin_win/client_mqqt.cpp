// mqtt_receiver.cpp
// Build: g++ mqtt_receiver.cpp -std=c++17 -o mqtt_receiver
// Win:   g++ mqtt_receiver.cpp -std=c++17 -lws2_32 -o mqtt_receiver.exe

#include <iostream>
#include <string>
#include <vector>
#include <cstring>

#ifdef _WIN32
#define _WIN32_WINNT 0x0601
#include <winsock2.h>
#include <ws2tcpip.h>
#pragma comment(lib, "ws2_32.lib")
#else
#include <sys/types.h>
#include <sys/socket.h>
#include <netdb.h>
#include <unistd.h>
using SOCKET = int;
#define INVALID_SOCKET -1
#define SOCKET_ERROR -1
#endif

// -------------------- Cross-platform socket close --------------------
void close_socket(SOCKET s) {
#ifdef _WIN32
    closesocket(s);
#else
    close(s);
#endif
}

// -------------------- MQTT helper functions --------------------
std::vector<uint8_t> encode_length(int len) {
    std::vector<uint8_t> out;
    do {
        uint8_t byte = len % 128;
        len /= 128;
        if (len > 0) byte |= 128;
        out.push_back(byte);
    } while (len > 0);
    return out;
}

void write_string(std::vector<uint8_t>& buf, const std::string& s) {
    buf.push_back((s.size() >> 8) & 0xFF);
    buf.push_back(s.size() & 0xFF);
    buf.insert(buf.end(), s.begin(), s.end());
}

std::vector<uint8_t> build_connect(const std::string& cid,
    const std::string& u,
    const std::string& p) {
    std::vector<uint8_t> vh;
    write_string(vh, "MQTT");      // Protocol Name
    vh.push_back(4);               // Protocol Level 4 (MQTT 3.1.1)
    uint8_t flags = 0x02;          // Clean session
    if (!u.empty()) flags |= 0x80; // Username flag
    if (!p.empty()) flags |= 0x40; // Password flag
    vh.push_back(flags);
    vh.push_back(0); vh.push_back(60); // KeepAlive = 60s

    std::vector<uint8_t> pl;
    write_string(pl, cid);
    if (!u.empty()) write_string(pl, u);
    if (!p.empty()) write_string(pl, p);

    int rl = vh.size() + pl.size();
    std::vector<uint8_t> pkt{ 0x10 }; // CONNECT packet
    auto len = encode_length(rl);
    pkt.insert(pkt.end(), len.begin(), len.end());
    pkt.insert(pkt.end(), vh.begin(), vh.end());
    pkt.insert(pkt.end(), pl.begin(), pl.end());
    return pkt;
}

std::vector<uint8_t> build_subscribe(uint16_t id, const std::string& t) {
    std::vector<uint8_t> vh{ (uint8_t)(id >> 8), (uint8_t)(id & 0xFF) };
    std::vector<uint8_t> pl;
    write_string(pl, t);
    pl.push_back(0); // QoS 0

    int rl = vh.size() + pl.size();
    std::vector<uint8_t> pkt{ 0x82 }; // SUBSCRIBE packet
    auto len = encode_length(rl);
    pkt.insert(pkt.end(), len.begin(), len.end());
    pkt.insert(pkt.end(), vh.begin(), vh.end());
    pkt.insert(pkt.end(), pl.begin(), pl.end());
    return pkt;
}

// -------------------- Main --------------------
int main() {
#ifdef _WIN32
    WSADATA wsa; WSAStartup(MAKEWORD(2, 2), &wsa);
#endif

    const char* host = "broker.emqx.io";
    const char* port = "1883";
    std::string cid = "cpp_receiver";
    std::string user = "ayoub";
    std::string pass = "123456";
    std::string topic = "chat/ayoub_topic";

    // Resolve broker
    addrinfo hints{}, * res;
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    getaddrinfo(host, port, &hints, &res);

    SOCKET sock = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
    connect(sock, res->ai_addr, res->ai_addrlen);
    freeaddrinfo(res);

    // CONNECT
    auto conn = build_connect(cid, user, pass);
    send(sock, (char*)conn.data(), conn.size(), 0);
    uint8_t ack[4]; recv(sock, (char*)ack, 4, 0);

    // SUBSCRIBE
    auto sub = build_subscribe(1, topic);
    send(sock, (char*)sub.data(), sub.size(), 0);

    std::cout << "Receiver subscribed to " << topic << ". Waiting for messages...\n";

    uint8_t buf[1024];
    while (true) {
        int n = recv(sock, (char*)buf, sizeof(buf), 0);
        if (n <= 0) break;

        uint8_t type = buf[0] >> 4;
        if (type == 3) { // PUBLISH
            int idx = 2; // after fixed header (no multi-byte handling for simplicity)
            int tlen = (buf[idx] << 8) | buf[idx + 1];
            idx += 2;
            std::string rtopic((char*)&buf[idx], tlen);
            idx += tlen;
            std::string rmsg((char*)&buf[idx], n - idx);
            std::cout << "[MSG][" << rtopic << "] " << rmsg << "\n";
        }
    }

    close_socket(sock);
#ifdef _WIN32
    WSACleanup();
#endif
}
