// CMakeProject1.cpp : définit le point d'entrée de l'application.
//

#include "file_read.h"
#include <iostream>
#include <thread>
#include <mutex>
#include <vector>
#include <cstring>
#include <cstdint>

#if defined(_WIN32)
#include <winsock2.h>
#include <ws2tcpip.h>
#pragma comment(lib,"ws2_32.lib")
#else
#include <arpa/inet.h>
#include <unistd.h>
#include <netdb.h>
#define SOCKET int
#define INVALID_SOCKET -1
#define SOCKET_ERROR   -1
#endif

std::mutex io_mtx;
void close_socket(SOCKET s) {
#if defined(_WIN32)
    closesocket(s);
#else
    close(s);
#endif
}

std::vector<uint8_t> build_connect(const std::string& clientid,
    const std::string& user,
    const std::string& pass) {
    std::vector<uint8_t> pkt;
    auto put16 = [&](uint16_t v) {pkt.push_back(v >> 8); pkt.push_back(v & 0xFF); };
    auto putstr = [&](const std::string& s) { put16(s.size()); pkt.insert(pkt.end(), s.begin(), s.end()); };

    pkt.push_back(0x10);
    size_t lenpos = pkt.size(); pkt.push_back(0);

    putstr("MQTT");
    pkt.push_back(4);
    pkt.push_back(0xC2);
    put16(60);
    putstr(clientid);
    putstr(user);
    putstr(pass);

    pkt[lenpos] = pkt.size() - 2;
    return pkt;
}

std::vector<uint8_t> build_subscribe(const std::string& topic) {
    std::vector<uint8_t> pkt;
    auto put16 = [&](uint16_t v) {pkt.push_back(v >> 8); pkt.push_back(v & 0xFF); };
    pkt.push_back(0x82); // SUBSCRIBE QoS1
    size_t lenpos = pkt.size(); pkt.push_back(0);
    put16(1); // packet ID
    put16(topic.size());
    pkt.insert(pkt.end(), topic.begin(), topic.end());
    pkt.push_back(0); // QoS0
    pkt[lenpos] = pkt.size() - 2;
    return pkt;
}

int main() {
#if defined(_WIN32)
    WSADATA wsa; WSAStartup(MAKEWORD(2, 2), &wsa);
#endif

    FileReader cfg;
    if (!cfg.load("conf.ini")) { std::cerr << "conf.ini not found\n"; return 1; }

    std::string host = cfg.get("reciever", "server");
    std::string port = cfg.get("reciever", "port");
    std::string user = cfg.get("reciever", "username");
    std::string pass = cfg.get("reciever", "password");

    addrinfo hints{}, * res = nullptr;
    hints.ai_family = AF_INET; hints.ai_socktype = SOCK_STREAM;
    int r = getaddrinfo(host.c_str(), port.c_str(), &hints, &res);
    if (r != 0 || !res) { std::cerr << "DNS fail\n"; return 1; }

    SOCKET sock = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
    if (sock == INVALID_SOCKET) { std::cerr << "socket fail\n"; return 1; }

    if (connect(sock, res->ai_addr, res->ai_addrlen) == SOCKET_ERROR) {
        std::cerr << "connect fail\n"; close_socket(sock); return 1;
    }
    freeaddrinfo(res);

    auto conn = build_connect("recvClient", user, pass);
    send(sock, (const char*)conn.data(), conn.size(), 0);

    uint8_t ack[4]; int n = recv(sock, (char*)ack, 4, 0);
    if (n < 4 || ack[0] != 0x20) { std::cerr << "no CONNACK\n"; return 1; }
    {
        std::lock_guard<std::mutex> lk(io_mtx);
        std::cout << "Connected to broker as receiver.\n";
    }

    auto sub = build_subscribe("test/topic");
    send(sock, (const char*)sub.data(), sub.size(), 0);

    // Receiving loop
    uint8_t buf[1024];
    while (true) {
        int n = recv(sock, (char*)buf, sizeof(buf), 0);
        if (n <= 0) { std::cerr << "disconnected\n"; break; }
        if (buf[0] == 0x30) { // PUBLISH
            int idx = 2;
            if (idx + 2 > n) continue;
            int tlen = (buf[idx] << 8) | buf[idx + 1]; idx += 2;
            if (idx + tlen > n) continue;
            std::string topic((char*)&buf[idx], tlen); idx += tlen;
            if (idx >= n) continue;
            std::string msg((char*)&buf[idx], n - idx);
            std::lock_guard<std::mutex> lk(io_mtx);
            std::cout << "[" << topic << "] " << msg << "\n";
        }
    }

    close_socket(sock);
#if defined(_WIN32)
    WSACleanup();
#endif
    return 0;
}

