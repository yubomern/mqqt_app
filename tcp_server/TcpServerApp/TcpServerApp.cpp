// mqtt_sender.cpp
// Build: g++ mqtt_sender.cpp -std=c++17 -o mqtt_sender
// Win:   g++ mqtt_sender.cpp -std=c++17 -lws2_32 -o mqtt_sender.exe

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

void close_socket(SOCKET s) {
#ifdef _WIN32
    closesocket(s);
#else
    close(s);
#endif
}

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
std::vector<uint8_t> build_connect(const std::string& client_id,
    const std::string& user,
    const std::string& pass) {
    std::vector<uint8_t> var_header;
    write_string(var_header, "MQTT");
    var_header.push_back(4);
    uint8_t flags = 0x02; // clean session
    if (!user.empty()) flags |= 0x80;
    if (!pass.empty()) flags |= 0x40;
    var_header.push_back(flags);
    var_header.push_back(0); var_header.push_back(60); // keepalive

    std::vector<uint8_t> payload;
    write_string(payload, client_id);
    if (!user.empty()) write_string(payload, user);
    if (!pass.empty()) write_string(payload, pass);

    int rem_len = var_header.size() + payload.size();
    std::vector<uint8_t> pkt{ 0x10 };
    auto len = encode_length(rem_len);
    pkt.insert(pkt.end(), len.begin(), len.end());
    pkt.insert(pkt.end(), var_header.begin(), var_header.end());
    pkt.insert(pkt.end(), payload.begin(), payload.end());
    return pkt;
}
std::vector<uint8_t> build_publish(const std::string& topic, const std::string& msg) {
    std::vector<uint8_t> var_header;
    write_string(var_header, topic);
    std::vector<uint8_t> payload(msg.begin(), msg.end());
    int rem_len = var_header.size() + payload.size();
    std::vector<uint8_t> pkt{ 0x30 };
    auto len = encode_length(rem_len);
    pkt.insert(pkt.end(), len.begin(), len.end());
    pkt.insert(pkt.end(), var_header.begin(), var_header.end());
    pkt.insert(pkt.end(), payload.begin(), payload.end());
    return pkt;
}

int main() {
#ifdef _WIN32
    WSADATA wsa; WSAStartup(MAKEWORD(2, 2), &wsa);
#endif
    const char* host = "broker.emqx.io"; const char* port = "1883";
    const std::string client_id = "cpp_sender"; const std::string user = "ayoub", pass = "123456";
    const std::string topic = "chat/ayoub_topic";

    addrinfo hints{}, * res;
    hints.ai_family = AF_INET; hints.ai_socktype = SOCK_STREAM;
    getaddrinfo(host, port, &hints, &res);
    SOCKET sock = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
    connect(sock, res->ai_addr, res->ai_addrlen);
    freeaddrinfo(res);

    auto conn = build_connect(client_id, user, pass);
    send(sock, (char*)conn.data(), conn.size(), 0);
    uint8_t ack[4]; recv(sock, (char*)ack, 4, 0);

    std::cout << "Connected as sender. Type messages:\n";
    std::string line;
    while (std::getline(std::cin, line)) {
        auto pub = build_publish(topic, line);
        send(sock, (char*)pub.data(), pub.size(), 0);
    }
    close_socket(sock);
#ifdef _WIN32
    WSACleanup();
#endif
}
