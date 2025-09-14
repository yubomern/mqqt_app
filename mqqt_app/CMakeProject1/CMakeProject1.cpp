// CMakeProject1.cpp : définit le point d'entrée de l'application.
//

#include "CMakeProject1.h"

// mqtt_client_raw.cpp
// Minimal MQTT 3.1.1 client using only C++ standard + sockets
// Cross-platform (Linux/Windows).
// Build Linux: g++ mqtt_client_raw.cpp -std=c++17 -o mqtt_client_raw
// Build Win:   g++ mqtt_client_raw.cpp -lws2_32 -std=c++17 -o mqtt_client_raw.exe

#include <iostream>
#include <string>
#include <vector>
#include <thread>
#include <chrono>
#include <cstring>

#ifdef _WIN32
#define _WIN32_WINNT 0x0601
#include <winsock2.h>
#include <ws2tcpip.h>
#pragma comment(lib, "ws2_32.lib")
using socklen_t = int;
#else
#include <sys/types.h>
#include <sys/socket.h>
#include <netdb.h>
#include <unistd.h>
#define INVALID_SOCKET -1
#define SOCKET_ERROR -1
using SOCKET = int;
#endif

void close_socket(SOCKET s) {
#ifdef _WIN32
    closesocket(s);
#else
    close(s);
#endif
}

// Encode "Remaining Length" field in MQTT packet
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

// Helper: write UTF-8 string (2-byte length prefix)
void write_string(std::vector<uint8_t>& buf, const std::string& s) {
    buf.push_back((s.size() >> 8) & 0xFF);
    buf.push_back(s.size() & 0xFF);
    buf.insert(buf.end(), s.begin(), s.end());
}

// Build CONNECT packet
std::vector<uint8_t> build_connect(const std::string& client_id,
    const std::string& user,
    const std::string& pass) {
    std::vector<uint8_t> var_header;
    write_string(var_header, "MQTT");   // Protocol Name
    var_header.push_back(4);            // Protocol Level (4 = MQTT 3.1.1)

    uint8_t connect_flags = 0x02; // Clean Session
    if (!user.empty()) connect_flags |= 0x80;
    if (!pass.empty()) connect_flags |= 0x40;
    var_header.push_back(connect_flags);

    var_header.push_back(0); // Keep Alive MSB
    var_header.push_back(60); // Keep Alive LSB (60 sec)

    std::vector<uint8_t> payload;
    write_string(payload, client_id);
    if (!user.empty()) write_string(payload, user);
    if (!pass.empty()) write_string(payload, pass);

    int remaining_len = var_header.size() + payload.size();
    std::vector<uint8_t> packet;
    packet.push_back(0x10); // CONNECT
    auto len_bytes = encode_length(remaining_len);
    packet.insert(packet.end(), len_bytes.begin(), len_bytes.end());
    packet.insert(packet.end(), var_header.begin(), var_header.end());
    packet.insert(packet.end(), payload.begin(), payload.end());

    return packet;
}

// Build SUBSCRIBE packet
std::vector<uint8_t> build_subscribe(uint16_t pkt_id, const std::string& topic, int qos = 0) {
    std::vector<uint8_t> payload;
    write_string(payload, topic);
    payload.push_back(qos);

    std::vector<uint8_t> var_header;
    var_header.push_back(pkt_id >> 8);
    var_header.push_back(pkt_id & 0xFF);

    int remaining_len = var_header.size() + payload.size();
    std::vector<uint8_t> packet;
    packet.push_back(0x82); // SUBSCRIBE
    auto len_bytes = encode_length(remaining_len);
    packet.insert(packet.end(), len_bytes.begin(), len_bytes.end());
    packet.insert(packet.end(), var_header.begin(), var_header.end());
    packet.insert(packet.end(), payload.begin(), payload.end());
    return packet;
}

// Build PUBLISH packet
std::vector<uint8_t> build_publish(const std::string& topic, const std::string& msg) {
    std::vector<uint8_t> var_header;
    write_string(var_header, topic);

    std::vector<uint8_t> payload(msg.begin(), msg.end());

    int remaining_len = var_header.size() + payload.size();
    std::vector<uint8_t> packet;
    packet.push_back(0x30); // PUBLISH QoS0
    auto len_bytes = encode_length(remaining_len);
    packet.insert(packet.end(), len_bytes.begin(), len_bytes.end());
    packet.insert(packet.end(), var_header.begin(), var_header.end());
    packet.insert(packet.end(), payload.begin(), payload.end());
    return packet;
}

int main() {
#ifdef _WIN32
    WSADATA wsa;
    WSAStartup(MAKEWORD(2, 2), &wsa);
#endif

    const char* host = "broker.emqx.io";
    const char* port = "1883";
    const std::string client_id = "cpp_raw_client";
    const std::string username = "ayoub";
    const std::string password = "123456";
    const std::string topic = "chat/ayoub_topic";

    // Resolve host
    addrinfo hints{}, * res;
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    if (getaddrinfo(host, port, &hints, &res) != 0) {
        std::cerr << "DNS resolve failed\n";
        return 1;
    }

    SOCKET sock = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
    if (sock == INVALID_SOCKET) {
        std::cerr << "Socket creation failed\n";
        return 1;
    }
    if (connect(sock, res->ai_addr, res->ai_addrlen) == SOCKET_ERROR) {
        std::cerr << "Connect failed\n";
        return 1;
    }
    freeaddrinfo(res);

    std::cout << "Connected to broker\n";

    // Send CONNECT
    auto connect_pkt = build_connect(client_id, username, password);
    send(sock, (char*)connect_pkt.data(), connect_pkt.size(), 0);

    // Read CONNACK
    uint8_t buf[4];
    recv(sock, (char*)buf, sizeof(buf), 0);
    if (buf[0] == 0x20 && buf[1] == 0x02 && buf[3] == 0x00) {
        std::cout << "MQTT CONNECTED successfully!\n";
    }
    else {
        std::cerr << "MQTT CONNECT failed\n";
        return 1;
    }

    // Subscribe
    auto sub_pkt = build_subscribe(1, topic);
    send(sock, (char*)sub_pkt.data(), sub_pkt.size(), 0);
    std::cout << "Subscribed to topic: " << topic << "\n";

    // Launch receive thread
    std::thread recv_thread([&]() {
        uint8_t buffer[1024];
        while (true) {
            int n = recv(sock, (char*)buffer, sizeof(buffer), 0);
            if (n <= 0) break;

            uint8_t packet_type = buffer[0] >> 4;
            if (packet_type == 3) { // PUBLISH
                int len = buffer[1];
                int idx = 2;
                int tlen = (buffer[idx] << 8) | buffer[idx + 1];
                idx += 2;
                std::string rtopic((char*)&buffer[idx], tlen);
                idx += tlen;
                std::string rmsg((char*)&buffer[idx], n - idx);
                std::cout << "[MSG][" << rtopic << "] " << rmsg << "\n";
            }
        }
        });

    // Publish loop
    std::string line;
    std::cout << "Type messages (Ctrl+D/Ctrl+Z to quit):\n";
    while (std::getline(std::cin, line)) {
        auto pub_pkt = build_publish(topic, line);
        send(sock, (char*)pub_pkt.data(), pub_pkt.size(), 0);
    }

    close_socket(sock);
    recv_thread.join();

#ifdef _WIN32
    WSACleanup();
#endif
    return 0;
}

