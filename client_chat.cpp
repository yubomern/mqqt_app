// CMakeProject1.cpp : définit le point d'entrée de l'application.
//

#include "CMakeProject1.h"

// tcp_chat_client.cpp
// Build: Linux: g++ tcp_chat_client.cpp -pthread -std=c++17 -o tcp_chat_client
//        Windows (MSVC): cl /EHsc tcp_chat_client.cpp ws2_32.lib
#include <iostream>
#include <string>
#include <thread>

#ifdef _WIN32
#define _WIN32_WINNT 0x0601
#include <winsock2.h>
#include <ws2tcpip.h>
#pragma comment(lib, "ws2_32.lib")
using socklen_t = int;
#else
#include <sys/types.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <unistd.h>
using SOCKET = int;
#define INVALID_SOCKET -1
#endif

void receive_loop(SOCKET s) {
    char buf[1024];
    while (true) {
        int n = recv(s, buf, sizeof(buf) - 1, 0);
        if (n <= 0) break;
        buf[n] = 0;
        std::cout << "[remote] " << buf;
        std::cout.flush();
    }
    std::cout << "Disconnected from server\n";
}

int main(int argc, char** argv) {
    const char* server_ip = "127.0.0.1";
    uint16_t port = 5000;
    if (argc >= 2) server_ip = argv[1];
    if (argc >= 3) port = (uint16_t)std::stoi(argv[2]);

#ifdef _WIN32
    WSADATA wsa;
    if (WSAStartup(MAKEWORD(2, 2), &wsa) != 0) { std::cerr << "WSAStartup failed\n"; return 1; }
#endif

    SOCKET sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock == INVALID_SOCKET) { std::cerr << "socket failed\n"; return 1; }

    sockaddr_in srv{};
    srv.sin_family = AF_INET;
    srv.sin_port = htons(port);
    srv.sin_addr.s_addr = inet_addr(server_ip);

    if (connect(sock, (sockaddr*)&srv, sizeof(srv)) < 0) {
        std::cerr << "connect failed\n"; return 1;
    }
    std::cout << "Connected to " << server_ip << ":" << port << "\n";

    std::thread recv_t(receive_loop, sock);
    // send loop
    std::string line;
    while (std::getline(std::cin, line)) {
        line += "\n";
        send(sock, line.c_str(), (int)line.size(), 0);
    }

#ifdef _WIN32
    closesocket(sock);
    WSACleanup();
#else
    close(sock);
#endif
    if (recv_t.joinable()) recv_t.join();
    return 0;
}

