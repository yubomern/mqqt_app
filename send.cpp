// TcpServerApp.cpp : définit le point d'entrée de l'application.
//

#include "TcpServerApp.h"
// tcp_chat_server.cpp
// Build: Linux: g++ tcp_chat_server.cpp -pthread -std=c++17 -o tcp_chat_server
//        Windows (MSVC): cl /EHsc tcp_chat_server.cpp ws2_32.lib
#include <iostream>
#include <string>
#include <thread>
#include <vector>
#include <mutex>
#include <algorithm>

#ifdef _WIN32
#define _WIN32_WINNT 0x0601
#include <winsock2.h>
#include <ws2tcpip.h>
#pragma comment(lib, "ws2_32.lib")
using socklen_t = int;
#else
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>
#define INVALID_SOCKET -1
#define SOCKET_ERROR -1
using SOCKET = int;
#endif

std::vector<SOCKET> clients;
std::mutex clients_mtx;

void close_socket(SOCKET s) {
#ifdef _WIN32
    closesocket(s);
#else
    close(s);
#endif
}

void broadcast(const std::string& msg, SOCKET except) {
    std::lock_guard<std::mutex> lock(clients_mtx);
    for (SOCKET c : clients) {
        if (c == except) continue;
        send(c, msg.c_str(), (int)msg.size(), 0);
    }
}

void client_thread(SOCKET clientSock) {
    char buf[1024];
    while (true) {
        int n = recv(clientSock, buf, sizeof(buf) - 1, 0);
        if (n <= 0) break;
        buf[n] = 0;
        std::string msg = std::string(buf, n);
        // echo to others
        broadcast(msg, clientSock);
    }
    // remove client
    {
        std::lock_guard<std::mutex> lock(clients_mtx);
        clients.erase(std::remove(clients.begin(), clients.end(), clientSock), clients.end());
    }
    close_socket(clientSock);
    std::cout << "Client disconnected\n";
}

int main(int argc, char** argv) {
    const char* bind_ip = "0.0.0.0";
    uint16_t port = 5000;
    if (argc >= 2) port = (uint16_t)std::stoi(argv[1]);

#ifdef _WIN32
    WSADATA wsa;
    if (WSAStartup(MAKEWORD(2, 2), &wsa) != 0) {
        std::cerr << "WSAStartup failed\n"; return 1;
    }
#endif

    SOCKET listenfd = socket(AF_INET, SOCK_STREAM, 0);
    if (listenfd == INVALID_SOCKET) {
        std::cerr << "socket() failed\n"; return 1;
    }

    int opt = 1;
#ifdef _WIN32
    setsockopt(listenfd, SOL_SOCKET, SO_REUSEADDR, (const char*)&opt, sizeof(opt));
#else
    setsockopt(listenfd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
#endif

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = inet_addr(bind_ip);
    addr.sin_port = htons(port);

    if (bind(listenfd, (sockaddr*)&addr, sizeof(addr)) == SOCKET_ERROR) {
        std::cerr << "bind() failed\n"; return 1;
    }
    if (listen(listenfd, SOMAXCONN) == SOCKET_ERROR) {
        std::cerr << "listen() failed\n"; return 1;
    }

    std::cout << "Chat server listening on port " << port << "\n";

    while (true) {
        sockaddr_in client_addr;
        socklen_t clilen = sizeof(client_addr);
        SOCKET client = accept(listenfd, (sockaddr*)&client_addr, &clilen);
        if (client == INVALID_SOCKET) continue;
        {
            std::lock_guard<std::mutex> lock(clients_mtx);
            clients.push_back(client);
        }
        std::cout << "Client connected: " << inet_ntoa(client_addr.sin_addr) << ":" << ntohs(client_addr.sin_port) << "\n";
        std::thread t(client_thread, client);
        t.detach();
    }

#ifdef _WIN32
    WSACleanup();
#endif
    return 0;
}

