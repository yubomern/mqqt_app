// mqtt_bridge_server.cpp
// Build Linux: g++ mqtt_bridge_server.cpp -std=c++17 -pthread -o mqtt_bridge_server
// Build Windows (MinGW): g++ mqtt_bridge_server.cpp -std=c++17 -lws2_32 -o mqtt_bridge_server.exe
//
// Usage: ./mqtt_bridge_server [listen_port]
// Example: ./mqtt_bridge_server 5000
//
// Behavior:
//  - start minimal MQTT client, connect to broker.emqx.io using configured credentials
//  - subscribe to topic "chat/ayoub_topic", forward incoming MQTT messages to connected TCP clients
//  - accept TCP client connections on local listen_port; each line sent by a TCP client is published to the same MQTT topic

#include <iostream>
#include <string>
#include <vector>
#include <thread>
#include <mutex>
#include <atomic>
#include <condition_variable>
#include <functional>
#include <chrono>
#include <cstring>
#include <set>
#include <sstream>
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
  #include <netdb.h>
  #include <unistd.h>
  #include <arpa/inet.h>
  using SOCKET = int;
  #define INVALID_SOCKET -1
  #define SOCKET_ERROR -1
#endif

// -------------------- cross-platform socket helpers --------------------
static void close_socket(SOCKET s) {
#ifdef _WIN32
    closesocket(s);
#else
    close(s);
#endif
}

static bool send_all(SOCKET sock, const uint8_t* data, size_t size) {
    size_t sent = 0;
    while (sent < size) {
        int n = (int)send(sock, (const char*)(data + sent), (int)(size - sent), 0);
        if (n <= 0) return false;
        sent += (size_t)n;
    }
    return true;
}

static bool recv_exact(SOCKET sock, uint8_t* buf, size_t size) {
    size_t got = 0;
    while (got < size) {
        int n = (int)recv(sock, (char*)(buf + got), (int)(size - got), 0);
        if (n <= 0) return false;
        got += (size_t)n;
    }
    return true;
}

// -------------------- MQTT minimal helpers --------------------
static std::vector<uint8_t> encode_length(int length) {
    std::vector<uint8_t> out;
    do {
        uint8_t d = length % 128;
        length /= 128;
        if (length > 0) d |= 0x80;
        out.push_back(d);
    } while (length > 0);
    return out;
}
static void write_string(std::vector<uint8_t>& dst, const std::string& s) {
    uint16_t len = (uint16_t)s.size();
    dst.push_back((len >> 8) & 0xFF);
    dst.push_back(len & 0xFF);
    dst.insert(dst.end(), s.begin(), s.end());
}

// -------------------- Minimal MQTT client (singleton) --------------------
class MQTTClientBridge {
public:
    using MessageHandler = std::function<void(const std::string&, const std::string&)>;

    static MQTTClientBridge& instance() {
        static MQTTClientBridge inst;
        return inst;
    }

    MQTTClientBridge(const MQTTClientBridge&) = delete;
    MQTTClientBridge& operator=(const MQTTClientBridge&) = delete;

    void configure(const std::string& host, const std::string& port,
                   const std::string& clientId,
                   const std::string& username, const std::string& password,
                   const std::string& subscribe_topic,
                   int keepalive = 60)
    {
        std::lock_guard<std::mutex> lk(conf_mtx_);
        host_ = host; port_ = port; clientId_ = clientId;
        username_ = username; password_ = password;
        sub_topic_ = subscribe_topic;
        keepalive_ = keepalive;
    }

    void set_message_handler(MessageHandler cb) {
        std::lock_guard<std::mutex> lk(cb_mtx_);
        on_message_ = std::move(cb);
    }

    bool start() {
        std::lock_guard<std::mutex> lk(run_mtx_);
        if (running_) return true;
#ifdef _WIN32
        WSADATA wsa; WSAStartup(MAKEWORD(2,2), &wsa);
#endif
        if (!connect_and_handshake()) {
#ifdef _WIN32
            WSACleanup();
#endif
            return false;
        }
        stop_flag_ = false;
        reader_thread_ = std::thread(&MQTTClientBridge::reader_loop, this);
        keepalive_thread_ = std::thread(&MQTTClientBridge::keepalive_loop, this);
        running_ = true;
        return true;
    }

    void stop() {
        {
            std::lock_guard<std::mutex> lk(run_mtx_);
            if (!running_) return;
            stop_flag_ = true;
        }
        stop_cv_.notify_all();
        if (reader_thread_.joinable()) reader_thread_.join();
        if (keepalive_thread_.joinable()) keepalive_thread_.join();
        std::lock_guard<std::mutex> lk(send_mtx_);
        if (sock_ != INVALID_SOCKET) {
            close_socket(sock_);
            sock_ = INVALID_SOCKET;
        }
#ifdef _WIN32
        WSACleanup();
#endif
        running_ = false;
    }

    bool publish(const std::string& topic, const std::string& payload) {
        auto pkt = build_publish(topic, payload);
        return send_packet(pkt);
    }

    bool subscribe(const std::string& topic) {
        uint16_t pktid = next_id();
        auto pkt = build_subscribe(pktid, topic);
        return send_packet(pkt);
    }

    bool is_running() const { return running_; }

private:
    MQTTClientBridge() : sock_(INVALID_SOCKET), running_(false), stop_flag_(false), next_mid_(1) {}
    ~MQTTClientBridge() { stop(); }

    // config
    std::string host_ = "broker.emqx.io";
    std::string port_ = "1883";
    std::string clientId_ = "cpp_bridge_server";
    std::string username_ = "ayoub";
    std::string password_ = "123456";
    std::string sub_topic_ = "chat/ayoub_topic";
    int keepalive_ = 60;

    // networking
    SOCKET sock_;
    std::mutex send_mtx_;
    std::mutex conf_mtx_;
    std::mutex cb_mtx_;
    std::mutex run_mtx_;
    std::atomic<bool> running_;
    std::atomic<bool> stop_flag_;
    std::condition_variable stop_cv_;
    std::thread reader_thread_;
    std::thread keepalive_thread_;
    MessageHandler on_message_;
    uint16_t next_mid_;
    std::mutex mid_mtx_;

    // packet builders
    std::vector<uint8_t> build_connect_packet() {
        std::vector<uint8_t> vh;
        write_string(vh, "MQTT");
        vh.push_back(4); // protocol level
        uint8_t flags = 0x02;
        if (!username_.empty()) flags |= 0x80;
        if (!password_.empty()) flags |= 0x40;
        vh.push_back(flags);
        vh.push_back((keepalive_ >> 8) & 0xFF);
        vh.push_back(keepalive_ & 0xFF);

        std::vector<uint8_t> payload;
        write_string(payload, clientId_);
        if (!username_.empty()) write_string(payload, username_);
        if (!password_.empty()) write_string(payload, password_);

        int rem = (int)(vh.size() + payload.size());
        std::vector<uint8_t> pkt;
        pkt.push_back(0x10);
        auto len = encode_length(rem);
        pkt.insert(pkt.end(), len.begin(), len.end());
        pkt.insert(pkt.end(), vh.begin(), vh.end());
        pkt.insert(pkt.end(), payload.begin(), payload.end());
        return pkt;
    }

    std::vector<uint8_t> build_subscribe(uint16_t pktid, const std::string& topic) {
        std::vector<uint8_t> vh;
        vh.push_back((pktid >> 8) & 0xFF);
        vh.push_back(pktid & 0xFF);
        std::vector<uint8_t> payload;
        write_string(payload, topic);
        payload.push_back(0); // qos 0
        int rem = (int)(vh.size() + payload.size());
        std::vector<uint8_t> pkt;
        pkt.push_back(0x82);
        auto len = encode_length(rem);
        pkt.insert(pkt.end(), len.begin(), len.end());
        pkt.insert(pkt.end(), vh.begin(), vh.end());
        pkt.insert(pkt.end(), payload.begin(), payload.end());
        return pkt;
    }

    std::vector<uint8_t> build_publish(const std::string& topic, const std::string& msg) {
        std::vector<uint8_t> vh;
        write_string(vh, topic);
        std::vector<uint8_t> payload(msg.begin(), msg.end());
        int rem = (int)(vh.size() + payload.size());
        std::vector<uint8_t> pkt;
        pkt.push_back(0x30);
        auto len = encode_length(rem);
        pkt.insert(pkt.end(), len.begin(), len.end());
        pkt.insert(pkt.end(), vh.begin(), vh.end());
        pkt.insert(pkt.end(), payload.begin(), payload.end());
        return pkt;
    }

    std::vector<uint8_t> build_pingreq() {
        return std::vector<uint8_t>{ 0xC0, 0x00 };
    }

    uint16_t next_id() {
        std::lock_guard<std::mutex> lk(mid_mtx_);
        uint16_t id = next_mid_++;
        if (next_mid_ == 0) next_mid_ = 1;
        return id;
    }

    // send with mutex
    bool send_packet(const std::vector<uint8_t>& packet) {
        std::lock_guard<std::mutex> lk(send_mtx_);
        if (sock_ == INVALID_SOCKET) return false;
        return send_all(sock_, packet.data(), packet.size());
    }

    bool connect_and_handshake() {
        addrinfo hints{}; hints.ai_family = AF_INET; hints.ai_socktype = SOCK_STREAM;
        addrinfo* res = nullptr;
        if (getaddrinfo(host_.c_str(), port_.c_str(), &hints, &res) != 0 || res == nullptr) {
            std::cerr << "DNS resolve failed\n";
            return false;
        }
        SOCKET s = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
        if (s == INVALID_SOCKET) { freeaddrinfo(res); std::cerr << "socket() failed\n"; return false; }
        if (connect(s, res->ai_addr, (int)res->ai_addrlen) == SOCKET_ERROR) { freeaddrinfo(res); close_socket(s); std::cerr << "connect() failed\n"; return false; }
        freeaddrinfo(res);
        {
            std::lock_guard<std::mutex> lk(send_mtx_);
            sock_ = s;
        }

        auto connpkt = build_connect_packet();
        if (!send_all(sock_, connpkt.data(), connpkt.size())) { std::cerr << "send CONNECT failed\n"; return false; }

        uint8_t header[4];
        if (!recv_exact(sock_, header, 4)) { std::cerr << "recv CONNACK failed\n"; close_socket(sock_); sock_ = INVALID_SOCKET; return false; }
        if (header[0] != 0x20 || header[1] != 0x02) { std::cerr << "Invalid CONNACK\n"; close_socket(sock_); sock_ = INVALID_SOCKET; return false; }
        if (header[3] != 0x00) { std::cerr << "CONNACK rc != 0\n"; close_socket(sock_); sock_ = INVALID_SOCKET; return false; }
        // subscribe to configured topic
        if (!subscribe(sub_topic_)) { std::cerr << "subscribe failed\n"; /* still continue */ }
        std::cout << "MQTT connected & subscribed to " << sub_topic_ << "\n";
        return true;
    }

    void reader_loop() {
        while (!stop_flag_) {
            // read fixed header (1 byte + remaining length bytes)
            uint8_t b1;
            int r = recv(sock_, (char*)&b1, 1, 0);
            if (r <= 0) { std::cerr << "recv error or closed\n"; break; }
            // read remaining length (multi-byte)
            int remaining = 0;
            int multiplier = 1;
            uint8_t enc;
            do {
                if (recv(sock_, (char*)&enc, 1, 0) <= 0) { std::cerr << "recv error RL\n"; return; }
                remaining += (enc & 0x7F) * multiplier;
                multiplier *= 128;
            } while (enc & 0x80);
            std::vector<uint8_t> payload(remaining);
            if (remaining > 0) {
                if (!recv_exact(sock_, payload.data(), remaining)) { std::cerr << "recv_exact failed\n"; break; }
            }

            uint8_t ptype = (b1 >> 4) & 0x0F;
            if (ptype == 3) { // PUBLISH
                if (payload.size() < 2) continue;
                uint16_t tlen = (uint16_t(payload[0]) << 8) | payload[1];
                if (payload.size() < 2 + tlen) continue;
                std::string topic((char*)&payload[2], tlen);
                size_t idx = 2 + tlen;
                std::string msg;
                if (idx < payload.size()) msg.assign((char*)&payload[idx], payload.size() - idx);
                // dispatch
                {
                    std::lock_guard<std::mutex> lk(cb_mtx_);
                    if (on_message_) on_message_(topic, msg);
                }
            } else if (ptype == 13) {
                // PINGRESP
            } else {
                // ignore others
            }
        }
        stop_flag_ = true;
    }

    void keepalive_loop() {
        using namespace std::chrono;
        auto next = steady_clock::now() + seconds(keepalive_);
        while (!stop_flag_) {
            std::unique_lock<std::mutex> lk(run_mtx_);
            stop_cv_.wait_until(lk, next, [this]() { return stop_flag_.load(); });
            if (stop_flag_) break;
            send_packet(build_pingreq());
            next = steady_clock::now() + seconds(keepalive_);
        }
    }
};

// -------------------- TCP bridge server --------------------
class TCPBridgeServer {
public:
    TCPBridgeServer(int listen_port, const std::string& mqtt_topic) :
        listen_port_(listen_port), mqtt_topic_(mqtt_topic), listener_(INVALID_SOCKET), running_(false) {}

    ~TCPBridgeServer() { stop(); }

    bool start() {
#ifdef _WIN32
        WSADATA w; WSAStartup(MAKEWORD(2,2), &w);
#endif
        addrinfo hints{}; hints.ai_family = AF_INET; hints.ai_socktype = SOCK_STREAM; hints.ai_flags = AI_PASSIVE;
        addrinfo* res = nullptr;
        std::string port = std::to_string(listen_port_);
        if (getaddrinfo(nullptr, port.c_str(), &hints, &res) != 0) { std::cerr << "getaddrinfo listen failed\n"; return false; }
        listener_ = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
        if (listener_ == INVALID_SOCKET) { freeaddrinfo(res); std::cerr << "socket() listen failed\n"; return false; }
        int yes = 1;
        setsockopt(listener_, SOL_SOCKET, SO_REUSEADDR, (const char*)&yes, sizeof(yes));
        if (bind(listener_, res->ai_addr, (int)res->ai_addrlen) == SOCKET_ERROR) { freeaddrinfo(res); close_socket(listener_); listener_ = INVALID_SOCKET; std::cerr << "bind failed\n"; return false; }
        freeaddrinfo(res);
        if (listen(listener_, 10) == SOCKET_ERROR) { std::cerr << "listen failed\n"; return false; }

        running_ = true;
        accept_thread_ = std::thread(&TCPBridgeServer::accept_loop, this);
        // register a callback from MQTT client to forward messages to TCP clients
        MQTTClientBridge::instance().set_message_handler([this](const std::string& topic, const std::string& payload){
            this->forward_to_all_clients(topic, payload);
        });

        // ensure MQTT client started
        if (!MQTTClientBridge::instance().is_running()) {
            if (!MQTTClientBridge::instance().start()) {
                std::cerr << "Failed to start MQTT client\n";
                // still continue: acceptors may still operate but publish will fail
            }
        }
        // subscribe if needed
        MQTTClientBridge::instance().subscribe(mqtt_topic_);

        std::cout << "TCP Bridge server listening on port " << listen_port_ << "\n";
        return true;
    }

    void stop() {
        running_ = false;
        if (listener_ != INVALID_SOCKET) {
            close_socket(listener_);
            listener_ = INVALID_SOCKET;
        }
        if (accept_thread_.joinable()) accept_thread_.join();

        // close all client sockets
        std::lock_guard<std::mutex> lk(clients_mtx_);
        for (SOCKET s : clients_) close_socket(s);
        clients_.clear();
#ifdef _WIN32
        WSACleanup();
#endif
        MQTTClientBridge::instance().stop();
    }

private:
    int listen_port_;
    std::string mqtt_topic_;
    SOCKET listener_;
    std::atomic<bool> running_;
    std::thread accept_thread_;
    std::set<SOCKET> clients_;
    std::mutex clients_mtx_;

    void accept_loop() {
        while (running_) {
            sockaddr_storage addr; socklen_t addrlen = sizeof(addr);
            SOCKET client = accept(listener_, (sockaddr*)&addr, &addrlen);
            if (client == INVALID_SOCKET) {
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
                continue;
            }
            {
                std::lock_guard<std::mutex> lk(clients_mtx_);
                clients_.insert(client);
            }
            std::thread(&TCPBridgeServer::client_handler, this, client).detach();
        }
    }

    void client_handler(SOCKET client) {
        std::cout << "Client connected (fd=" << client << ")\n";
        // read lines from client and publish to MQTT
        std::string buffer;
        char recvbuf[512];
        while (true) {
            int n = (int)recv(client, recvbuf, sizeof(recvbuf), 0);
            if (n <= 0) break;
            buffer.append(recvbuf, recvbuf + n);
            // process lines
            size_t pos;
            while ((pos = buffer.find('\n')) != std::string::npos) {
                std::string line = buffer.substr(0, pos);
                // strip CR
                if (!line.empty() && line.back() == '\r') line.pop_back();
                if (!line.empty()) {
                    // publish to MQTT
                    if (!MQTTClientBridge::instance().publish(mqtt_topic_, line)) {
                        std::cerr << "Publish failed\n";
                    }
                }
                buffer.erase(0, pos + 1);
            }
        }
        std::cout << "Client disconnected (fd=" << client << ")\n";
        {
            std::lock_guard<std::mutex> lk(clients_mtx_);
            clients_.erase(client);
        }
        close_socket(client);
    }

    void forward_to_all_clients(const std::string& topic, const std::string& payload) {
        std::string out = "[" + topic + "] " + payload + "\n";
        std::lock_guard<std::mutex> lk(clients_mtx_);
        for (SOCKET s : clients_) {
            int r = (int)send(s, out.c_str(), (int)out.size(), 0);
            (void)r;
        }
    }
};

// -------------------- main --------------------
int main(int argc, char** argv) {
    int listen_port = 5000;
    if (argc >= 2) listen_port = std::stoi(argv[1]);

    // configure MQTT client singleton
    MQTTClientBridge::instance().configure("broker.emqx.io", "1883",
                                          "cpp_bridge_server_ayoub",
                                          "ayoub", "123456",
                                          "chat/ayoub_topic",
                                          30 /*keepalive*/);

    TCPBridgeServer server(listen_port, "chat/ayoub_topic");
    if (!server.start()) {
        std::cerr << "Failed to start bridge server\n";
        return 1;
    }

    std::cout << "Bridge running. Press Enter to stop.\n";
    std::string dummy;
    std::getline(std::cin, dummy);

    server.stop();
    std::cout << "Bridge stopped. Bye.\n";
    return 0;
}
