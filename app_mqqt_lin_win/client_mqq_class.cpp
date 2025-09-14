// mqtt_client.cpp
// Single-file OOP thread-safe MQTT client (minimal MQTT 3.1.1, QoS0)
// Build (Linux): g++ mqtt_client.cpp -std=c++17 -pthread -o mqtt_client
// Build (Windows MinGW): g++ mqtt_client.cpp -std=c++17 -lws2_32 -o mqtt_client.exe
//
// Example usage is at the bottom in main().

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
#include <cstdint>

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

// -------------------- Utility: cross-platform socket close --------------------
static void close_socket(SOCKET s) {
#ifdef _WIN32
    closesocket(s);
#else
    close(s);
#endif
}

// -------------------- MQTT encoding helpers --------------------
static std::vector<uint8_t> encode_length(int length) {
    std::vector<uint8_t> out;
    do {
        uint8_t digit = length % 128;
        length /= 128;
        if (length > 0) digit |= 0x80;
        out.push_back(digit);
    } while (length > 0);
    return out;
}

static int decode_length_from_stream(const std::vector<uint8_t>& buf, size_t& idx, int& out_len) {
    // decode remaining length from buffer starting at idx
    int multiplier = 1;
    out_len = 0;
    int count = 0;
    while (idx < buf.size()) {
        uint8_t encoded = buf[idx++];
        out_len += (encoded & 0x7F) * multiplier;
        multiplier *= 128;
        count++;
        if ((encoded & 0x80) == 0) break;
        if (count > 4) return -1; // malformed
    }
    return 0;
}

static void write_string(std::vector<uint8_t>& dst, const std::string& s) {
    uint16_t len = (uint16_t)s.size();
    dst.push_back((len >> 8) & 0xFF);
    dst.push_back(len & 0xFF);
    dst.insert(dst.end(), s.begin(), s.end());
}

// -------------------- Network helpers --------------------
static bool send_all(SOCKET sock, const uint8_t* data, size_t size) {
    size_t sent = 0;
    while (sent < size) {
        int n = (int)send(sock, (const char*)(data + sent), (int)(size - sent), 0);
        if (n <= 0) return false;
        sent += (size_t)n;
    }
    return true;
}

static bool recv_exact(SOCKET sock, uint8_t* buf, size_t size, int timeout_seconds = 0) {
    size_t got = 0;
    while (got < size) {
        int n = (int)recv(sock, (char*)(buf + got), (int)(size - got), 0);
        if (n <= 0) return false;
        got += (size_t)n;
    }
    return true;
}

// -------------------- MQTTClient singleton --------------------
class MQTTClient {
public:
    using MessageHandler = std::function<void(const std::string& topic, const std::string& payload)>;

    // Get singleton instance
    static MQTTClient& instance() {
        static MQTTClient inst;
        return inst;
    }

    // Non-copyable
    MQTTClient(const MQTTClient&) = delete;
    MQTTClient& operator=(const MQTTClient&) = delete;

    // Configure connection parameters (call before start)
    void configure(const std::string& host, const std::string& port,
                   const std::string& clientId,
                   const std::string& username = "", const std::string& password = "",
                   int keepAliveSec = 60)
    {
        std::lock_guard<std::mutex> lk(conf_mtx);
        host_ = host; port_ = port;
        client_id_ = clientId;
        username_ = username; password_ = password;
        keep_alive_ = keepAliveSec;
    }

    // Set message callback
    void set_message_handler(MessageHandler h) {
        std::lock_guard<std::mutex> lk(cb_mtx);
        on_message_ = std::move(h);
    }

    // Start client (connects and launches threads)
    bool start() {
        std::lock_guard<std::mutex> lk(lifecycle_mtx);
        if (running_) return true;
#ifdef _WIN32
        WSADATA wsa; WSAStartup(MAKEWORD(2,2), &wsa);
#endif
        if (!connect_socket()) {
#ifdef _WIN32
            WSACleanup();
#endif
            return false;
        }
        stop_flag_ = false;
        running_ = true;
        reader_thread_ = std::thread(&MQTTClient::reader_loop, this);
        keepalive_thread_ = std::thread(&MQTTClient::keepalive_loop, this);
        return true;
    }

    // Stop client
    void stop() {
        {
            std::lock_guard<std::mutex> lk(lifecycle_mtx);
            if (!running_) return;
            stop_flag_ = true;
        }
        stop_cv_.notify_all();
        if (reader_thread_.joinable()) reader_thread_.join();
        if (keepalive_thread_.joinable()) keepalive_thread_.join();
        {
            std::lock_guard<std::mutex> lk(send_mtx_);
            if (sock_ != INVALID_SOCKET) {
                close_socket(sock_);
                sock_ = INVALID_SOCKET;
            }
        }
#ifdef _WIN32
        WSACleanup();
#endif
        running_ = false;
    }

    // Subscribe to a topic (QoS0)
    bool subscribe(const std::string& topic) {
        std::vector<uint8_t> pkt = build_subscribe(next_packet_id_(), topic);
        return send_packet(pkt);
    }

    // Publish (QoS0)
    bool publish(const std::string& topic, const std::string& payload) {
        std::vector<uint8_t> pkt = build_publish(topic, payload);
        return send_packet(pkt);
    }

    // Check whether connected
    bool is_running() const { return running_; }

private:
    MQTTClient() :
        sock_(INVALID_SOCKET),
        running_(false),
        stop_flag_(false),
        next_mid_(1) {}

    ~MQTTClient() { stop(); }

    // -------------------- Private members --------------------
    std::string host_ = "broker.emqx.io";
    std::string port_ = "1883";
    std::string client_id_ = "cpp_mqtt_singleton";
    std::string username_;
    std::string password_;
    int keep_alive_ = 60;

    SOCKET sock_ = INVALID_SOCKET;
    std::mutex send_mtx_;
    std::mutex conf_mtx;
    std::mutex cb_mtx;
    std::mutex lifecycle_mtx;
    std::atomic<bool> running_;
    std::atomic<bool> stop_flag_;
    std::condition_variable stop_cv_;
    std::thread reader_thread_;
    std::thread keepalive_thread_;
    MessageHandler on_message_;
    uint16_t next_mid_;
    std::mutex mid_mtx_;

    // -------------------- Packet builders --------------------
    std::vector<uint8_t> build_connect_packet() {
        std::vector<uint8_t> var_header;
        write_string(var_header, "MQTT");
        var_header.push_back(4); // protocol level 4
        uint8_t flags = 0x02; // clean session
        if (!username_.empty()) flags |= 0x80;
        if (!password_.empty()) flags |= 0x40;
        var_header.push_back(flags);
        var_header.push_back((keep_alive_ >> 8) & 0xFF);
        var_header.push_back(keep_alive_ & 0xFF);

        std::vector<uint8_t> payload;
        write_string(payload, client_id_);
        if (!username_.empty()) write_string(payload, username_);
        if (!password_.empty()) write_string(payload, password_);

        int rem = (int)(var_header.size() + payload.size());
        std::vector<uint8_t> pkt;
        pkt.push_back(0x10); // CONNECT
        auto len = encode_length(rem);
        pkt.insert(pkt.end(), len.begin(), len.end());
        pkt.insert(pkt.end(), var_header.begin(), var_header.end());
        pkt.insert(pkt.end(), payload.begin(), payload.end());
        return pkt;
    }

    std::vector<uint8_t> build_subscribe(uint16_t packet_id, const std::string& topic) {
        std::vector<uint8_t> vh;
        vh.push_back((packet_id >> 8) & 0xFF);
        vh.push_back(packet_id & 0xFF);
        std::vector<uint8_t> payload;
        write_string(payload, topic);
        payload.push_back(0); // QoS 0
        int rem = (int)(vh.size() + payload.size());
        std::vector<uint8_t> pkt;
        pkt.push_back(0x82); // SUBSCRIBE (0010) with reserved bits for packet type (0x8 << 4 | 0x2)
        auto len = encode_length(rem);
        pkt.insert(pkt.end(), len.begin(), len.end());
        pkt.insert(pkt.end(), vh.begin(), vh.end());
        pkt.insert(pkt.end(), payload.begin(), payload.end());
        return pkt;
    }

    std::vector<uint8_t> build_publish(const std::string& topic, const std::string& payload) {
        std::vector<uint8_t> vh;
        write_string(vh, topic);
        // QoS 0 -> no Packet Identifier
        std::vector<uint8_t> pl(payload.begin(), payload.end());
        int rem = (int)(vh.size() + pl.size());
        std::vector<uint8_t> pkt;
        pkt.push_back(0x30); // PUBLISH, QoS0
        auto len = encode_length(rem);
        pkt.insert(pkt.end(), len.begin(), len.end());
        pkt.insert(pkt.end(), vh.begin(), vh.end());
        pkt.insert(pkt.end(), pl.begin(), pl.end());
        return pkt;
    }

    std::vector<uint8_t> build_pingreq() {
        return std::vector<uint8_t>{ 0xC0, 0x00 }; // PINGREQ
    }

    // -------------------- Packet send/receive --------------------
    bool send_packet(const std::vector<uint8_t>& packet) {
        std::lock_guard<std::mutex> lk(send_mtx_);
        if (sock_ == INVALID_SOCKET) return false;
        return send_all(sock_, packet.data(), packet.size());
    }

    // Connect socket + send CONNECT and expect CONNACK
    bool connect_socket() {
        // Resolve
        addrinfo hints{}, *res = nullptr;
        hints.ai_family = AF_INET;
        hints.ai_socktype = SOCK_STREAM;
        int rc = getaddrinfo(host_.c_str(), port_.c_str(), &hints, &res);
        if (rc != 0 || res == nullptr) {
            std::cerr << "DNS resolve failed: " << rc << "\n";
            return false;
        }
        SOCKET s = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
        if (s == INVALID_SOCKET) {
            freeaddrinfo(res);
            std::cerr << "socket() failed\n";
            return false;
        }
        if (connect(s, res->ai_addr, (int)res->ai_addrlen) == SOCKET_ERROR) {
            freeaddrinfo(res);
            close_socket(s);
            std::cerr << "connect() failed\n";
            return false;
        }
        freeaddrinfo(res);
        {
            std::lock_guard<std::mutex> lk(send_mtx_);
            sock_ = s;
        }

        // Send CONNECT
        auto conn_pkt = build_connect_packet();
        if (!send_all(sock_, conn_pkt.data(), conn_pkt.size())) {
            std::cerr << "Failed to send CONNECT\n";
            close_socket(sock_);
            sock_ = INVALID_SOCKET;
            return false;
        }

        // Receive CONNACK (2+ bytes). We'll read first 4 bytes (fixed header + two bytes remain) to be safe.
        uint8_t header[4];
        if (!recv_exact(sock_, header, 4)) {
            std::cerr << "Failed to receive CONNACK\n";
            close_socket(sock_);
            sock_ = INVALID_SOCKET;
            return false;
        }
        // Validate CONNACK: header[0] == 0x20, header[1] == 0x02, header[3] == 0x00 (return code 0)
        if (header[0] != 0x20 || header[1] != 0x02) {
            std::cerr << "Invalid CONNACK\n";
            close_socket(sock_);
            sock_ = INVALID_SOCKET;
            return false;
        }
        uint8_t return_code = header[3];
        if (return_code != 0x00) {
            std::cerr << "CONNACK return code != 0 (code=" << int(return_code) << ")\n";
            close_socket(sock_);
            sock_ = INVALID_SOCKET;
            return false;
        }
        std::cout << "Connected to MQTT broker successfully.\n";
        return true;
    }

    // Reader loop: receives packets and handles PUBLISH/PINGRESP
    void reader_loop() {
        std::vector<uint8_t> buffer(4096);
        while (!stop_flag_) {
            // Read fixed header first (at least 2 bytes: type + one remaining-length byte)
            uint8_t hdr[2];
            int n = recv(sock_, (char*)hdr, 2, 0);
            if (n <= 0) {
                std::cerr << "Socket closed or recv error in reader.\n";
                break;
            }
            uint8_t byte1 = hdr[0];
            // decode remaining length (may be multi-byte)
            int remaining = 0;
            int multiplier = 1;
            int idx = 1;
            uint8_t encoded = hdr[1];
            remaining += (encoded & 0x7F);
            while (encoded & 0x80) {
                // need to read another byte
                int r = recv(sock_, (char*)&encoded, 1, 0);
                if (r <= 0) { std::cerr << "recv error decoding remaining length\n"; return; }
                remaining += (encoded & 0x7F) * multiplier * 128;
                multiplier *= 128;
            }
            // now read remaining bytes
            std::vector<uint8_t> payload(remaining);
            if (remaining > 0) {
                if (!recv_exact(sock_, payload.data(), remaining)) {
                    std::cerr << "recv_exact failed for remaining payload\n";
                    break;
                }
            }

            uint8_t pkt_type = (byte1 >> 4) & 0x0F;
            if (pkt_type == 3) { // PUBLISH
                // parse topic length
                if (remaining < 2) continue;
                uint16_t topic_len = (uint16_t(payload[0]) << 8) | payload[1];
                if (remaining < 2 + topic_len) continue;
                std::string topic((char*)&payload[2], topic_len);
                size_t msg_idx = 2 + topic_len;
                std::string msg;
                if (msg_idx < payload.size()) {
                    msg.assign((char*)&payload[msg_idx], payload.size() - msg_idx);
                } else {
                    msg.clear();
                }
                // call handler (thread-safe)
                {
                    std::lock_guard<std::mutex> lk(cb_mtx);
                    if (on_message_) on_message_(topic, msg);
                }
            } else if (pkt_type == 13) { // PINGRESP
                // ignore (we may log)
                // std::cout << "PINGRESP received\n";
            } else if (pkt_type == 9) { // SUBACK
                // can parse if needed
                // std::cout << "SUBACK received\n";
            } else {
                // unhandled packet type - ignore or log
                // std::cout << "Received packet type: " << int(pkt_type) << " length: " << remaining << "\n";
            }
        }
        // If we exit reader loop, ensure we mark running false
        stop_flag_ = true;
    }

    // Keep-alive: send PINGREQ if no traffic (simple periodic ping)
    void keepalive_loop() {
        using namespace std::chrono;
        auto next = steady_clock::now() + seconds(keep_alive_);
        while (!stop_flag_) {
            std::unique_lock<std::mutex> lk(lifecycle_mtx);
            stop_cv_.wait_until(lk, next, [this]() { return stop_flag_.load(); });
            if (stop_flag_) break;
            // send PINGREQ
            auto pkt = build_pingreq();
            send_packet(pkt);
            // schedule next
            next = steady_clock::now() + seconds(keep_alive_);
        }
    }

    uint16_t next_packet_id_() {
        std::lock_guard<std::mutex> lk(mid_mtx_);
        uint16_t id = next_mid_++;
        if (next_mid_ == 0) next_mid_ = 1;
        return id;
    }
};

// -------------------- Example usage in main --------------------
int main() {
    auto& client = MQTTClient::instance();
    client.configure("broker.emqx.io", "1883", "cpp_mqtt_singleton_ayoub", "ayoub", "123456", 30);

    client.set_message_handler([](const std::string& topic, const std::string& payload){
        std::cout << "[INCOMING][" << topic << "] " << payload << "\n";
    });

    if (!client.start()) {
        std::cerr << "Failed to start MQTT client\n";
        return 1;
    }

    // Subscribe to a topic
    const std::string topic = "chat/ayoub_topic";
    if (!client.subscribe(topic)) {
        std::cerr << "Failed to subscribe\n";
    } else {
        std::cout << "Subscribed to: " << topic << "\n";
    }

    // Example interactive loop: publish messages entered by the user
    std::cout << "Type messages to publish to topic '" << topic << "'. Ctrl+D (Unix) or Ctrl+Z (Windows) to quit.\n";
    std::string line;
    while (std::getline(std::cin, line)) {
        if (!client.publish(topic, line)) {
            std::cerr << "Publish failed (connection?)\n";
            break;
        }
    }

    // Clean shutdown
    client.stop();
    std::cout << "Client stopped. Bye.\n";
    return 0;
}
