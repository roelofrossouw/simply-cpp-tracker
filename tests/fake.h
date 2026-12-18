#pragma once

// A made-up tracker brand for the tests, a device that speaks it over loopback, and a command store.
//
// The fake protocol is lines ending in '\n':
//   "HELLO <imei>"  the device says who it is: answered "OK\n"
//   "DATA <text>"   published as "data:<imei>:<text>", answered "ACK\n"
//   "WORD <word>"   counted by word (a group with a cap of 2)
//   "BAD"           not read: counted as the problem "bad"
//   "QUIT"          the session closes the connection
// DATA before HELLO is the problem "anonymous" and closes the connection. A command is "CMD <text>\n".
#include <sc/tracker/listener.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <map>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace fake {
    using namespace std::chrono_literals;

    inline sc::tracker::stats::layout layout() {
        return {.prefix = "fake",
                .counters = {{"connects", "Devices that said HELLO"},
                             {"disconnects", "Their connections that ended"},
                             {"lines", "Lines read"},
                             {"bytes", "Bytes read"},
                             {"kafka_sent", "Messages handed to Kafka"},
                             {"kafka_failed", "Messages Kafka refused"},
                             {"commands_sent", "Commands sent"},
                             {"rejected", "Lines not read"}},
                .groups = {{.name = "disconnects_by_reason", .label = "reason", .help = "Connections that ended, by why", .minute = false},
                           {.name = "rejected_by_problem", .label = "problem", .help = "Lines not read, by why", .minute = false},
                           {.name = "words", .label = "word", .help = "WORD lines by word", .cap = 2}}};
    }

    class session : public sc::tracker::session {
    public:
        std::size_t received(sc::tracker::link &to, const std::string_view input) override {
            const auto end = input.find('\n');
            if (end == std::string_view::npos) return 0;
            const auto line = input.substr(0, end);
            to.stats().counter("lines").add();
            if (line.starts_with("HELLO ")) {
                to.send("OK\n");
                to.identify(std::string{line.substr(6)});
            } else if (line.starts_with("DATA ")) {
                if (!to.identified()) {
                    to.stats().problem("anonymous");
                    to.close();
                    return input.size();
                }
                to.data();
                to.publish(to.who().imei, "data:" + to.who().imei + ":" + std::string{line.substr(5)});
                to.send("ACK\n");
            } else if (line.starts_with("WORD ")) {
                to.stats().group("words").add(std::string{line.substr(5)});
            } else if (line == "QUIT") {
                to.close();
            } else {
                to.stats().problem("bad");
            }
            return end + 1;
        }
    };

    class protocol : public sc::tracker::protocol {
    public:
        explicit protocol(const bool commands = true) : commands_(commands) {
        }

        std::unique_ptr<sc::tracker::session> open() override { return std::make_unique<session>(); }
        sc::tracker::stats &stats() override { return stats_; }

        std::string connect_event(const sc::tracker::peer &who, std::int64_t) override {
            return "connect:" + who.imei + ":" + std::to_string(who.server.port);
        }

        std::string disconnect_event(const sc::tracker::peer &who, std::int64_t, const std::string &reason) override {
            return "disconnect:" + who.imei + ":" + reason;
        }

        std::optional<std::string> command(const std::string &text) override {
            if (!commands_) return std::nullopt;
            return "CMD " + text + "\n";
        }

    private:
        bool commands_;
        sc::tracker::stats stats_{layout()};
    };

    // Commands in memory, as the Redis store keeps them.
    class store : public sc::tracker::command_store {
    public:
        [[nodiscard]] bool enabled() const override { return true; }

        std::map<std::string, std::string> waiting(const std::string &imei) override {
            const std::lock_guard lock{mutex_};
            ++reads;
            return commands_[imei];
        }

        void sent(const std::string &imei, const std::string &id) override {
            const std::lock_guard lock{mutex_};
            commands_[imei].erase(id);
            done.push_back(id);
        }

        void put(const std::string &imei, const std::string &id, const std::string &text) {
            const std::lock_guard lock{mutex_};
            commands_[imei][id] = text;
        }

        std::size_t left(const std::string &imei) {
            const std::lock_guard lock{mutex_};
            return commands_[imei].size();
        }

        std::vector<std::string> done_ids() {
            const std::lock_guard lock{mutex_};
            return done;
        }

        std::atomic<int> reads{0};

    private:
        std::mutex mutex_;
        std::map<std::string, std::map<std::string, std::string>> commands_;
        std::vector<std::string> done;
    };

    // What would go to Kafka.
    struct published {
        std::mutex mutex;
        std::vector<std::pair<std::string, std::string>> messages;
        std::atomic<bool> refuse{false};

        bool take(const std::string &key, const std::string &value) {
            if (refuse) return false;
            const std::lock_guard lock{mutex};
            messages.emplace_back(key, value);
            return true;
        }
        std::size_t size() {
            const std::lock_guard lock{mutex};
            return messages.size();
        }
        std::pair<std::string, std::string> at(const std::size_t i) {
            const std::lock_guard lock{mutex};
            return messages.at(i);
        }
        sc::tracker::publisher publisher() {
            return [this](const std::string &key, const std::string &value) { return take(key, value); };
        }
    };

    class client {
    public:
        explicit client(const int port) {
            fd_ = socket(AF_INET, SOCK_STREAM, 0);
            sockaddr_in address{};
            address.sin_family = AF_INET;
            address.sin_port = htons(static_cast<std::uint16_t>(port));
            inet_pton(AF_INET, "127.0.0.1", &address.sin_addr);
            if (connect(fd_, reinterpret_cast<sockaddr *>(&address), sizeof address) != 0) {
                ::close(fd_);
                throw std::runtime_error("connect failed");
            }
        }
        ~client() { close_now(); }
        client(const client &) = delete;
        client &operator=(const client &) = delete;

        void write(const std::string &bytes) const { (void) ::send(fd_, bytes.data(), bytes.size(), 0); }

        std::string read(const std::size_t count, const std::chrono::milliseconds timeout = 3s) const {
            std::string out;
            const auto until = std::chrono::steady_clock::now() + timeout;
            while (out.size() < count) {
                const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(until - std::chrono::steady_clock::now());
                if (left.count() <= 0) break;
                pollfd ready{fd_, POLLIN, 0};
                if (poll(&ready, 1, static_cast<int>(left.count())) <= 0) break;
                char buffer[4096];
                const auto n = ::recv(fd_, buffer, std::min(sizeof buffer, count - out.size()), 0);
                if (n <= 0) break;
                out.append(buffer, static_cast<std::size_t>(n));
            }
            return out;
        }

        // Everything until the other side closes (or the timeout).
        std::string read_all(const std::chrono::milliseconds timeout = 5s) const { return read(1 << 20, timeout); }

        void close_now() {
            if (fd_ >= 0) ::close(fd_);
            fd_ = -1;
        }

    private:
        int fd_ = -1;
    };

    template<typename Predicate>
    bool eventually(Predicate predicate, const std::chrono::milliseconds timeout = 3s) {
        const auto until = std::chrono::steady_clock::now() + timeout;
        while (std::chrono::steady_clock::now() < until) {
            if (predicate()) return true;
            std::this_thread::sleep_for(10ms);
        }
        return predicate();
    }

    inline sc::tracker::listener_settings local(const std::chrono::seconds idle = 60s) {
        sc::tracker::listener_settings how;
        how.endpoints = sc::ip_endpoints{{"127.0.0.1", 0}};
        how.idle_timeout = idle;
        how.threads = 2;
        how.tick = 100ms;
        return how;
    }

    // A port nothing listens on now (bound to 0, then let go).
    inline int free_port() {
        const int fd = socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in address{};
        address.sin_family = AF_INET;
        inet_pton(AF_INET, "127.0.0.1", &address.sin_addr);
        (void) bind(fd, reinterpret_cast<sockaddr *>(&address), sizeof address);
        socklen_t size = sizeof address;
        getsockname(fd, reinterpret_cast<sockaddr *>(&address), &size);
        ::close(fd);
        return ntohs(address.sin_port);
    }

    // Serves on a thread of its own until the end of the scope.
    class running {
    public:
        explicit running(sc::tracker::listener &devices) : devices_(devices), thread_([this] { devices_.run(); }) {
            if (devices_.wait_until_running()) return;
            devices_.stop();
            thread_.join();
            throw std::runtime_error("the listener didn't start");
        }
        ~running() {
            devices_.stop();
            thread_.join();
        }
        [[nodiscard]] int port() const { return devices_.listening().front().port; }

    private:
        sc::tracker::listener &devices_;
        std::thread thread_;
    };
}
