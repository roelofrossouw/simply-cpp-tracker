#pragma once

#include <sc/net/ip_endpoint.h>
#include <sc/tcp/tcp.h>
#include <sc/tracker/stats.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

// A GPS tracker listener's devices' side: sc::tcp::server on the listening endpoints, each connection
// speaking a brand's protocol (a plug-in: sc::tracker::protocol), what it decodes published (Kafka in
// the service, a function in tests), commands waiting for a device sent to it, and the figures counted.
//
// The brand's protocol reads the bytes (framing and decoding), answers the device (its ack) and says
// what to publish; the listener does the rest: the connections, who is connected, the connect and
// disconnect events, Kafka's counts, the command channel and the figures.
namespace sc::tracker {
    // Who's talking: the device's IMEI (once it said it) and both ends of its connection.
    struct peer {
        std::string imei;
        sc::ip_endpoint server; // the listening port
        sc::ip_endpoint client;
    };

    // The system clock in milliseconds since 1970, for the events' received times.
    std::int64_t now_ms();

    // Publishing: false when the message wasn't taken (counted as kafka_failed).
    using publisher = std::function<bool(const std::string &key, const std::string &value)>;

    class listener;
    struct connection_state;

    // What a session may do with its connection; handed to each call. Only valid during the call.
    class link {
    public:
        // To the device: false once the connection is closed or closing.
        bool send(std::string_view bytes);
        void close();

        // The device said who it is: counted as a connect, the protocol's connect event published
        // (keyed by the IMEI), and the commands waiting for it sent at once. Once per connection.
        void identify(const std::string &imei);
        [[nodiscard]] bool identified() const;

        // A message for Kafka; counted as kafka_sent or kafka_failed.
        void publish(const std::string &key, const std::string &value);

        // Data came from the device: a silent device's probes start over.
        void data();

        [[nodiscard]] const peer &who() const;
        [[nodiscard]] tracker::stats &stats() const;

    private:
        friend class listener;
        link(listener &owner, sc::tcp::connection &connection, connection_state &state)
            : owner_(owner), connection_(connection), state_(state) {
        }

        listener &owner_;
        sc::tcp::connection &connection_;
        connection_state &state_;
    };

    // One connection's protocol state, made by protocol::open() for each connection; only that
    // connection's handlers call it (one at a time).
    class session {
    public:
        virtual ~session() = default;

        // Consumes what it can of input, as sc::tcp::handlers::received does: the bytes used, 0 when
        // it needs more. sc::tcp calls again while input is left and something was used, so one
        // frame a call is enough. It answers the device, identifies it, publishes and closes through to.
        virtual std::size_t received(link &to, std::string_view input) = 0;
    };

    // A tracker brand: its sessions, its figures and its messages.
    class protocol {
    public:
        virtual ~protocol() = default;

        virtual std::unique_ptr<session> open() = 0;

        // The figures, with at least the counters and groups the listener needs (see stats).
        virtual tracker::stats &stats() = 0;

        // The messages published when a device identifies itself and when its connection ends
        // (reason: sc::tcp::close_reason_name(), "peer", "idle" ...).
        virtual std::string connect_event(const peer &who, std::int64_t received_ms) = 0;
        virtual std::string disconnect_event(const peer &who, std::int64_t received_ms, const std::string &reason) = 0;

        // The command channel: the bytes that carry a command's text to a device; nullopt when the
        // brand has none (then no commands or probes are sent).
        virtual std::optional<std::string> command(const std::string &text);
    };

    // Where commands wait for devices (a Redis hash per device: redis_commands), shared by the
    // connections' threads.
    class command_store {
    public:
        virtual ~command_store() = default;

        [[nodiscard]] virtual bool enabled() const = 0;
        // The device's commands, id -> text; empty when none, or when they can't be read now.
        virtual std::map<std::string, std::string> waiting(const std::string &imei) = 0;
        // A command was sent: taken off the device's list and marked done.
        virtual void sent(const std::string &imei, const std::string &id) = 0;
        // How the last call went, for /status: empty when fine.
        [[nodiscard]] virtual std::string last_error() const { return {}; }
    };

    struct listener_settings {
        sc::ip_endpoints endpoints;
        std::chrono::seconds idle_timeout{900};    // a connection that sent nothing this long is closed
        std::size_t threads = 0;                   // 0: one a CPU
        std::size_t max_connections = 50000;
        std::size_t max_input = 8192;              // bytes waiting to be read on a connection; more closes it
        std::chrono::milliseconds tick{5000};      // how often each connection's tick runs (commands, probes, the watchdog's sign of life)
        std::chrono::seconds command_check{300};   // how often a connected device's commands are read again
        std::vector<std::string> probe;            // commands sent, one at random, to a silent device
        std::vector<std::chrono::seconds> probe_after; // after each of these silences
    };

    class listener {
    public:
        // speaks and commands must outlive the listener; commands may be nullptr.
        listener(listener_settings how, protocol &speaks, publisher publish, std::shared_ptr<command_store> commands = nullptr);
        ~listener();

        listener(const listener &) = delete;
        listener &operator=(const listener &) = delete;

        // Serves until stop() (blocking; on a thread of its own). Throws when it can't bind.
        void run();
        void stop();
        bool wait_until_running(std::chrono::milliseconds timeout = std::chrono::seconds{10});

        [[nodiscard]] std::vector<sc::ip_endpoint> listening() const;
        [[nodiscard]] sc::tcp::server_stats server_stats() const;
        // Open connections by listening port (every port, 0 included).
        [[nodiscard]] std::map<int, std::size_t> connections_by_port() const;
        // Connected devices that identified themselves.
        [[nodiscard]] std::size_t devices() const;

        // Every connected device reads its commands again at its next tick; or only this IMEI.
        void rescan();
        void rescan(const std::string &imei);

        [[nodiscard]] tracker::stats &stats() const { return stats_; }
        [[nodiscard]] const std::shared_ptr<command_store> &commands() const { return commands_; }

        // When a connection's tick last ran, for the watchdog: long ago while devices are connected
        // means the devices' side is stuck.
        [[nodiscard]] std::chrono::steady_clock::time_point last_activity() const {
            return std::chrono::steady_clock::time_point{std::chrono::steady_clock::duration{last_activity_.load()}};
        }

    private:
        friend class link;
        void on_connected(sc::tcp::connection &c);
        std::size_t on_received(sc::tcp::connection &c, std::string_view input);
        void on_tick(sc::tcp::connection &c);
        void on_disconnected(sc::tcp::connection &c, sc::tcp::close_reason reason);
        void identify(sc::tcp::connection &c, connection_state &state, const std::string &imei);
        void publish(const std::string &key, const std::string &value);
        void send_commands(sc::tcp::connection &c, connection_state &state);
        bool send_command(sc::tcp::connection &c, const std::string &text);
        [[nodiscard]] bool commands_on() const { return commands_ && commands_->enabled(); }

        listener_settings settings_;
        protocol &protocol_;
        publisher publish_;
        std::shared_ptr<command_store> commands_;
        tracker::stats &stats_;
        windowed &connects_, &disconnects_, &bytes_, &kafka_sent_, &kafka_failed_;
        windowed *commands_sent_;
        grouped &disconnect_reasons_;
        std::atomic<std::uint64_t> generation_{0}; // rescan() for all
        mutable std::mutex wanted_mutex_;
        std::set<std::string> wanted_;             // rescan(imei)
        std::atomic<std::size_t> devices_{0};
        std::atomic<std::chrono::steady_clock::rep> last_activity_{std::chrono::steady_clock::now().time_since_epoch().count()};
        std::unique_ptr<sc::tcp::server> server_;
    };
}
