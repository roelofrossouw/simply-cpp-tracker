#pragma once

#include <sc/redis/redis.h>
#include <sc/tracker/listener.h>

#include <chrono>
#include <map>
#include <mutex>
#include <optional>
#include <string>

// The commands waiting for devices: a hash per device, <prefix><imei> (id -> command text), in Redis,
// where the service that sends commands from the database puts them. They wait there, for a device
// that's offline or on the other listener, and survive restarts. Once sent, a command is taken off
// its hash and its id set in the done hash, for that service to follow up.
//
// Shared by the connections' threads: one Redis client, made when first needed and, after a failure,
// again at most every 30 s (so an outage costs a skipped read, not a wait on each device).
namespace sc::tracker {
    struct redis_settings {
        std::string servers;  // one server or Cluster seed nodes, ';'-separated; empty: no commands
        std::string password;
        std::string prefix;   // a device's commands are the hash <prefix><imei>: "tlc:"
        std::string done;     // the hash a sent command's id is set in: "tlc:done"
    };

    class redis_commands : public command_store {
    public:
        explicit redis_commands(redis_settings how) : settings_(std::move(how)) {
        }

        [[nodiscard]] bool enabled() const override { return !settings_.servers.empty(); }
        std::map<std::string, std::string> waiting(const std::string &imei) override;
        void sent(const std::string &imei, const std::string &id) override;
        [[nodiscard]] std::string last_error() const override;

    private:
        template<typename Work>
        auto use(Work work) -> std::optional<decltype(work(std::declval<const sc::redis::client &>()))>;

        redis_settings settings_;
        mutable std::mutex mutex_;
        std::optional<sc::redis::client> client_;
        std::chrono::steady_clock::time_point retry_after_{};
        std::string last_error_;
    };
}
