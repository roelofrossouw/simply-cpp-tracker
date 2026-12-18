#include <sc/tracker/commands.h>

#include <iostream>

namespace sc::tracker {
    template<typename Work>
    auto redis_commands::use(Work work) -> std::optional<decltype(work(std::declval<const sc::redis::client &>()))> {
        const std::lock_guard lock{mutex_};
        if (!enabled()) return std::nullopt;
        const auto now = std::chrono::steady_clock::now();
        if (!client_ && now < retry_after_) return std::nullopt;
        try {
            if (!client_) {
                client_.emplace(settings_.servers, sc::redis::options{.password = settings_.password, .command_timeout = std::chrono::seconds{2}});
                if (!last_error_.empty()) std::cerr << "Redis for commands: connected again" << std::endl;
                last_error_.clear();
            }
            return work(static_cast<const sc::redis::client &>(*client_));
        } catch (const std::exception &error) {
            client_.reset();
            retry_after_ = now + std::chrono::seconds{30};
            if (last_error_.empty()) std::cerr << "Redis for commands: " << error.what() << " (trying again in 30 s)" << std::endl;
            last_error_ = error.what();
            return std::nullopt;
        }
    }

    std::map<std::string, std::string> redis_commands::waiting(const std::string &imei) {
        const auto key = settings_.prefix + imei;
        return use([&](const sc::redis::client &redis) { return redis.hgetall(key); }).value_or(std::map<std::string, std::string>{});
    }

    void redis_commands::sent(const std::string &imei, const std::string &id) {
        const auto key = settings_.prefix + imei;
        (void) use([&](const sc::redis::client &redis) {
            (void) redis.eval("return redis.call('HDEL', KEYS[1], ARGV[1])", {key}, {id});
            redis.hset(settings_.done, id, "done");
            return 0;
        });
    }

    std::string redis_commands::last_error() const {
        const std::lock_guard lock{mutex_};
        return last_error_;
    }
}
