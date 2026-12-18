#pragma once

#include <nlohmann/json.hpp>

#include <array>
#include <chrono>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

// A listener's figures: counts over the last minute, hour and day, named by the brand's layout, for
// GET /status (JSON), GET /metrics (Prometheus' text format) and the progress line.
namespace sc::tracker {
    // A count over the last minute, hour and day, and since the start: a ring of minute buckets.
    class windowed {
    public:
        using clock = std::chrono::steady_clock;

        void add(std::uint64_t n = 1, clock::time_point now = clock::now());

        struct sums {
            std::uint64_t minute = 0, hour = 0, day = 0, total = 0;
        };

        // This minute so far, the last 60 and 1440 minutes (this one included), and all.
        sums read(clock::time_point now = clock::now());

    private:
        [[nodiscard]] std::size_t slot(std::int64_t minute) const;
        static std::int64_t minute_of(clock::time_point at);
        void advance(std::int64_t minute); // empties the buckets of the minutes that passed

        std::mutex mutex_;
        std::array<std::uint64_t, 1440> buckets_{};
        std::int64_t current_ = -1;
        std::uint64_t total_ = 0;
    };

    // Counts by a key that comes from the devices or the connections (a close reason, a message type).
    class grouped {
    public:
        struct spec {
            std::string name;   // "disconnects_by_reason": the /status key, <prefix>_<name>_total in /metrics
            std::string label;  // "reason": the metric's label
            std::string help;   // the metric's HELP text
            bool minute = true; // /status shows this minute's count too, not only the hour's, day's and total
            std::size_t cap = 0; // at most this many keys, any new one counted as "other"; 0: no cap
        };

        explicit grouped(spec how) : spec_(std::move(how)) {
        }

        void add(const std::string &key, std::uint64_t n = 1);

        [[nodiscard]] const spec &how() const { return spec_; }

        // Each key's sums, in key order.
        std::map<std::string, windowed::sums> read();

    private:
        spec spec_;
        std::mutex mutex_;
        std::map<std::string, windowed> counts_; // a map: an element stays where it is as others are added
    };

    // The figures, in the order the brand gives them. The listener needs the counters connects,
    // disconnects, bytes, kafka_sent, kafka_failed and rejected, the groups disconnects_by_reason
    // (label reason) and rejected_by_problem (label problem), and commands_sent when the brand has a
    // command channel; the brand adds its own (frames, records, messages_by_type ...).
    class stats {
    public:
        struct counter_spec {
            std::string name; // "frames": the /status key, <prefix>_frames_total in /metrics
            std::string help;
        };

        struct layout {
            std::string prefix;                 // "teltonika": the metrics' names start with it
            std::vector<counter_spec> counters; // in /status' and /metrics' order
            std::vector<grouped::spec> groups;  // after the counters, in this order
            bool window_help = true;            // HELP lines for the _last_hour and _last_day gauges too
        };

        explicit stats(layout how);

        stats(const stats &) = delete;
        stats &operator=(const stats &) = delete;

        // A counter or group of the layout; throws std::out_of_range for a name it doesn't have.
        windowed &counter(std::string_view name);
        grouped &group(std::string_view name);
        // Or nullptr.
        windowed *find_counter(std::string_view name);

        // Something not accepted: rejected, and rejected_by_problem by its name.
        void problem(const std::string &name);

        // More for /status and /metrics, after the groups (a brand's own lists and gauges).
        std::function<void(nlohmann::ordered_json &)> extra_json;
        std::function<void(std::string &)> extra_metrics;

        // {"connects": {"minute", "hour", "day", "total"}, ..., "disconnects_by_reason": {"peer": {...}}, ...}
        nlohmann::ordered_json json();
        // Each counter's total (rates come from Prometheus) and the last hour's and day's counts as
        // gauges for tables; each group's totals by its label.
        std::string metrics();

        [[nodiscard]] const std::string &prefix() const { return layout_.prefix; }

    private:
        layout layout_;
        std::deque<windowed> counters_; // a deque: they stay where they are
        std::deque<grouped> groups_;
        windowed *rejected_ = nullptr;
        grouped *problems_ = nullptr;
    };
}
