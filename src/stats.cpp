#include <sc/tracker/stats.h>

#include <algorithm>
#include <stdexcept>

namespace sc::tracker {
    void windowed::add(const std::uint64_t n, const clock::time_point now) {
        const std::lock_guard lock{mutex_};
        advance(minute_of(now));
        buckets_[slot(current_)] += n;
        total_ += n;
    }

    windowed::sums windowed::read(const clock::time_point now) {
        const std::lock_guard lock{mutex_};
        advance(minute_of(now));
        sums out;
        out.total = total_;
        for (std::int64_t back = 0; back < static_cast<std::int64_t>(buckets_.size()); ++back) {
            const auto value = buckets_[slot(current_ - back)];
            if (back < 1) out.minute += value;
            if (back < 60) out.hour += value;
            out.day += value;
        }
        return out;
    }

    std::size_t windowed::slot(const std::int64_t minute) const {
        const auto n = static_cast<std::int64_t>(buckets_.size());
        return static_cast<std::size_t>(((minute % n) + n) % n);
    }

    std::int64_t windowed::minute_of(const clock::time_point at) {
        return std::chrono::duration_cast<std::chrono::minutes>(at.time_since_epoch()).count();
    }

    void windowed::advance(const std::int64_t minute) {
        if (current_ < 0) {
            current_ = minute;
            return;
        }
        const auto steps = std::min<std::int64_t>(minute - current_, static_cast<std::int64_t>(buckets_.size()));
        for (std::int64_t i = 1; i <= steps; ++i)
            buckets_[slot(current_ + i)] = 0;
        if (minute > current_) current_ = minute;
    }

    void grouped::add(const std::string &key, const std::uint64_t n) {
        windowed *counter;
        {
            const std::lock_guard lock{mutex_};
            if (spec_.cap > 0 && counts_.size() >= spec_.cap && !counts_.contains(key)) counter = &counts_["other"];
            else counter = &counts_[key];
        }
        counter->add(n);
    }

    std::map<std::string, windowed::sums> grouped::read() {
        const std::lock_guard lock{mutex_};
        std::map<std::string, windowed::sums> out;
        for (auto &[key, counter]: counts_) out.emplace(key, counter.read());
        return out;
    }

    stats::stats(layout how) : layout_(std::move(how)) {
        for (std::size_t i = 0; i < layout_.counters.size(); ++i) counters_.emplace_back();
        for (const auto &spec: layout_.groups) groups_.emplace_back(spec);
        rejected_ = find_counter("rejected");
        for (auto &g: groups_)
            if (g.how().name == "rejected_by_problem") problems_ = &g;
    }

    windowed *stats::find_counter(const std::string_view name) {
        for (std::size_t i = 0; i < layout_.counters.size(); ++i)
            if (layout_.counters[i].name == name) return &counters_[i];
        return nullptr;
    }

    windowed &stats::counter(const std::string_view name) {
        if (auto *found = find_counter(name)) return *found;
        throw std::out_of_range("sc::tracker::stats: no counter " + std::string{name});
    }

    grouped &stats::group(const std::string_view name) {
        for (auto &g: groups_)
            if (g.how().name == name) return g;
        throw std::out_of_range("sc::tracker::stats: no group " + std::string{name});
    }

    void stats::problem(const std::string &name) {
        if (rejected_) rejected_->add();
        if (problems_) problems_->add(name);
    }

    nlohmann::ordered_json stats::json() {
        nlohmann::ordered_json out;
        for (std::size_t i = 0; i < layout_.counters.size(); ++i) {
            const auto sums = counters_[i].read();
            out[layout_.counters[i].name] = {{"minute", sums.minute}, {"hour", sums.hour}, {"day", sums.day}, {"total", sums.total}};
        }
        for (auto &g: groups_) {
            for (const auto &[key, sums]: g.read()) {
                if (g.how().minute)
                    out[g.how().name][key] = {{"minute", sums.minute}, {"hour", sums.hour}, {"day", sums.day}, {"total", sums.total}};
                else
                    out[g.how().name][key] = {{"hour", sums.hour}, {"day", sums.day}, {"total", sums.total}};
            }
        }
        if (extra_json) extra_json(out);
        return out;
    }

    std::string stats::metrics() {
        std::string out;
        const auto &p = layout_.prefix;
        for (std::size_t i = 0; i < layout_.counters.size(); ++i) {
            const auto &[name, help] = layout_.counters[i];
            const auto sums = counters_[i].read();
            out += "# HELP " + p + "_" + name + "_total " + help + "\n# TYPE " + p + "_" + name + "_total counter\n";
            out += p + "_" + name + "_total " + std::to_string(sums.total) + "\n";
            if (layout_.window_help) out += "# HELP " + p + "_" + name + "_last_hour " + help + ", the last hour\n";
            out += "# TYPE " + p + "_" + name + "_last_hour gauge\n" + p + "_" + name + "_last_hour " + std::to_string(sums.hour) + "\n";
            if (layout_.window_help) out += "# HELP " + p + "_" + name + "_last_day " + help + ", the last day\n";
            out += "# TYPE " + p + "_" + name + "_last_day gauge\n" + p + "_" + name + "_last_day " + std::to_string(sums.day) + "\n";
        }
        for (auto &g: groups_) {
            const auto &how = g.how();
            out += "# HELP " + p + "_" + how.name + "_total " + how.help + "\n# TYPE " + p + "_" + how.name + "_total counter\n";
            for (const auto &[key, sums]: g.read())
                out += p + "_" + how.name + "_total{" + how.label + "=\"" + key + "\"} " + std::to_string(sums.total) + "\n";
        }
        if (extra_metrics) extra_metrics(out);
        return out;
    }
}
