// The figures: counts over windows, groups with and without a cap, the JSON and the Prometheus text
// in the layout's order and shape, and the brand's additions.
#include <sc/tracker/stats.h>

#include "sc_test.h"

using namespace std::chrono_literals;
using std::string;

int main() {
    SECTION("Counts over windows: the minute, the hour and the day");
    {
        sc::tracker::windowed w;
        const auto start = std::chrono::steady_clock::time_point{std::chrono::hours{100}};
        w.add(5, start);
        w.add(3, start + 30min);
        w.add(2, start + 23h);
        const auto now = w.read(start + 23h);
        CHECK_EQ(now.minute, std::uint64_t{2});
        CHECK_EQ(now.hour, std::uint64_t{2});
        CHECK_EQ(now.day, std::uint64_t{10});
        CHECK_EQ(now.total, std::uint64_t{10});
        const auto later = w.read(start + 25h); // the first two have left the day
        CHECK_EQ(later.day, std::uint64_t{2});
        CHECK_EQ(later.total, std::uint64_t{10});
    }

    SECTION("A group with a cap: new keys past it are counted as other");
    {
        sc::tracker::grouped g{{.name = "types", .label = "type", .help = "h", .cap = 2}};
        g.add("A");
        g.add("B", 2);
        g.add("C");
        g.add("A");
        g.add("D");
        const auto sums = g.read();
        CHECK_EQ(sums.size(), std::size_t{3});
        CHECK_EQ(sums.at("A").total, std::uint64_t{2});
        CHECK_EQ(sums.at("B").total, std::uint64_t{2});
        CHECK_EQ(sums.at("other").total, std::uint64_t{2});
    }

    SECTION("JSON and Prometheus text in the layout's order and shape");
    {
        sc::tracker::stats s{{.prefix = "brand",
                              .counters = {{"frames", "Frames read"}, {"rejected", "Not read"}},
                              .groups = {{.name = "rejected_by_problem", .label = "problem", .help = "Not read, by why", .minute = false},
                                         {.name = "by_type", .label = "type", .help = "By type"}},
                              .window_help = false}};
        s.counter("frames").add(3);
        s.problem("bad_crc");
        s.group("by_type").add("GTFRI");
        const auto figures = s.json();
        CHECK_EQ(figures.begin().key(), string{"frames"});
        CHECK_EQ(figures["frames"]["total"].get<int>(), 3);
        CHECK_EQ(figures["rejected"]["total"].get<int>(), 1);
        CHECK_EQ(figures["rejected_by_problem"]["bad_crc"].dump(), string{R"({"hour":1,"day":1,"total":1})"});
        CHECK_EQ(figures["by_type"]["GTFRI"].dump(), string{R"({"minute":1,"hour":1,"day":1,"total":1})"});

        const auto text = s.metrics();
        CHECK(text.starts_with("# HELP brand_frames_total Frames read\n# TYPE brand_frames_total counter\nbrand_frames_total 3\n"
                               "# TYPE brand_frames_last_hour gauge\nbrand_frames_last_hour 3\n"
                               "# TYPE brand_frames_last_day gauge\nbrand_frames_last_day 3\n"));
        CHECK(text.find("# HELP brand_rejected_by_problem_total Not read, by why\n# TYPE brand_rejected_by_problem_total counter\n"
                        "brand_rejected_by_problem_total{problem=\"bad_crc\"} 1\n") != string::npos);
        CHECK(text.find("brand_by_type_total{type=\"GTFRI\"} 1\n") != string::npos);
        CHECK(text.find("# HELP brand_frames_last_hour") == string::npos); // window_help off
    }

    SECTION("window_help: the gauges get HELP lines too");
    {
        sc::tracker::stats s{{.prefix = "q", .counters = {{"messages", "Messages read"}}}};
        const auto text = s.metrics();
        CHECK(text.find("# HELP q_messages_last_hour Messages read, the last hour\n") != string::npos);
        CHECK(text.find("# HELP q_messages_last_day Messages read, the last day\n") != string::npos);
    }

    SECTION("The brand's additions come after the groups");
    {
        sc::tracker::stats s{{.prefix = "b", .counters = {{"frames", "F"}}, .groups = {{.name = "g", .label = "l", .help = "G"}}}};
        s.extra_json = [](nlohmann::ordered_json &out) { out["unhandled"] = nlohmann::ordered_json::array(); };
        s.extra_metrics = [](std::string &out) { out += "b_unhandled 0\n"; };
        s.group("g").add("x");
        const auto figures = s.json();
        CHECK_EQ((--figures.end()).key(), string{"unhandled"});
        CHECK(s.metrics().ends_with("b_g_total{l=\"x\"} 1\nb_unhandled 0\n"));
    }

    SECTION("Names it doesn't have");
    {
        sc::tracker::stats s{{.prefix = "b", .counters = {{"frames", "F"}}}};
        CHECK_THROWS_AS(s.counter("records"), std::out_of_range);
        CHECK_THROWS_AS(s.group("g"), std::out_of_range);
        CHECK(s.find_counter("records") == nullptr);
        s.problem("x"); // no rejected counter or group: nothing to count
        CHECK_EQ(s.json().size(), std::size_t{1});
    }

    TEST_SUMMARY();
}
