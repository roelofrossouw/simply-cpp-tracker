// The listener with real sockets on loopback, a made-up protocol (fake.h) and a publisher that keeps
// what would go to Kafka: identify, publish, the connect and disconnect events, who's connected,
// commands from a store at connect and on rescans, probes to a silent device, the idle timeout, a
// refused publish, a brand without a command channel, and the figures as JSON and Prometheus text.
#include "fake.h"
#include "sc_test.h"

using namespace std::chrono_literals;
using std::string;

int main() {
    const string imei = "135790246811220";

    SECTION("HELLO, DATA and the hang-up: connect, data and disconnect published, keyed by the IMEI");
    {
        fake::protocol brand;
        fake::published out;
        sc::tracker::listener devices{fake::local(), brand, out.publisher()};
        const fake::running serving{devices};
        {
            const fake::client device{serving.port()};
            device.write("HELLO " + imei + "\nDATA one\n");
            CHECK_EQ(device.read(7), string{"OK\nACK\n"});
            device.write("DATA t");
            device.write("wo\n"); // a line in two pieces
            CHECK_EQ(device.read(4), string{"ACK\n"});
            CHECK(fake::eventually([&] { return out.size() == 3; }));
            CHECK_EQ(devices.devices(), std::size_t{1});
            const std::size_t on_port = devices.connections_by_port().at(serving.port()); // a copy: CHECK_EQ keeps a reference
            CHECK_EQ(on_port, std::size_t{1});
        }
        CHECK(fake::eventually([&] { return out.size() == 4; }));
        for (std::size_t i = 0; i < out.size(); ++i) CHECK_EQ(out.at(i).first, imei);
        CHECK_EQ(out.at(0).second, "connect:" + imei + ":" + std::to_string(serving.port()));
        CHECK_EQ(out.at(1).second, "data:" + imei + ":one");
        CHECK_EQ(out.at(2).second, "data:" + imei + ":two");
        CHECK_EQ(out.at(3).second, "disconnect:" + imei + ":peer");
        CHECK(fake::eventually([&] { return devices.devices() == 0; }));

        auto &stats = devices.stats();
        CHECK_EQ(stats.counter("connects").read().total, std::uint64_t{1});
        CHECK_EQ(stats.counter("disconnects").read().total, std::uint64_t{1});
        CHECK_EQ(stats.counter("lines").read().total, std::uint64_t{3});
        CHECK_EQ(stats.counter("kafka_sent").read().total, std::uint64_t{4});
        const auto bytes = ("HELLO " + imei + "\nDATA one\nDATA two\n").size();
        CHECK_EQ(stats.counter("bytes").read().total, static_cast<std::uint64_t>(bytes));
        const auto figures = stats.json();
        CHECK_EQ(figures["disconnects_by_reason"]["peer"]["total"].get<int>(), 1);
        CHECK(!figures["disconnects_by_reason"]["peer"].contains("minute")); // the group's layout
        CHECK(stats.metrics().find("fake_disconnects_by_reason_total{reason=\"peer\"} 1\n") != string::npos);
    }

    SECTION("A connection that never identified itself: no events, its close still counted");
    {
        fake::protocol brand;
        fake::published out;
        sc::tracker::listener devices{fake::local(), brand, out.publisher()};
        const fake::running serving{devices};
        {
            const fake::client device{serving.port()};
            device.write("BAD\nDATA early\n");
            CHECK_EQ(device.read(1, 1s), string{}); // closed by the session
        }
        CHECK(fake::eventually([&] { return devices.stats().json()["disconnects_by_reason"].contains("closed"); }));
        CHECK_EQ(out.size(), std::size_t{0});
        CHECK_EQ(devices.devices(), std::size_t{0});
        const auto figures = devices.stats().json();
        CHECK_EQ(figures["rejected"]["total"].get<int>(), 2);
        CHECK_EQ(figures["rejected_by_problem"]["bad"]["total"].get<int>(), 1);
        CHECK_EQ(figures["rejected_by_problem"]["anonymous"]["total"].get<int>(), 1);
        CHECK_EQ(figures["disconnects"]["total"].get<int>(), 0);
    }

    SECTION("A message Kafka refuses: counted as failed, the device still answered");
    {
        fake::protocol brand;
        fake::published out;
        out.refuse = true;
        sc::tracker::listener devices{fake::local(), brand, out.publisher()};
        const fake::running serving{devices};
        const fake::client device{serving.port()};
        device.write("HELLO " + imei + "\nDATA x\n");
        CHECK_EQ(device.read(7), string{"OK\nACK\n"});
        CHECK(fake::eventually([&] { return devices.stats().counter("kafka_failed").read().total == 2; }));
        CHECK_EQ(devices.stats().counter("kafka_sent").read().total, std::uint64_t{0});
    }

    SECTION("Commands: the waiting ones at connect, then a device's after rescan(imei), everyone's after rescan()");
    {
        fake::protocol brand;
        fake::published out;
        const auto commands = std::make_shared<fake::store>();
        commands->put(imei, "7", "getver");
        commands->put(imei, "8", "getgps");
        sc::tracker::listener devices{fake::local(), brand, out.publisher(), commands};
        const fake::running serving{devices};
        const fake::client device{serving.port()};
        device.write("HELLO " + imei + "\n");
        const string sent = "OK\nCMD getver\nCMD getgps\n"; // the store's order: by id
        CHECK_EQ(device.read(sent.size()), sent);
        CHECK(fake::eventually([&] { return commands->left(imei) == 0; }));
        CHECK_EQ(commands->done_ids().size(), std::size_t{2});
        CHECK_EQ(devices.stats().counter("commands_sent").read().total, std::uint64_t{2});

        commands->put(imei, "9", "cpureset");
        CHECK_EQ(device.read(1, 500ms), string{}); // not read again before check_s (300 s)
        devices.rescan(imei);
        CHECK_EQ(device.read(13), string{"CMD cpureset\n"});

        commands->put(imei, "10", "getinfo");
        devices.rescan("000000000000000"); // another device: nothing for this one
        CHECK_EQ(device.read(1, 500ms), string{});
        devices.rescan();
        CHECK_EQ(device.read(12), string{"CMD getinfo\n"});
        CHECK(fake::eventually([&] { return commands->done_ids().size() == 4; }));
    }

    SECTION("A brand without a command channel: the store's commands stay where they are");
    {
        fake::protocol brand{false};
        fake::published out;
        const auto commands = std::make_shared<fake::store>();
        commands->put(imei, "1", "getver");
        auto how = fake::local();
        how.probe = {"ping"};
        how.probe_after = {1s};
        sc::tracker::listener devices{how, brand, out.publisher(), commands};
        const fake::running serving{devices};
        const fake::client device{serving.port()};
        device.write("HELLO " + imei + "\n");
        CHECK_EQ(device.read(3), string{"OK\n"});
        CHECK_EQ(device.read(1, 1500ms), string{}); // no command, no probe
        CHECK_EQ(commands->left(imei), std::size_t{1});
        CHECK_EQ(devices.stats().counter("commands_sent").read().total, std::uint64_t{0});
    }

    SECTION("A silent device gets a probe after each silence; data starts them over; past the idle timeout it's closed");
    {
        fake::protocol brand;
        fake::published out;
        auto how = fake::local(4s);
        how.probe = {"ping"};
        how.probe_after = {1s, 2s};
        sc::tracker::listener devices{how, brand, out.publisher()};
        const fake::running serving{devices};
        const fake::client device{serving.port()};
        device.write("HELLO " + imei + "\n");
        CHECK_EQ(device.read(3), string{"OK\n"});
        CHECK_EQ(device.read(9, 3s), string{"CMD ping\n"}); // after 1 s
        CHECK_EQ(device.read(9, 3s), string{"CMD ping\n"}); // after 2 s
        device.write("DATA here\n");
        CHECK_EQ(device.read(4), string{"ACK\n"});
        CHECK_EQ(device.read(9, 3s), string{"CMD ping\n"}); // again 1 s after the data
        CHECK_EQ(device.read(9, 3s), string{"CMD ping\n"}); // and 2 s after it
        CHECK(fake::eventually([&] { return out.size() == 3; }, 6s));
        if (out.size() == 3) CHECK_EQ(out.at(2).second, "disconnect:" + imei + ":idle");
        CHECK_EQ(devices.stats().counter("commands_sent").read().total, std::uint64_t{4});
    }

    SECTION("The tick runs for every connection: the watchdog's sign of life");
    {
        fake::protocol brand;
        fake::published out;
        sc::tracker::listener devices{fake::local(), brand, out.publisher()};
        const fake::running serving{devices};
        const auto before = devices.last_activity();
        const fake::client device{serving.port()};
        CHECK(fake::eventually([&] { return devices.last_activity() > before; }));
    }

    SECTION("A brand's figures without what the listener needs: refused at once");
    {
        struct lacking : fake::protocol {
            sc::tracker::stats stats_{sc::tracker::stats::layout{.prefix = "x", .counters = {{"connects", "c"}}}};
            sc::tracker::stats &stats() override { return stats_; }
        } brand;
        fake::published out;
        CHECK_THROWS_AS((sc::tracker::listener{fake::local(), brand, out.publisher()}), std::out_of_range);
    }

    TEST_SUMMARY();
}
