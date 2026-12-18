// The service: the configuration's structure and defaults (with and without commands), the settings
// read from it, systemd's notify socket (Linux), and serve() end to end: a device on loopback, GET
// /status and /metrics, the admin-only rescan, a brand's own route, and the stop on SIGTERM.
#include "fake.h"
#include "sc_test.h"

#include <sc/core/config.h>
#include <sc/rest-server/server.h>
#include <sc/tracker/service.h>

#include <sys/un.h>

#include <csignal>
#include <cstdlib>
#include <filesystem>
#include <fstream>

using namespace std::chrono_literals;
using std::string;

namespace {
    std::filesystem::path scratch() {
        auto folder = std::filesystem::temp_directory_path() / ("sc-tracker-test-" + std::to_string(::getpid()));
        std::filesystem::create_directories(folder);
        return folder;
    }

    std::filesystem::path write(const std::filesystem::path &path, const string &text) {
        std::ofstream{path} << text;
        return path;
    }

    sc::tracker::config_layout layout(const bool commands) {
        sc::tracker::config_layout how{.endpoints = "0.0.0.0:6000", .brokers = "kafka.example.com:9092", .topic = "fake_topic",
                                       .client_id = "fake-listener", .rest_endpoint = "0.0.0.0:8100", .commands = commands};
        how.listener_keys["max_line_bytes"] = {{"type", "integer"}, {"minimum", 16}, {"default", 512}};
        how.kafka_keys["also_topic"] = {{"type", "string"}, {"default", "fake_old_topic"}};
        how.redis = {.servers = "redis.example.com:6379", .password = "", .prefix = "fk:", .done = "fk:done"};
        how.probe = {"ping", "pong"};
        how.probe_after_s = {600};
        return how;
    }

    // An HTTP request on its own connection, the whole answer back.
    string http(const int port, const string &method, const string &path) {
        const fake::client rest{port};
        rest.write(method + " " + path + " HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        return rest.read_all(3s);
    }

    string body(const string &answer) {
        const auto at = answer.find("\r\n\r\n");
        return at == string::npos ? string{} : answer.substr(at + 4);
    }
}

int main() {
    const auto folder = scratch();

    SECTION("Without commands: the common sections, the brand's defaults and keys");
    {
        const sc::config conf{write(folder / "plain.conf", "[listener]\nthreads = 2\n"), sc::tracker::config_structure(layout(false))};
        CHECK_EQ(conf["listener"]["endpoints"].get<string>(), string{"0.0.0.0:6000"});
        CHECK_EQ(conf["listener"]["idle_timeout_s"].get<int>(), 900);
        CHECK_EQ(conf["listener"]["threads"].get<int>(), 2);
        CHECK_EQ(conf["listener"]["max_connections"].get<int>(), 50000);
        CHECK_EQ(conf["listener"]["max_line_bytes"].get<int>(), 512);
        CHECK_EQ(conf["kafka"]["brokers"].get<string>(), string{"kafka.example.com:9092"});
        CHECK_EQ(conf["kafka"]["topic"].get<string>(), string{"fake_topic"});
        CHECK_EQ(conf["kafka"]["also_topic"].get<string>(), string{"fake_old_topic"});
        CHECK_EQ(conf["kafka"]["security_protocol"].get<string>(), string{"plaintext"});
        CHECK_EQ(conf["kafka"]["sasl_mechanism"].get<string>(), string{"SCRAM-SHA-512"});
        CHECK_EQ(conf["rest"]["endpoint"].get<string>(), string{"0.0.0.0:8100"});
        CHECK(!conf["rest"].contains("password"));
        CHECK_EQ(conf["log"]["level"].get<int>(), 3);
        CHECK_EQ(conf["log"]["progress_s"].get<int>(), 60);
        CHECK(!conf.contains("redis"));
        CHECK(!conf.contains("commands"));

        const auto how = sc::tracker::listener_settings_from(conf);
        CHECK_EQ(how.threads, std::size_t{2});
        CHECK_EQ(how.idle_timeout.count(), 900LL);
        CHECK(how.probe.empty());
    }

    SECTION("What the structure refuses: an unknown key, a section a brand without commands lacks, a bad value");
    {
        const auto structure = sc::tracker::config_structure(layout(false));
        CHECK_THROWS_AS((sc::config{write(folder / "unknown.conf", "[listener]\nport = 5\n"), structure}), std::exception);
        CHECK_THROWS_AS((sc::config{write(folder / "redis.conf", "[redis]\nservers = x\n"), structure}), std::exception);
        CHECK_THROWS_AS((sc::config{write(folder / "low.conf", "[listener]\nidle_timeout_s = 2\n"), structure}), std::exception);
        CHECK_THROWS_AS((sc::config{write(folder / "enum.conf", "[kafka]\nsecurity_protocol = carrier-pigeon\n"), structure}), std::exception);
    }

    SECTION("With commands: [redis], [commands] and the REST login");
    {
        const sc::config conf{write(folder / "commands.conf", "[commands]\ncheck_s = 60\n"), sc::tracker::config_structure(layout(true))};
        CHECK_EQ(conf["redis"]["servers"].get<string>(), string{"redis.example.com:6379"});
        CHECK_EQ(conf["redis"]["prefix"].get<string>(), string{"fk:"});
        CHECK_EQ(conf["redis"]["done"].get<string>(), string{"fk:done"});
        CHECK_EQ(conf["rest"]["user"].get<string>(), string{"admin"});
        CHECK_EQ(conf["rest"]["password"].get<string>(), string{});

        const auto how = sc::tracker::listener_settings_from(conf);
        CHECK_EQ(how.command_check.count(), 60LL);
        CHECK_EQ(how.probe.size(), std::size_t{2});
        CHECK_EQ(how.probe_after.size(), std::size_t{1});
        if (!how.probe_after.empty()) CHECK_EQ(how.probe_after[0].count(), 600LL);

        const auto redis = sc::tracker::redis_settings_from(conf["redis"]);
        CHECK_EQ(redis.prefix, string{"fk:"});
        CHECK(sc::tracker::redis_commands{redis}.enabled());
        CHECK(!sc::tracker::redis_commands{{}}.enabled());
        sc::tracker::redis_commands off{{}};
        CHECK(off.waiting("1").empty()); // no servers: nothing asked
        CHECK_EQ(off.last_error(), string{});
    }

#ifdef __linux__
    SECTION("systemd's notify socket: the state as one datagram");
    {
        const auto path = (folder / "notify.sock").string();
        const int fd = ::socket(AF_UNIX, SOCK_DGRAM, 0);
        sockaddr_un address{};
        address.sun_family = AF_UNIX;
        std::strncpy(address.sun_path, path.c_str(), sizeof address.sun_path - 1);
        CHECK_EQ(::bind(fd, reinterpret_cast<sockaddr *>(&address), sizeof address), 0);
        ::setenv("NOTIFY_SOCKET", path.c_str(), 1);
        sc::tracker::notify_systemd("READY=1");
        char buffer[64]{};
        const auto n = ::recv(fd, buffer, sizeof buffer, MSG_DONTWAIT);
        CHECK_EQ(string(buffer, n > 0 ? static_cast<std::size_t>(n) : 0), string{"READY=1"});
        ::unsetenv("NOTIFY_SOCKET");
        ::close(fd);
    }
#endif
    sc::tracker::notify_systemd("READY=1"); // no socket: nothing happens

    SECTION("serve(): a device, the REST interface and the stop on SIGTERM");
    {
        const int devices_port = fake::free_port();
        const int rest_port = fake::free_port();
        // Kafka on a port nothing listens on: the messages wait in the producer and are dropped at the stop.
        const auto file = write(folder / "serve.conf",
                                "[listener]\nendpoints = 127.0.0.1:" + std::to_string(devices_port) +
                                "\n[kafka]\nbrokers = 127.0.0.1:1\n[redis]\nservers =\n[rest]\nendpoint = 127.0.0.1:" +
                                std::to_string(rest_port) + "\npassword = secret\n[log]\nlevel = 2\nprogress_s = 10\n");
        const sc::config conf{file, sc::tracker::config_structure(layout(true))};
        fake::protocol brand;
        auto how = sc::tracker::listener_settings_from(conf);
        how.tick = 100ms;
        std::atomic<int> also{0};
        const sc::tracker::service_settings about{
            .name = "fake-listener", .version = "9.8.7", .title = "Fake listener", .about = "For the tests",
            .status_help = "Figures", .devices_help = "Devices that said HELLO", .progress_counter = "lines", .progress_noun = "lines",
            .also_send = [&](sc::kafka::producer &, const string &, const string &) { ++also; return true; },
            .routes = [](sc::rest_server::server &rest) {
                rest.get("/extra", [](const sc::rest_server::request &) {
                    return sc::rest_server::response{200, "extra", sc::rest_server::media_type{"text/plain"}};
                }, "A brand's own route");
            }};
        std::atomic<int> result{-1};
        std::thread service{[&] { result = sc::tracker::serve(conf, brand, how, about); }};

        CHECK(fake::eventually([&] {
            try {
                return !http(rest_port, "GET", "/status").empty();
            } catch (const std::exception &) {
                return false;
            }
        }, 10s));
        {
            const fake::client device{devices_port};
            device.write("HELLO 135790246811220\nDATA x\n");
            CHECK_EQ(device.read(7), string{"OK\nACK\n"});
            CHECK(fake::eventually([&] { return also == 2; }));

            const auto status = nlohmann::json::parse(body(http(rest_port, "GET", "/status")), nullptr, false);
            CHECK(!status.is_discarded());
            if (!status.is_discarded()) {
                CHECK_EQ(status["version"].get<string>(), string{"9.8.7"});
                CHECK_EQ(status["devices"].get<int>(), 1);
                CHECK_EQ(status["connections_by_port"][std::to_string(devices_port)].get<int>(), 1);
                CHECK_EQ(status["lines"]["total"].get<int>(), 2);
                CHECK_EQ(status["kafka_sent"]["total"].get<int>(), 2);
                CHECK(!status.contains("commands_problem"));
            }
            const auto metrics = body(http(rest_port, "GET", "/metrics"));
            CHECK(metrics.find("fake_lines_total 2\n") != string::npos);
            CHECK(metrics.find("# HELP fake_devices Devices that said HELLO\n# TYPE fake_devices gauge\nfake_devices 1\n") != string::npos);
            CHECK(metrics.find("fake_connections{port=\"" + std::to_string(devices_port) + "\"} 1\n") != string::npos);
            CHECK(http(rest_port, "POST", "/commands/rescan").starts_with("HTTP/1.1 401"));
            CHECK_EQ(body(http(rest_port, "GET", "/extra")), string{"extra"});
        }
        std::raise(SIGTERM);
        service.join();
        CHECK_EQ(result.load(), 0);
    }

    SECTION("serve(): a port it can't bind: 1");
    {
        fake::protocol brand;
        fake::published out;
        sc::tracker::listener taken{fake::local(), brand, out.publisher()};
        const fake::running serving{taken};
        const auto file = write(folder / "taken.conf", "[listener]\nendpoints = 127.0.0.1:" + std::to_string(serving.port()) +
                                                       "\n[kafka]\nbrokers = 127.0.0.1:1\n[rest]\nendpoint =\n[log]\nlevel = 0\n");
        const sc::config conf{file, sc::tracker::config_structure(layout(false))};
        fake::protocol other;
        CHECK_EQ(sc::tracker::serve(conf, other, sc::tracker::listener_settings_from(conf), {.name = "fake-listener", .progress_counter = "lines"}), 1);
    }

    std::filesystem::remove_all(folder);
    TEST_SUMMARY();
}
