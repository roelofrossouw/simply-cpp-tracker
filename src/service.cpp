#include <sc/tracker/service.h>

#include <sc/core/log_level.h>
#include <sc/kafka/kafka.h>
#include <sc/rest-server/server.h>

#include <atomic>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <random>
#include <sstream>
#include <thread>

#ifdef __linux__
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>
#include <cstddef>
#endif

namespace sc::tracker {
    namespace {
        std::atomic<bool> stopping{false};

        void on_signal(int) {
            stopping = true;
        }

        nlohmann::json integer(const char *description, const std::int64_t minimum, const std::int64_t fallback) {
            nlohmann::json out{{"type", "integer"}, {"minimum", minimum}, {"default", fallback}};
            if (description) out["description"] = description;
            return out;
        }

        nlohmann::json text(const char *description, const std::string &fallback, const bool required = false) {
            nlohmann::json out{{"type", "string"}, {"default", fallback}};
            if (required) out["minLength"] = 1;
            if (description) out["description"] = description;
            return out;
        }

        nlohmann::json section(nlohmann::json properties) {
            return {{"type", "object"}, {"additionalProperties", false}, {"properties", std::move(properties)}};
        }

        std::string random_secret() {
            std::random_device device;
            static constexpr char letters[] = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
            std::uniform_int_distribution<std::size_t> pick{0, sizeof letters - 2};
            std::string secret;
            for (int i = 0; i < 48; ++i) secret += letters[pick(device)];
            return secret;
        }

        // Compares in a time that doesn't depend on where they differ.
        bool same(const std::string_view given, const std::string_view expected) {
            if (expected.empty()) return false;
            unsigned char difference = given.size() == expected.size() ? 0 : 1;
            for (std::size_t i = 0; i < given.size(); ++i)
                difference |= static_cast<unsigned char>(given[i]) ^ static_cast<unsigned char>(expected[i % expected.size()]);
            return difference == 0;
        }

        sc::rest_server::response json_answer(const nlohmann::ordered_json &body, const int status = 200) {
            return {status, body.dump(2), sc::rest_server::content_type::json};
        }

        // The figures for /status: connections by port, devices, and the counters.
        nlohmann::ordered_json status(listener &devices, const std::string &version, const std::chrono::steady_clock::time_point started) {
            nlohmann::ordered_json out;
            out["version"] = version;
            out["uptime_s"] = std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - started).count();
            const auto server = devices.server_stats();
            out["connections"] = server.connections;
            out["devices"] = devices.devices();
            auto ports = nlohmann::ordered_json::object();
            for (const auto &[port, count]: devices.connections_by_port()) ports[std::to_string(port)] = count;
            out["connections_by_port"] = ports;
            out["accepted"] = server.accepted;
            out["refused"] = server.refused;
            out["bytes_received"] = server.bytes_received;
            out["bytes_sent"] = server.bytes_sent;
            if (devices.commands())
                if (const auto error = devices.commands()->last_error(); !error.empty()) out["commands_problem"] = error;
            out.update(devices.stats().json());
            return out;
        }

        std::string metrics(listener &devices, const std::string &devices_help) {
            std::string out = devices.stats().metrics();
            const auto &p = devices.stats().prefix();
            out += "# HELP " + p + "_connections Open device connections, by listening port\n# TYPE " + p + "_connections gauge\n";
            for (const auto &[port, count]: devices.connections_by_port())
                out += p + "_connections{port=\"" + std::to_string(port) + "\"} " + std::to_string(count) + "\n";
            out += "# HELP " + p + "_devices " + devices_help + "\n# TYPE " + p + "_devices gauge\n";
            out += p + "_devices " + std::to_string(devices.devices()) + "\n";
            return out;
        }
    }

    nlohmann::json config_structure(const config_layout &how) {
        auto listener = nlohmann::json{
            {"endpoints", text("Where devices connect: host:port, ';'-separated", how.endpoints, true)},
            {"idle_timeout_s", integer("Close a connection that sent nothing this long", 10, 900)},
            {"threads", integer("Worker threads for the devices; 0: one a CPU", 0, 0)},
            {"max_connections", integer(nullptr, 1, 50000)},
        };
        listener.update(how.listener_keys);

        auto kafka = nlohmann::json{
            {"brokers", text("host:port, ';'-separated", how.brokers, true)},
            {"topic", text(nullptr, how.topic, true)},
            {"client_id", text(nullptr, how.client_id, true)},
            {"security_protocol", {{"description", "How it reaches the brokers: plaintext (the default), ssl, sasl_plaintext or sasl_ssl"},
                                   {"type", "string"}, {"enum", {"plaintext", "ssl", "sasl_plaintext", "sasl_ssl"}}, {"default", "plaintext"}}},
            {"sasl_mechanism", {{"description", "With sasl_*: SCRAM-SHA-512 (the default), SCRAM-SHA-256 or PLAIN"}, {"type", "string"},
                                {"enum", {"SCRAM-SHA-512", "SCRAM-SHA-256", "PLAIN"}}, {"default", "SCRAM-SHA-512"}}},
            {"sasl_username", text(nullptr, "")},
            {"sasl_password", text("Keep it in a drop-in", "")},
            {"sasl_password_file", text("Instead of sasl_password: a root-only file holding just the password", "")},
            {"ssl_ca_location", text("With ssl / sasl_ssl: a CA file (PEM); empty: the system's CAs", "")},
        };
        kafka.update(how.kafka_keys);

        auto rest = nlohmann::json{
            {"endpoint", text(how.commands ? "The REST interface (figures, rescans); empty: none" : "The REST interface (figures); empty: none",
                              how.rest_endpoint)},
        };
        if (how.commands) {
            rest["user"] = text(nullptr, "admin", true);
            rest["password"] = text("The admin login for POST routes; empty: none", "");
        }

        auto properties = nlohmann::json{
            {"listener", section(listener)},
            {"kafka", section(kafka)},
            {"rest", section(rest)},
            {"log", section({
                {"level", {{"description", "syslog's numbering: 3 errors and the progress line; 4 warnings; 7 debug"}, {"type", "integer"},
                           {"minimum", 0}, {"maximum", 7}, {"default", 3}}},
                {"progress_s", integer("A progress line at least this often (and the watchdog's heartbeat)", 10, 60)},
            })},
        };
        if (how.commands) {
            auto redis = section({
                {"servers", text("One server or Cluster seed nodes, ';'-separated; empty: no commands", how.redis.servers)},
                {"password", text(nullptr, how.redis.password)},
                {"prefix", text("A device's commands are the hash <prefix><imei>", how.redis.prefix, true)},
                {"done", text("The hash a sent command's id is set in, for the service that follows them up", how.redis.done, true)},
            });
            redis["description"] = "Where commands for the devices wait (" + how.redis.prefix + "<imei> hashes, id -> command)";
            properties["redis"] = redis;
            properties["commands"] = section({
                {"check_s", integer("How often each connected device's commands are read again", 10, 300)},
                {"probe", {{"description", "One of these is sent, at random, to a device silent for each of probe_after_s"}, {"type", "array"},
                           {"items", {{"type", "string"}, {"minLength", 1}}}, {"default", how.probe}}},
                {"probe_after_s", {{"type", "array"}, {"items", {{"type", "integer"}, {"minimum", 1}}}, {"default", how.probe_after_s}}},
            });
        }
        return section(properties);
    }

    listener_settings listener_settings_from(const nlohmann::ordered_json &settings) {
        listener_settings how;
        const auto &section = settings.at("listener");
        how.endpoints = section.at("endpoints").get<std::string>();
        how.idle_timeout = std::chrono::seconds{section.at("idle_timeout_s").get<std::int64_t>()};
        how.threads = static_cast<std::size_t>(section.at("threads").get<std::int64_t>());
        how.max_connections = static_cast<std::size_t>(section.at("max_connections").get<std::int64_t>());
        if (settings.contains("commands")) {
            const auto &commands = settings.at("commands");
            how.command_check = std::chrono::seconds{commands.at("check_s").get<std::int64_t>()};
            for (const auto &command: commands.at("probe")) how.probe.push_back(command.get<std::string>());
            for (const auto &after: commands.at("probe_after_s")) how.probe_after.emplace_back(after.get<std::int64_t>());
        }
        return how;
    }

    redis_settings redis_settings_from(const nlohmann::ordered_json &redis) {
        return {redis.value("servers", std::string{}), redis.value("password", std::string{}), redis.value("prefix", std::string{}),
                redis.value("done", std::string{})};
    }

    void notify_systemd([[maybe_unused]] const std::string &state) {
#ifdef __linux__
        const char *socket_path = std::getenv("NOTIFY_SOCKET");
        if (!socket_path || !*socket_path || (socket_path[0] != '/' && socket_path[0] != '@')) return;
        sockaddr_un address{};
        address.sun_family = AF_UNIX;
        const auto length = std::strlen(socket_path);
        if (length >= sizeof address.sun_path) return;
        std::memcpy(address.sun_path, socket_path, length);
        if (address.sun_path[0] == '@') address.sun_path[0] = '\0'; // an abstract socket
        const int fd = ::socket(AF_UNIX, SOCK_DGRAM | SOCK_CLOEXEC, 0);
        if (fd < 0) return;
        const auto size = static_cast<socklen_t>(offsetof(sockaddr_un, sun_path) + length);
        if (::sendto(fd, state.data(), state.size(), MSG_NOSIGNAL, reinterpret_cast<const sockaddr *>(&address), size) < 0)
            std::cerr << "Unable to notify systemd: " << std::strerror(errno) << std::endl;
        ::close(fd);
#endif
    }

    int serve(const nlohmann::ordered_json &settings, protocol &speaks, listener_settings how, const service_settings &about) {
        const auto &name = about.name;
        const auto level = sc::log_level_from(static_cast<int>(settings["log"]["level"].get<std::int64_t>()));
        sc::tcp::server::log_level(level);
        sc::rest_server::server::log_level(level);

        stopping = false;
        std::signal(SIGINT, on_signal);
        std::signal(SIGTERM, on_signal);
        std::signal(SIGPIPE, SIG_IGN);
        const auto started = std::chrono::steady_clock::now();

        try {
            // Kafka: each message handed over at once; the producer delivers in the background.
            const auto &kafka = settings["kafka"];
            const auto security = sc::kafka::security::from(kafka["security_protocol"].get<std::string>(), kafka["sasl_mechanism"].get<std::string>(),
                                                            kafka["sasl_username"].get<std::string>(), kafka["sasl_password"].get<std::string>(),
                                                            kafka["ssl_ca_location"].get<std::string>(),
                                                            kafka["sasl_password_file"].get<std::string>());
            sc::kafka::producer producer{kafka["brokers"].get<std::string>(), kafka["client_id"].get<std::string>(), security};
            const auto topic = kafka["topic"].get<std::string>();
            const auto publish = [&producer, &topic, &about](const std::string &key, const std::string &value) {
                bool sent = true;
                try {
                    producer.send(topic, key, value);
                } catch (const std::exception &) {
                    sent = false; // counted; newer messages matter more than the odd one lost
                }
                if (about.also_send && !about.also_send(producer, key, value)) sent = false;
                return sent;
            };

            std::shared_ptr<command_store> commands;
            if (settings.contains("redis")) commands = std::make_shared<redis_commands>(redis_settings_from(settings["redis"]));
            listener devices{std::move(how), speaks, publish, commands};

            std::thread serving{[&] {
                try {
                    devices.run();
                } catch (const std::exception &error) {
                    std::cerr << name << ": " << error.what() << std::endl;
                }
                stopping = true;
            }};
            if (!devices.wait_until_running()) {
                serving.join();
                return 1;
            }
            std::ostringstream where;
            for (const auto &endpoint: devices.listening()) where << (where.tellp() > 0 ? ", " : "") << endpoint;
            std::cout << name << " " << about.version << " listening on " << where.str() << ", to Kafka " << topic << about.started_note << std::endl;

            // The REST interface: figures for anyone who reaches it (a firewall decides who does); the
            // rescan with the admin login.
            std::unique_ptr<sc::rest_server::server> rest;
            std::thread rest_thread;
            if (const auto endpoint = settings["rest"]["endpoint"].get<std::string>(); !endpoint.empty()) {
                rest = std::make_unique<sc::rest_server::server>(sc::ip_endpoint::parse(endpoint));
                rest->api_info(about.title, about.version, about.about);
                rest->group("Figures");
                rest->get("/status", [&](const sc::rest_server::request &) { return json_answer(status(devices, about.version, started)); },
                          about.status_help);
                rest->get("/metrics", [&](const sc::rest_server::request &) {
                    return sc::rest_server::response{200, metrics(devices, about.devices_help), sc::rest_server::media_type{"text/plain; version=0.0.4"}};
                }, "The figures of /status in Prometheus' text format");
                if (settings["rest"].contains("password")) {
                    const auto user = settings["rest"]["user"].get<std::string>();
                    const auto password = settings["rest"]["password"].get<std::string>();
                    sc::rest_server::jwt_configuration jwt;
                    jwt.secret = random_secret();
                    jwt.validate_credentials = [user, password](const std::string_view login, const std::string_view secret) {
                        return !password.empty() && same(login, user) && same(secret, password) ? user : std::string{};
                    };
                    rest->configure_jwt(std::move(jwt));
                    rest->group("Commands");
                    rest->bearer_post("/commands/rescan", [&](const sc::rest_server::request &request) {
                        const auto imei = request.query.value("imei", std::string{});
                        if (imei.empty()) devices.rescan();
                        else devices.rescan(imei);
                        return json_answer({{"rescan", imei.empty() ? "every device" : imei}});
                    }, "Each connected device (or ?imei= one) reads its waiting commands again within seconds",
                       {{.name = "imei", .description = "only this device"}});
                }
                if (about.routes) about.routes(*rest);
                rest_thread = std::thread{[&rest, &name] {
                    try {
                        rest->run();
                    } catch (const std::exception &error) {
                        std::cerr << name << ": REST interface: " << error.what() << std::endl;
                    }
                }};
            }

            notify_systemd("READY=1");

            // The progress line, at least every progress_s, sooner after `every` frames (doubling while
            // that comes in under half the interval); each is the watchdog's heartbeat while the
            // devices' side runs.
            const auto interval = std::chrono::seconds{settings["log"]["progress_s"].get<std::int64_t>()};
            auto &counted = devices.stats().counter(about.progress_counter);
            std::uint64_t every = 1000;
            auto since = std::chrono::steady_clock::now();
            auto counted_at = counted.read().total;
            while (!stopping) {
                std::this_thread::sleep_for(std::chrono::milliseconds{250});
                const auto now = std::chrono::steady_clock::now();
                const auto total = counted.read().total;
                if (total - counted_at < every && now - since < interval) continue;
                const auto seconds = std::chrono::duration<double>(now - since).count();
                const auto server = devices.server_stats();
                std::ostringstream line;
                line << name << ": " << devices.devices() << " devices (" << server.connections << " connections";
                for (const auto &[port, count]: devices.connections_by_port()) line << ", " << port << ": " << count;
                // The rest (connects, rejects, Kafka ...) is in /status and /metrics.
                line << "), " << total - counted_at << " " << about.progress_noun << " in " << static_cast<long long>(seconds) << " s ("
                     << static_cast<long long>(seconds > 0 ? (total - counted_at) / seconds : 0) << "/s)";
                std::cout << line.str() << std::endl;
                // The heartbeat, unless devices are connected and none of their handlers ran for 2
                // minutes (each one ticks every 5 s): then the watchdog restarts the service.
                if (server.connections == 0 || now - devices.last_activity() < std::chrono::minutes{2})
                    notify_systemd("WATCHDOG=1\nSTATUS=" + line.str());
                else
                    std::cerr << name << ": no device handler ran for 2 minutes: the watchdog will restart it" << std::endl;
                if (total - counted_at >= every && now - since < interval / 2) every *= 2;
                counted_at = total;
                since = now;
            }

            std::cout << name << " stopping" << std::endl;
            notify_systemd("STOPPING=1");
            devices.stop();
            if (serving.joinable()) serving.join();
            if (rest) {
                rest->stop();
                rest_thread.join();
            }
            producer.flush(std::chrono::seconds{10});
        } catch (const std::exception &error) {
            std::cerr << name << ": " << error.what() << std::endl;
            return 1;
        }
        return 0;
    }
}
