#pragma once

#include <sc/core/config.h>
#include <sc/tracker/commands.h>
#include <sc/tracker/listener.h>

#include <nlohmann/json.hpp>

#include <cstdint>
#include <functional>
#include <string>
#include <vector>

namespace sc::kafka {
    class producer;
}

namespace sc::rest_server {
    class server;
}

// A tracker listener run as a systemd service (Type=notify, WatchdogSec): its configuration file's
// sections, Kafka, the REST interface (GET /status, GET /metrics, POST /commands/rescan), the
// progress line and the watchdog, and a clean stop on SIGTERM or SIGINT. The brand's program reads its
// command line (sc::params) and configuration, makes its protocol and calls serve().
namespace sc::tracker {
    // What a listener's configuration holds, for config_structure(): the brand's defaults and keys.
    struct config_layout {
        std::string endpoints;                // [listener] endpoints' default: "0.0.0.0:5004"
        nlohmann::json listener_keys = nlohmann::json::object(); // more [listener] keys, as JSON Schema properties
        std::string brokers, topic, client_id; // [kafka] defaults
        nlohmann::json kafka_keys = nlohmann::json::object();    // more [kafka] keys
        std::string rest_endpoint;            // [rest] endpoint's default; "" for none
        bool commands = false;                // with a command channel: [redis], [commands] and [rest] user, password
        redis_settings redis;                 // [redis] defaults (servers, prefix, done)
        std::vector<std::string> probe;       // [commands] probe's default
        std::vector<std::int64_t> probe_after_s; // [commands] probe_after_s' default
    };

    // The configuration's JSON Schema, for sc::config (which checks the file against it and takes
    // the defaults from it):
    //   [listener] endpoints, idle_timeout_s (900), threads (0: one a CPU), max_connections (50000) + listener_keys
    //   [kafka]    brokers, topic, client_id + kafka_keys, security_protocol (plaintext), sasl_mechanism
    //              (SCRAM-SHA-512), sasl_username, sasl_password, sasl_password_file, ssl_ca_location
    //   [redis]    servers, password, prefix, done                          (with commands)
    //   [commands] check_s (300), probe, probe_after_s                      (with commands)
    //   [rest]     endpoint (+ user (admin) and password with commands: POST routes need them)
    //   [log]      level (3: errors and the progress line; 4 warnings; 7 debug), progress_s (60)
    nlohmann::json config_structure(const config_layout &how);

    // [listener] and, when there, [commands] as listener_settings; max_input is the caller's
    // (its frame or message limit's).
    listener_settings listener_settings_from(const nlohmann::ordered_json &settings);

    // [redis] as redis_settings.
    redis_settings redis_settings_from(const nlohmann::ordered_json &redis);

    // A message to systemd's notify socket ($NOTIFY_SOCKET, as sd_notify() sends it): READY=1,
    // WATCHDOG=1\nSTATUS=..., STOPPING=1. Nothing when the service isn't run by systemd. Linux only.
    void notify_systemd(const std::string &state);

    // What serve() shows: names, texts and the brand's own additions.
    struct service_settings {
        std::string name;          // "teltonika-listener": the log lines' prefix
        std::string version;
        std::string title;         // the REST interface's title: "Teltonika listener"
        std::string about;         // and its description
        std::string status_help;   // GET /status' description in the route list
        std::string devices_help;  // the <prefix>_devices gauge's HELP: "Connected devices that sent their IMEI"
        std::string progress_counter = "frames"; // the stats counter the progress line counts
        std::string progress_noun = "packets";   // and what it calls them
        std::string started_note;  // added to the "listening on ..., to Kafka <topic>" line: ", sack never"
        // Also sends each message elsewhere (a legacy topic); false when that failed (counted as
        // kafka_failed). Called after the topic's send, whatever that did.
        std::function<bool(sc::kafka::producer &producer, const std::string &key, const std::string &value)> also_send;
        // More REST routes, after the figures (and the commands' rescan, in the "Commands" group).
        std::function<void(sc::rest_server::server &rest)> routes;
    };

    // Serves until SIGTERM or SIGINT: Kafka from [kafka], the commands from [redis] (when the
    // configuration has it), the listener, the REST interface on [rest] endpoint, then the progress
    // line at least every [log] progress_s (sooner after many frames), each the watchdog's heartbeat
    // while the devices' side runs. 0 after a clean stop, 1 when it can't start.
    int serve(const nlohmann::ordered_json &settings, protocol &speaks, listener_settings how, const service_settings &about);
}
