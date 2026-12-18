# simply-cpp-tracker

C++20 base for GPS tracker listeners: devices connect over TCP, a brand's protocol (a plug-in) reads
what they send, and the listener does the rest: the connections, who is connected, publishing to
Kafka, the commands waiting for devices in Redis, the figures (`/status`, Prometheus `/metrics`),
the REST interface, the progress line and systemd's watchdog.

A tracker brand is three things: decode the bytes into messages, answer the device when the
protocol wants an acknowledgement, and (optionally) carry a command's text to the device.

## Usage

```cmake
find_package(sc-tracker 1.0.0 REQUIRED CONFIG)
target_link_libraries(app PRIVATE sc::sc-tracker-shared)
```

### A brand

```cpp
#include <sc/tracker/tracker.h>

// One connection's state: the bytes in, one frame a call (0: needs more).
class line_session : public sc::tracker::session {
public:
    std::size_t received(sc::tracker::link &to, std::string_view input) override {
        const auto end = input.find('\n');
        if (end == std::string_view::npos) return 0;
        const auto line = input.substr(0, end);
        if (!to.identified()) to.identify(std::string{line});          // the connect event, waiting commands
        else {
            to.data();                                                   // a silent device's probes start over
            to.publish(to.who().imei, std::string{line});                // counted as kafka_sent / kafka_failed
            to.send("ACK\n");                                            // the protocol's acknowledgement
        }
        return end + 1;
    }
};

class line_protocol : public sc::tracker::protocol {
public:
    std::unique_ptr<sc::tracker::session> open() override { return std::make_unique<line_session>(); }
    sc::tracker::stats &stats() override { return stats_; }
    std::string connect_event(const sc::tracker::peer &who, std::int64_t ms) override { return "connect " + who.imei; }
    std::string disconnect_event(const sc::tracker::peer &who, std::int64_t ms, const std::string &why) override {
        return "disconnect " + who.imei + " " + why;
    }
    // Optional: the command channel.
    std::optional<std::string> command(const std::string &text) override { return "CMD " + text + "\n"; }

private:
    sc::tracker::stats stats_{{
        .prefix = "line",
        .counters = {{"connects", "Devices that identified themselves"}, {"disconnects", "Their connections that ended"},
                     {"bytes", "Bytes read"}, {"kafka_sent", "Messages handed to Kafka"},
                     {"kafka_failed", "Messages Kafka refused at once"}, {"commands_sent", "Commands sent"},
                     {"rejected", "What wasn't accepted"}},
        .groups = {{.name = "disconnects_by_reason", .label = "reason", .help = "Connections that ended, by why"},
                   {.name = "rejected_by_problem", .label = "problem", .help = "Not accepted, by why"}}}};
};
```

The figures' layout is the brand's: its prefix (`line_*` in `/metrics`), its counters and groups in
the order it wants them. The listener needs the counters `connects`, `disconnects`, `bytes`,
`kafka_sent`, `kafka_failed` and `rejected`, the groups `disconnects_by_reason` (label `reason`) and
`rejected_by_problem` (label `problem`), and `commands_sent` when the brand has a command channel;
the brand adds its own (frames, records, messages by type ...). `stats::problem(name)` counts both
`rejected` and the problem. A group may have a cap (keys past it count as `other`, for keys that
come from the devices) and may leave this minute's count out of `/status`. `extra_json` and
`extra_metrics` add the brand's own lists and gauges after the groups.

### The listener on its own

```cpp
line_protocol brand;
sc::tracker::listener_settings how;
how.endpoints = std::string{"0.0.0.0:6000"};
how.max_input = 8192; // bytes waiting on a connection; more closes it

sc::tracker::listener devices{how, brand, [](const std::string &key, const std::string &value) {
    return producer_send(key, value); // false: counted as kafka_failed
}, std::make_shared<sc::tracker::redis_commands>(sc::tracker::redis_settings{
    .servers = "redis.example.com:6379", .prefix = "lnc:", .done = "lnc:done"})};
std::thread serving{[&] { devices.run(); }};
devices.wait_until_running();
// devices.devices(), devices.connections_by_port(), devices.stats().json(), devices.rescan("<imei>") ...
devices.stop();
serving.join();
```

When a device identifies itself the listener publishes the brand's connect event (keyed by the
IMEI) and sends the commands waiting for it; each connection's tick (`tick`, 5 s) reads them again
every `command_check`, or at once after `rescan()` / `rescan(imei)`, and sends a probe (one of
`probe`, at random) after each silence in `probe_after`. When the connection ends it publishes the
disconnect event with the close reason (`peer`, `idle`, `closed` ...), only for a device that
identified itself. `last_activity()` is when a tick last ran: the watchdog's sign of life.

`redis_commands` keeps a device's commands in the hash `<prefix><imei>` (id -> text): a sent
command is taken off and its id set in the `done` hash. One client, made when first needed; after a
failure it waits 30 s before trying again, and `last_error()` says why for `/status`.

### The service

```cpp
const sc::params args{argc, argv, {/* name, version, --config */}};
const sc::config conf{args.as<std::string>("config"), sc::tracker::config_structure({
    .endpoints = "0.0.0.0:6000", .brokers = "kafka.example.com:9092", .topic = "line_topic",
    .client_id = "line-listener", .rest_endpoint = "0.0.0.0:8100"})};
auto how = sc::tracker::listener_settings_from(conf);
how.max_input = 8192;
line_protocol brand;
return sc::tracker::serve(conf, brand, how, {
    .name = "line-listener", .version = "1.0.0", .title = "Line listener", .about = "Line devices",
    .status_help = "The figures", .devices_help = "Connected devices that identified themselves",
    .progress_counter = "kafka_sent", .progress_noun = "messages"});
```

`config_structure()` gives the configuration's JSON Schema for `sc::config`:

| Section | Keys |
|---|---|
| `[listener]` | `endpoints`, `idle_timeout_s` (900), `threads` (0: one a CPU), `max_connections` (50000), and the brand's `listener_keys` |
| `[kafka]` | `brokers`, `topic`, `client_id`, the brand's `kafka_keys`, `security_protocol` (plaintext, ssl, sasl_plaintext, sasl_ssl), `sasl_mechanism` (SCRAM-SHA-512), `sasl_username`, `sasl_password`, `sasl_password_file`, `ssl_ca_location` |
| `[redis]` | with `commands`: `servers` (empty: no commands), `password`, `prefix`, `done` |
| `[commands]` | with `commands`: `check_s` (300), `probe`, `probe_after_s` |
| `[rest]` | `endpoint` (empty: none); with `commands` also `user` (admin) and `password` (empty: no POST routes) |
| `[log]` | `level` (syslog's numbering, 3), `progress_s` (60) |

`serve()` runs until SIGTERM or SIGINT: the Kafka producer, the listener, the REST interface
(`GET /status`, `GET /metrics`; with commands `POST /commands/rescan[?imei=]` behind the admin
login; the brand's own routes through `routes`), `READY=1` to systemd, then the progress line at
least every `progress_s` (sooner after many frames), each systemd's watchdog heartbeat unless
devices are connected and no tick ran for 2 minutes. `also_send` sends each message somewhere else
too (a legacy topic). It returns 0 after a clean stop and 1 when it can't start.
`notify_systemd()` writes to `$NOTIFY_SOCKET` itself (no libsystemd); outside systemd it does nothing.

## Build and test

`scripts/install.sh` builds, tests and installs; `scripts/deploy.sh <server>` builds the packages
on a build server. The tests run a made-up line protocol over loopback (`tests/fake.h`). Licence:
Apache 2.0.
