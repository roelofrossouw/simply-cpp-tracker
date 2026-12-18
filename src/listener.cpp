#include <sc/tracker/listener.h>

#include <any>
#include <random>

namespace sc::tracker {
    std::int64_t now_ms() {
        return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
    }

    std::optional<std::string> protocol::command(const std::string &) {
        return std::nullopt;
    }

    // One connection's state, in its context() (a shared_ptr: std::any copies): only its handlers touch it.
    struct connection_state {
        std::unique_ptr<tracker::session> session;
        tracker::peer who;
        bool identified = false;
        std::map<std::string, std::string> commands;  // waiting to be sent, id -> text
        std::chrono::steady_clock::time_point last_data;
        std::chrono::steady_clock::time_point last_check{};
        std::uint64_t generation = 0;                 // the rescan it last read for
        std::size_t probes = 0;                       // probes sent since the last data
    };

    namespace {
        connection_state &state_of(sc::tcp::connection &c) {
            return *std::any_cast<std::shared_ptr<connection_state> &>(c.context());
        }
    }

    bool link::send(const std::string_view bytes) {
        return connection_.send(bytes);
    }

    void link::close() {
        connection_.close();
    }

    void link::identify(const std::string &imei) {
        owner_.identify(connection_, state_, imei);
    }

    bool link::identified() const {
        return state_.identified;
    }

    void link::publish(const std::string &key, const std::string &value) {
        owner_.publish(key, value);
    }

    void link::data() {
        state_.last_data = std::chrono::steady_clock::now();
        state_.probes = 0;
    }

    const peer &link::who() const {
        return state_.who;
    }

    tracker::stats &link::stats() const {
        return owner_.stats_;
    }

    listener::listener(listener_settings how, protocol &speaks, publisher publish, std::shared_ptr<command_store> commands)
        : settings_(std::move(how)), protocol_(speaks), publish_(std::move(publish)), commands_(std::move(commands)),
          stats_(speaks.stats()), connects_(stats_.counter("connects")), disconnects_(stats_.counter("disconnects")),
          bytes_(stats_.counter("bytes")), kafka_sent_(stats_.counter("kafka_sent")), kafka_failed_(stats_.counter("kafka_failed")),
          commands_sent_(stats_.find_counter("commands_sent")), disconnect_reasons_(stats_.group("disconnects_by_reason")) {
        (void) stats_.counter("rejected");
        (void) stats_.group("rejected_by_problem");
        server_ = std::make_unique<sc::tcp::server>(
            settings_.endpoints,
            sc::tcp::handlers{
                .connected = [this](sc::tcp::connection &c) { on_connected(c); },
                .received = [this](sc::tcp::connection &c, const std::string_view input) { return on_received(c, input); },
                .tick = [this](sc::tcp::connection &c) { on_tick(c); },
                .disconnected = [this](sc::tcp::connection &c, const sc::tcp::close_reason reason) { on_disconnected(c, reason); },
            },
            sc::tcp::server_options{.threads = settings_.threads, .idle_timeout = settings_.idle_timeout, .tick = settings_.tick,
                                   .max_connections = settings_.max_connections, .max_input = settings_.max_input});
    }

    listener::~listener() = default;

    void listener::run() {
        server_->run();
    }

    void listener::stop() {
        server_->stop();
    }

    bool listener::wait_until_running(const std::chrono::milliseconds timeout) {
        return server_->wait_until_running(timeout);
    }

    std::vector<sc::ip_endpoint> listener::listening() const {
        return server_->listening();
    }

    sc::tcp::server_stats listener::server_stats() const {
        return server_->stats();
    }

    std::map<int, std::size_t> listener::connections_by_port() const {
        std::map<int, std::size_t> out;
        for (const auto &endpoint: server_->listening()) out[endpoint.port] = 0;
        for (const auto &c: server_->connections()) ++out[c->local().port];
        return out;
    }

    std::size_t listener::devices() const {
        return devices_.load();
    }

    void listener::rescan() {
        ++generation_;
    }

    void listener::rescan(const std::string &imei) {
        const std::lock_guard lock{wanted_mutex_};
        wanted_.insert(imei);
    }

    void listener::publish(const std::string &key, const std::string &value) {
        if (publish_(key, value)) kafka_sent_.add();
        else kafka_failed_.add();
    }

    void listener::on_connected(sc::tcp::connection &c) {
        auto state = std::make_shared<connection_state>();
        state->session = protocol_.open();
        state->who = {{}, c.local(), c.remote()};
        state->last_data = std::chrono::steady_clock::now();
        state->generation = generation_.load();
        c.context() = std::move(state);
    }

    std::size_t listener::on_received(sc::tcp::connection &c, const std::string_view input) {
        auto &state = state_of(c);
        link to{*this, c, state};
        const auto used = state.session->received(to, input);
        bytes_.add(used); // what was consumed: the rest comes back with more
        return used;
    }

    void listener::identify(sc::tcp::connection &c, connection_state &state, const std::string &imei) {
        if (state.identified) return;
        state.identified = true;
        state.who.imei = imei;
        ++devices_;
        connects_.add();
        publish(imei, protocol_.connect_event(state.who, now_ms()));
        if (commands_on()) { // what waited while it was away, at once
            state.commands = commands_->waiting(imei);
            state.last_check = std::chrono::steady_clock::now();
            send_commands(c, state);
        }
    }

    bool listener::send_command(sc::tcp::connection &c, const std::string &text) {
        const auto bytes = protocol_.command(text);
        if (!bytes || !c.send(*bytes)) return false;
        if (commands_sent_) commands_sent_->add();
        return true;
    }

    void listener::send_commands(sc::tcp::connection &c, connection_state &state) {
        for (auto it = state.commands.begin(); it != state.commands.end();) {
            if (!send_command(c, it->second)) return; // closed: they stay in the store for next time
            if (commands_) commands_->sent(state.who.imei, it->first);
            it = state.commands.erase(it);
        }
    }

    void listener::on_tick(sc::tcp::connection &c) {
        last_activity_ = std::chrono::steady_clock::now().time_since_epoch().count();
        auto &state = state_of(c);
        if (!state.identified) return;
        const auto now = std::chrono::steady_clock::now();

        if (commands_on()) {
            bool wanted = false;
            {
                const std::lock_guard lock{wanted_mutex_};
                wanted = wanted_.erase(state.who.imei) > 0;
            }
            const auto generation = generation_.load();
            if (wanted || generation != state.generation || now - state.last_check >= settings_.command_check) {
                state.generation = generation;
                state.last_check = now;
                for (auto &[id, text]: commands_->waiting(state.who.imei)) state.commands.emplace(id, text);
            }
            send_commands(c, state);
        }

        // A probe, at random from the list, after each silence in probe_after (Teltonika's getparam
        // at 11 and 22 minutes, as the old Listener did).
        if (!settings_.probe.empty() && state.probes < settings_.probe_after.size() && now - state.last_data >= settings_.probe_after[state.probes]) {
            thread_local std::mt19937 random{std::random_device{}()};
            const auto &command = settings_.probe[std::uniform_int_distribution<std::size_t>{0, settings_.probe.size() - 1}(random)];
            (void) send_command(c, command);
            ++state.probes;
        }
    }

    void listener::on_disconnected(sc::tcp::connection &c, const sc::tcp::close_reason reason) {
        auto &state = state_of(c);
        const std::string why{sc::tcp::close_reason_name(reason)};
        disconnect_reasons_.add(why);
        if (!state.identified) return; // never said who it was: nothing to tell
        --devices_;
        disconnects_.add();
        publish(state.who.imei, protocol_.disconnect_event(state.who, now_ms(), why));
    }
}
