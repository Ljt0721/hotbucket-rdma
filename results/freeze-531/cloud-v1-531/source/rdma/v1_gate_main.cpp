// Timed replay of v1 plans made from counts of different ages, with and without a cost gate, on sixteen memory services.
// Every arm forecasts, ranks, places and installs its copies inside the timed region and then serves the
// same mixed batches. The arms are interleaved within each demand window.
#include "hotbucket/rdma_replication.hpp"
#include "v1_models.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

using namespace hotbucket;
namespace {
using Clock = std::chrono::steady_clock;
double Ms(Clock::time_point a, Clock::time_point b) { return std::chrono::duration<double, std::milli>(b - a).count(); }
void Require(bool ok, const std::string& why) { if (!ok) throw std::runtime_error(why); }
std::uint64_t Mix(std::uint64_t& s) {   // splitmix64
    std::uint64_t z = (s += 0x9e3779b97f4a7c15ULL);
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL; z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL; return z ^ (z >> 31);
}
struct Args {
    std::string mode, input, models, out, bind_ip, transport = "rdma"; std::vector<std::pair<std::string, std::uint16_t>> endpoints;
    std::size_t port = 0, node = 0, nodes = 16, buckets = 0, value_bytes = 16, machines = 3, shift = 0; double delay_us = 0;
};
Args Parse(int n, char** v) {
    Require(n >= 2, "usage: server|run"); Args a; a.mode = v[1];
    for (int i = 2; i + 1 < n; i += 2) {
        const std::string k = v[i], x = v[i + 1];
        if (k == "--input") a.input = x; else if (k == "--models") a.models = x; else if (k == "--out") a.out = x;
        else if (k == "--bind-ip") a.bind_ip = x; else if (k == "--transport") a.transport = x;
        else if (k == "--port") a.port = std::stoul(x); else if (k == "--node-id") a.node = std::stoul(x);
        else if (k == "--nodes") a.nodes = std::stoul(x); else if (k == "--buckets") a.buckets = std::stoul(x);
        else if (k == "--value-bytes") a.value_bytes = std::stoul(x); else if (k == "--machines") a.machines = std::stoul(x);
        else if (k == "--shift") a.shift = std::stoul(x); else if (k == "--delay-us") a.delay_us = std::stod(x);
        else if (k == "--endpoint") { const auto c = x.find(':'); Require(c != std::string::npos, "endpoint"); a.endpoints.emplace_back(x.substr(0, c), static_cast<std::uint16_t>(std::stoul(x.substr(c + 1)))); }
        else throw std::runtime_error("unknown option " + k);
    }
    Require(n % 2 == 0, "options need values"); return a;
}
struct RdmaEndpoint : KvEndpoint {
    RdmaReplicaSession session;
    RdmaEndpoint(const std::string& ip, std::uint16_t port, std::size_t node) : session(ip, port, node, kKvMaxMessageBytes, RdmaService::KeyValue) {}
    KvMessage Call(const KvMessage& q) override { return session.CallKv(q).response; }
};
struct LocalEndpoint : KvEndpoint {     // functional test only, never used for a reported time
    KvMemoryStore store; double delay;
    LocalEndpoint(std::size_t node, std::size_t nodes, std::size_t buckets, double us) : store(node, nodes, buckets), delay(us) {}
    KvMessage Call(const KvMessage& q) override {
        if (delay > 0) std::this_thread::sleep_for(std::chrono::duration<double, std::micro>(delay));
        return DecodeKvMessage(EncodeKvMessage(store.Execute(DecodeKvMessage(EncodeKvMessage(q)))));
    }
};
// One persistent thread per memory service; a batch ends when every service has finished its queue.
class Workers {
public:
    explicit Workers(std::vector<std::unique_ptr<KvEndpoint>>& e) : endpoints_(e), state_(e.size()) {
        for (std::size_t n = 0; n < e.size(); ++n) threads_.emplace_back([this, n] { Loop(n); });
    }
    ~Workers() { for (auto& s : state_) { std::lock_guard<std::mutex> g(s.m); s.stop = true; s.cv.notify_one(); } for (auto& t : threads_) t.join(); }
    struct Item { KvMessage request, response; };
    std::vector<Item>& queue(std::size_t n) { return state_[n].items; }
    double busy_ms(std::size_t n) const { return state_[n].busy; }
    double Run() {
        std::size_t active = 0; for (auto& s : state_) active += !s.items.empty();
        { std::lock_guard<std::mutex> g(done_m_); left_ = active; }
        const auto began = Clock::now();
        for (auto& s : state_) if (!s.items.empty()) { std::lock_guard<std::mutex> g(s.m); s.go = true; s.cv.notify_one(); }
        std::unique_lock<std::mutex> g(done_m_); done_cv_.wait(g, [&] { return left_ == 0; });
        const auto elapsed = Ms(began, Clock::now());
        for (auto& s : state_) if (s.error) std::rethrow_exception(s.error);
        return elapsed;
    }
private:
    struct State { std::mutex m; std::condition_variable cv; bool go{}, stop{}; std::vector<Item> items; std::exception_ptr error; double busy{}; };
    void Loop(std::size_t n) {
        auto& s = state_[n];
        for (;;) {
            { std::unique_lock<std::mutex> g(s.m); s.cv.wait(g, [&] { return s.go || s.stop; }); if (s.stop) return; s.go = false; }
            const auto began = Clock::now();
            try { for (auto& item : s.items) item.response = endpoints_[n]->Call(item.request); } catch (...) { s.error = std::current_exception(); }
            s.busy = Ms(began, Clock::now());
            { std::lock_guard<std::mutex> g(done_m_); if (--left_ == 0) done_cv_.notify_one(); }
        }
    }
    std::vector<std::unique_ptr<KvEndpoint>>& endpoints_; std::vector<State> state_; std::vector<std::thread> threads_;
    std::mutex done_m_; std::condition_variable done_cv_; std::size_t left_{};
};
constexpr int B = 256, kMaxArms = 13, kPast = 27;
enum Model { kNone, kLast, kFeedForward, kLstm };
// lag: age of the newest counts in windows of 30 s. gate: keep only the first copies that are expected to repay themselves.
struct Arm { const char* name; Model model; int lag; bool gate; };
const Arm kArm[] = {{"none", kNone, 0, false}, {"last_1", kLast, 1, false}, {"last_5", kLast, 5, false}, {"last_10", kLast, 10, false}, {"last_20", kLast, 20, false},
                    {"ff_5", kFeedForward, 5, false}, {"ff_10", kFeedForward, 10, false}, {"ff_20", kFeedForward, 20, false},
                    {"lstm_5", kLstm, 5, false}, {"lstm_10", kLstm, 10, false}, {"lstm_20", kLstm, 20, false},
                    {"last_1_gate", kLast, 1, true}, {"ff_20_gate", kFeedForward, 20, true}, {"lstm_20_gate", kLstm, 20, true}, {"last_20_gate", kLast, 20, true}};
constexpr int kArmCount = static_cast<int>(sizeof kArm / sizeof kArm[0]);
// past[i] and past_writes[i] hold the counts of window t - 27 + i. An arm may read only the entries up to t - lag.
struct Window { std::int32_t t, pad0; std::int32_t reads[B], writes[B], past[kPast * B], past_writes[kPast * B]; std::int32_t order[kMaxArms]; std::int32_t pad1; };
struct Header { std::uint64_t seed; double request_ms, copy_ms, scale, rate; std::int32_t entities, count, arms, pad; std::int32_t node_of[B]; };
struct Input : Header { std::vector<Window> windows; };
Input ReadInput(const std::string& path) {
    std::ifstream in(path, std::ios::binary); Require(static_cast<bool>(in), "cannot open input"); char magic[8]; Input r;
    in.read(magic, 8); Require(std::memcmp(magic, "V2TIMED1", 8) == 0, "bad input"); in.read(reinterpret_cast<char*>(static_cast<Header*>(&r)), sizeof(Header));
    Require(static_cast<bool>(in) && r.count > 0 && r.arms > 0 && r.arms <= kMaxArms, "bad header"); static_assert(sizeof(Header) == 8 + 32 + 16 + 4 * B, "packing");
    static_assert(sizeof(Window) == 8 + 4 * (2 * B + 2 * kPast * B) + 4 * (kMaxArms + 1), "packing"); r.windows.resize(static_cast<std::size_t>(r.count));
    in.read(reinterpret_cast<char*>(r.windows.data()), static_cast<std::streamsize>(sizeof(Window) * r.windows.size())); Require(static_cast<bool>(in), "short input");
    for (const auto& w : r.windows) for (int i = 0; i < r.arms; ++i) Require(w.order[i] >= 0 && w.order[i] < kArmCount, "unknown arm");
    return r;
}
struct Copy { std::uint32_t bucket; std::size_t target; };
std::vector<Copy> Plan(const std::vector<double>& p, const Input& in, std::size_t nodes, std::size_t slots) {
    std::vector<double> load(nodes); std::vector<int> rank(B);
    for (int b = 0; b < B; ++b) { rank[static_cast<std::size_t>(b)] = b; load[static_cast<std::size_t>(in.node_of[b])] += std::max(0.0, p[static_cast<std::size_t>(b)]); }
    std::partial_sort(rank.begin(), rank.begin() + static_cast<std::ptrdiff_t>(slots), rank.end(), [&](int a, int b) { const double x = p[static_cast<std::size_t>(a)], y = p[static_cast<std::size_t>(b)]; return x > y || (x == y && a < b); });
    std::vector<Copy> out;
    for (std::size_t k = 0; k < slots; ++k) {
        const auto b = static_cast<std::size_t>(rank[k]); const auto home = static_cast<std::size_t>(in.node_of[b]); const double half = std::max(0.0, p[b]) / 2;
        load[home] -= half; std::size_t best = nodes;
        for (std::size_t n = 0; n < nodes; ++n) if (n != home && (best == nodes || load[n] < load[best])) best = n;
        load[best] += half; out.push_back({static_cast<std::uint32_t>(b), best});
    }
    return out;
}
// Cost gate: how many of the ordered copies are worth their price? The relief of the busiest service is estimated with the
// forecast reads and the last observed writes, scaled to a relief per batch, and priced with earlier unit costs.
void Gate(std::vector<Copy>& plan, const std::vector<double>& p, const std::int32_t* seen, const std::int32_t* writes, const Input& in, std::size_t nodes) {
    double sum = 0, seen_sum = 0; for (int b = 0; b < B; ++b) { sum += std::max(0.0, p[static_cast<std::size_t>(b)]); seen_sum += seen[b]; }
    const double volume = sum > 0 ? in.rate * seen_sum / sum : 0; std::vector<double> load(nodes);
    for (int b = 0; b < B; ++b) load[static_cast<std::size_t>(in.node_of[b])] += volume * std::max(0.0, p[static_cast<std::size_t>(b)]) + in.rate * writes[b];
    const double before = *std::max_element(load.begin(), load.end()); double best = 0; std::size_t keep = 0;
    for (std::size_t k = 0; k < plan.size(); ++k) {
        const double half = volume * std::max(0.0, p[plan[k].bucket]) / 2; load[static_cast<std::size_t>(in.node_of[plan[k].bucket])] -= half; load[plan[k].target] += half + in.rate * writes[plan[k].bucket];
        const double net = in.scale * in.request_ms * (before - *std::max_element(load.begin(), load.end())) - static_cast<double>(k + 1) * in.copy_ms;
        if (net > best) { best = net; keep = k + 1; }
    }
    plan.resize(keep);
}
int Run(const Args& a) {
    const auto in = ReadInput(a.input); V1Models models[3]; const int lag_of[3] = {5, 10, 20}; for (int i = 0; i < 3; ++i) models[i].Load(a.models + "/m" + std::to_string(lag_of[i]) + ".bin"); std::filesystem::create_directories(a.out);
    // Renumber the hashed cells so that the store's own rule (bucket id modulo servers) gives the hashed home.
    std::vector<std::uint32_t> id(B); std::vector<std::uint32_t> used(a.nodes);
    for (std::size_t b = 0; b < B; ++b) { const auto h = static_cast<std::size_t>(in.node_of[b]); id[b] = static_cast<std::uint32_t>(h + a.nodes * used[h]++); }
    const std::size_t total = a.nodes * *std::max_element(used.begin(), used.end()); Require(total <= a.buckets, "--buckets is too small for this layout");
    const auto entities = static_cast<std::uint64_t>(in.entities); const auto key = [&](std::size_t b, std::uint64_t e) { return e * a.buckets + id[b]; };
    std::vector<std::unique_ptr<KvEndpoint>> endpoints;
    for (std::size_t n = 0; n < a.nodes; ++n) {
        if (a.transport == "local") endpoints.push_back(std::make_unique<LocalEndpoint>(n, a.nodes, a.buckets, a.delay_us));
        else endpoints.push_back(std::make_unique<RdmaEndpoint>(a.endpoints.at(n).first, a.endpoints.at(n).second, n));
    }
    Workers pool(endpoints);
    const auto clear = [&] { for (std::size_t n = 0; n < a.nodes; ++n) pool.queue(n).clear(); };
    const auto fill = [&](std::uint64_t k, std::uint64_t version, std::vector<std::uint8_t>& v) { v.resize(a.value_bytes); std::uint64_t s = k * 0x100000001b3ULL ^ version, w = 0; for (std::size_t i = 0; i < v.size(); ++i) { if (i % 8 == 0) w = Mix(s); v[i] = static_cast<std::uint8_t>(w >> (8 * (i % 8))); } };
    std::vector<std::uint64_t> version(B * entities); std::uint64_t next_version = 0, generation = 0, epoch = 0;
    const auto write = [&](std::size_t b, std::uint64_t e, std::uint64_t ver, std::uint64_t gen) { KvMessage q; q.op = KvOp::WriteThrough; q.bucket = id[b]; q.key = key(b, e); q.generation = gen; q.records.resize(1); q.records[0].key = q.key; q.records[0].version = ver; fill(q.key, ver, q.records[0].value); return q; };
    // preload, in parallel over the services
    const auto preload = Clock::now(); std::uint64_t loaded = 0; clear();
    for (std::uint64_t e = 0; e < entities; ++e) for (std::size_t b = 0; b < B; ++b) {
        const auto v = ++next_version; version[b * entities + e] = v; pool.queue(static_cast<std::size_t>(in.node_of[b])).push_back({write(b, e, v, 0), {}});
        if (++loaded % 4096 == 0 || loaded == B * entities) { pool.Run(); for (std::size_t n = 0; n < a.nodes; ++n) for (auto& i : pool.queue(n)) Require(i.response.status == KvStatus::Ok, "preload rejected"); clear(); }
    }
    std::cout << "preload_ms=" << Ms(preload, Clock::now()) << "\n";
    std::ofstream windows(a.out + "/windows.csv"), copies(a.out + "/copies.csv"), batches(a.out + "/batches.csv"), calibration(a.out + "/calibration.csv");
    windows << "index,t,position,arm,plan_ms,copy_ms,serve_ms,control_ms,busiest_requests,requests,replica_reads,replica_writes,copies\n" << std::fixed << std::setprecision(4);
    copies << "index,arm,rank,cell,target,ms\n" << std::fixed << std::setprecision(4); batches << "index,arm,ms,busiest_requests,busiest_ms\n" << std::fixed << std::setprecision(4);
    calibration << "stage,active,node,requests,node_ms,batch_ms\n" << std::fixed << std::setprecision(4);
    std::uint64_t probe = in.seed ^ 0x5bd1e995ULL;
    const auto calibrate = [&](const char* stage) {      // how much do services that share a machine slow each other down?
        const auto go = [&](const std::vector<std::size_t>& nodes, const std::string& label) {
            clear();
            for (const auto n : nodes) { std::vector<std::size_t> own; for (std::size_t b = 0; b < B; ++b) if (static_cast<std::size_t>(in.node_of[b]) == n) own.push_back(b);
                for (int i = 0; i < 40; ++i) { const auto b = own[Mix(probe) % own.size()]; KvMessage q; q.op = KvOp::GetPrimary; q.bucket = id[b]; q.key = key(b, Mix(probe) % entities); pool.queue(n).push_back({q, {}}); } }
            const auto ms = pool.Run(); for (const auto n : nodes) { for (auto& i : pool.queue(n)) Require(i.response.status == KvStatus::Ok, "probe rejected"); calibration << stage << ',' << label << ',' << n << ",40," << pool.busy_ms(n) << ',' << ms << '\n'; }
        };
        for (std::size_t n = 0; n < a.nodes; ++n) go({n}, "1");
        for (std::size_t r = 0; r + a.machines <= a.nodes; r += a.machines) { std::vector<std::size_t> one; for (std::size_t m = 0; m < a.machines; ++m) one.push_back(r + m); go(one, "one_per_machine"); }
        std::vector<std::size_t> all; for (std::size_t n = 0; n < a.nodes; ++n) all.push_back(n);
        for (int r = 0; r < 5; ++r) go(all, "all");
    };
    calibrate("before");
    struct Request { std::uint16_t bucket; bool write; std::uint32_t entity; };
    struct Replica { std::size_t target; std::uint64_t generation; bool live; bool second; };
    std::uint64_t verified = 0;
    const auto play = [&](std::size_t index, const Window& w, const std::vector<Request>& requests, int arm, int position, bool record) {
        const auto control = Clock::now(); ++epoch; clear();
        for (std::size_t n = 0; n < a.nodes; ++n) { KvMessage q; q.op = KvOp::AdvanceWindow; q.window = epoch; pool.queue(n).push_back({q, {}}); }
        pool.Run(); for (std::size_t n = 0; n < a.nodes; ++n) Require(pool.queue(n)[0].response.status == KvStatus::Ok, "expiry rejected"); clear();
        const double control_ms = Ms(control, Clock::now());
        // 1. forecast, rank and place
        const auto planning = Clock::now(); std::vector<Copy> plan;
        const Arm& policy = kArm[arm];
        if (policy.model != kNone) {
            static std::vector<float> x; std::vector<double> p(B); const std::int32_t* seen = w.past + (kPast - policy.lag) * B;
            if (policy.model == kLast) for (std::size_t b = 0; b < B; ++b) p[b] = seen[b];
            else { const auto& m = models[std::find(lag_of, lag_of + 3, policy.lag) - lag_of]; V1Models::Features(w.past + (kPast - policy.lag - 7) * B, x); if (policy.model == kFeedForward) m.FeedForward(x, p); else m.Lstm(x, p); }
            plan = Plan(p, in, a.nodes, a.nodes / 2);
            if (policy.gate) Gate(plan, p, seen, w.past_writes + (kPast - policy.lag) * B, in, a.nodes);
        }
        const double plan_ms = Ms(planning, Clock::now());
        // 2. install the copies one after another
        std::vector<Replica> route(B); std::vector<double> each; const auto copying = Clock::now();
        for (const auto& c : plan) {
            const auto began = Clock::now(); KvMessage q; q.op = KvOp::SnapshotBucket; q.bucket = id[c.bucket];
            auto snapshot = endpoints[static_cast<std::size_t>(in.node_of[c.bucket])]->Call(q); Require(snapshot.status == KvStatus::Ok && snapshot.records.size() == entities, "snapshot");
            snapshot.op = KvOp::InstallReplica; snapshot.generation = ++generation; snapshot.expires_after = epoch + 1;
            Require(endpoints[c.target]->Call(snapshot).status == KvStatus::Ok, "install"); route[c.bucket] = {c.target, generation, true, false}; each.push_back(Ms(began, Clock::now()));
        }
        const double copy_ms = Ms(copying, Clock::now());
        // 3. serve the window in mixed batches of 64
        double serve = 0; std::uint64_t busiest_total = 0, replica_reads = 0, replica_writes = 0;
        struct Expect { std::size_t slot; std::uint64_t before; };
        for (std::size_t at = 0; at < requests.size(); at += 64) {
            const auto end = std::min(requests.size(), at + 64); clear();
            std::vector<std::vector<Expect>> expect(a.nodes); std::vector<std::pair<std::size_t, std::uint64_t>> wrote;
            for (auto i = at; i < end; ++i) {
                const auto& r = requests[i]; const std::size_t b = r.bucket, home = static_cast<std::size_t>(in.node_of[b]), slot = b * entities + r.entity; auto& to = route[b];
                if (r.write) {
                    const auto v = ++next_version; pool.queue(home).push_back({write(b, r.entity, v, 0), {}}); expect[home].push_back({slot, 0});
                    if (to.live) { pool.queue(to.target).push_back({write(b, r.entity, v, to.generation), {}}); expect[to.target].push_back({slot, 0}); ++replica_writes; }
                    wrote.emplace_back(slot, v);
                } else {
                    const bool second = to.live && to.second; to.second = !to.second; KvMessage q; q.bucket = id[b]; q.key = key(b, r.entity);
                    q.op = second ? KvOp::GetReplica : KvOp::GetPrimary; if (second) { q.generation = to.generation; ++replica_reads; }
                    const auto n = second ? to.target : home; pool.queue(n).push_back({std::move(q), {}}); expect[n].push_back({slot, version[slot]});
                }
            }
            std::size_t busiest = 0; for (std::size_t n = 1; n < a.nodes; ++n) if (pool.queue(n).size() > pool.queue(busiest).size()) busiest = n;
            const auto depth = pool.queue(busiest).size(); const double ms = pool.Run(); serve += ms; busiest_total += depth;
            if (record) batches << index << ',' << kArm[arm].name << ',' << ms << ',' << depth << ',' << pool.busy_ms(busiest) << '\n';
            // Outside the timer: a read must return the last completed write, or a write of the same batch, byte for byte.
            static std::vector<std::uint8_t> value;
            for (std::size_t n = 0; n < a.nodes; ++n) for (std::size_t i = 0; i < pool.queue(n).size(); ++i) {
                const auto& item = pool.queue(n)[i]; Require(item.response.status == KvStatus::Ok, "request rejected"); if (item.request.op == KvOp::WriteThrough) continue;
                Require(item.response.records.size() == 1, "read without record"); const auto& got = item.response.records[0]; const auto& e = expect[n][i];
                bool ok = got.version == e.before; for (const auto& u : wrote) ok = ok || (u.first == e.slot && u.second == got.version);
                fill(item.request.key, got.version, value); Require(ok && got.value == value, "stale or corrupt read"); ++verified;
            }
            for (const auto& u : wrote) version[u.first] = u.second;
        }
        clear(); if (!record) return;
        windows << index << ',' << w.t << ',' << position << ',' << kArm[arm].name << ',' << plan_ms << ',' << copy_ms << ',' << serve << ',' << control_ms << ',' << busiest_total << ',' << requests.size() << ',' << replica_reads << ',' << replica_writes << ',' << plan.size() << '\n';
        for (std::size_t k = 0; k < plan.size(); ++k) copies << index << ',' << kArm[arm].name << ',' << k << ',' << plan[k].bucket << ',' << plan[k].target << ',' << each[k] << '\n';
    };
    for (std::size_t index = 0; index < in.windows.size(); ++index) {
        const auto& w = in.windows[index]; std::vector<Request> requests;
        for (std::size_t b = 0; b < B; ++b) { for (int i = 0; i < w.reads[b]; ++i) requests.push_back({static_cast<std::uint16_t>(b), false, 0}); for (int i = 0; i < w.writes[b]; ++i) requests.push_back({static_cast<std::uint16_t>(b), true, 0}); }
        std::uint64_t s = in.seed * 1000003ULL + static_cast<std::uint64_t>(w.t);
        for (std::size_t i = requests.size(); i > 1; --i) std::swap(requests[i - 1], requests[Mix(s) % i]);
        for (auto& r : requests) r.entity = static_cast<std::uint32_t>(Mix(s) % entities);
        if (index == 0) for (const int arm : {0, 10}) play(0, w, requests, arm, -1, false);     // warm-up, not recorded
        for (int position = 0; position < in.arms; ++position) play(index, w, requests, w.order[position], position, true);
        if ((index + 1) % 10 == 0) { std::cout << "windows_done=" << index + 1 << std::endl; }
    }
    calibrate("after");
    windows.flush(); copies.flush(); batches.flush(); calibration.flush(); Require(windows && copies && batches && calibration, "cannot write results");
    std::cout << "verified_reads=" << verified << "\nfailures=0\nrun_complete=1" << std::endl; return 0;
}
}
int main(int n, char** v) {
    try {
        const auto a = Parse(n, v);
        if (a.mode == "server") { RunRdmaKvServer(static_cast<std::uint16_t>(a.port), a.node, a.nodes, a.buckets, 768U * 1024U * 1024U, a.bind_ip); return 0; }
        Require(a.mode == "run" && a.nodes >= 2 && a.nodes <= 64 && (a.transport == "local" || a.endpoints.size() == a.nodes), "bad mode or endpoints"); return Run(a);
    } catch (const std::exception& e) { std::cerr << "error: " << e.what() << std::endl; return 1; }
}
