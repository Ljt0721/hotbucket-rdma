#include <cmath>
#include <thread>
#include "hotbucket/rdma_replication.hpp"
#include "hotbucket/entity_memory.hpp"
#include "hotbucket/shared_forecast_rule.hpp"

#include <arpa/inet.h>
#include <algorithm>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <limits>
#include <map>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>

using namespace hotbucket;
namespace {
using Clock = std::chrono::steady_clock;
double Ms(Clock::time_point start) { return std::chrono::duration<double, std::milli>(Clock::now() - start).count(); }
void Require(bool value, const std::string& message) { if (!value) throw std::runtime_error(message); }
std::size_t Number(const std::string& value) {
    if (value.empty() || value.find_first_not_of("0123456789") != std::string::npos) throw std::invalid_argument("expected nonnegative integer");
    const auto n = std::stoull(value);
    if (n > std::numeric_limits<std::size_t>::max()) throw std::out_of_range("integer overflow");
    return static_cast<std::size_t>(n);
}
struct Options {
    std::string admission="gate";
    std::size_t pad_kib=0;
    std::string mode, server = "192.0.2.10", trace, output = "results/remote-kv", policy = "no-action";
    std::size_t nodes = 5, buckets = 16, node = 0, port = 7800, threshold = 20;
    std::size_t read_batch_size = 1;
    std::size_t first_decision = 1, last_decision = std::numeric_limits<std::size_t>::max();
    std::string forecast_file;
    bool route_aware_load = false;
    bool coalesce_reads = false, physical_load = false;
    std::vector<std::pair<std::string, std::uint16_t>> endpoints;
    std::string bind_ip;
    SharedRuleConfig rule;
};
Options Parse(int argc, char** argv) {
    if (argc < 2) throw std::invalid_argument("use server, verify or replay");
    Options q; q.mode = argv[1];
    for (int i = 2; i < argc; ++i) {
        const std::string name = argv[i];
        if (i + 1 == argc) throw std::invalid_argument("missing option value: " + name);
        const std::string value = argv[++i];
        if (name == "--server") q.server = value;
        else if (name == "--bind-ip") q.bind_ip = value;
        else if (name == "--endpoint") {
            const auto split = value.find(':');
            const auto ip = value.substr(0, split);
            in_addr address{};
            Require(split != std::string::npos && inet_pton(AF_INET, ip.c_str(), &address) == 1,
                    "endpoint must be IPv4:port");
            const auto port = Number(value.substr(split + 1));
            Require(port > 0 && port <= 65535, "invalid endpoint port");
            const auto endpoint = std::make_pair(ip, static_cast<std::uint16_t>(port));
            Require(std::find(q.endpoints.begin(), q.endpoints.end(), endpoint) == q.endpoints.end(),
                    "duplicate endpoint");
            q.endpoints.push_back(endpoint);
        }
        else if (name == "--trace") q.trace = value;
        else if (name == "--output-dir") q.output = value;
        else if (name == "--policy") q.policy = value;
        else if (name == "--nodes") q.nodes = Number(value);
        else if (name == "--buckets") q.buckets = Number(value);
        else if (name == "--node-id") q.node = Number(value);
        else if (name == "--port-base" || name == "--port") q.port = Number(value);
        else if (name == "--copy-threshold") q.threshold = Number(value);
        else if (name == "--first-decision") q.first_decision = Number(value);
        else if (name == "--last-decision") q.last_decision = Number(value);
        else if (name == "--read-batch-size") q.read_batch_size = Number(value);
        else if (name == "--forecast-file") q.forecast_file = value;
        else if (name == "--read-cost-ms") q.rule.read_ms = std::stod(value);
        else if (name == "--write-cost-ms") q.rule.write_ms = std::stod(value);
        else if (name == "--admission") q.admission=value;
        else if (name == "--pad-kib") q.pad_kib = Number(value);
        else if (name == "--gate-enabled") q.rule.gate_enabled = Number(value) != 0;
        else if (name == "--copy-cost-ms") q.rule.copy_ms = std::stod(value);
        else if (name == "--forecast-min-gets") q.rule.forecast_min_gets = std::stod(value);
        else if (name == "--route-aware-load") {
            Require(value == "0" || value == "1", "route-aware-load must be 0 or 1");
            q.route_aware_load = value == "1";
        }
        else if (name == "--coalesce-reads" || name == "--physical-load") {
            Require(value == "0" || value == "1", "read optimization flags must be 0 or 1");
            if (name == "--coalesce-reads") q.coalesce_reads = value == "1";
            else q.physical_load = value == "1";
        }
        else throw std::invalid_argument("unknown option: " + name);
    }
    if (!q.nodes || q.nodes > 64 || !q.buckets || q.buckets > 65536 || q.node >= q.nodes ||
        !q.port || q.port > 65535 || (q.endpoints.empty() && q.mode != "server" && q.port > 65536 - q.nodes) || !q.threshold) throw std::invalid_argument("invalid cluster dimensions/port");
    Require(q.endpoints.empty() || (q.mode != "server" && q.endpoints.size() == q.nodes),
            "supply one endpoint per node in node-ID order");
    Require(q.bind_ip.empty() || q.mode == "server", "bind-ip is a server option");
    if (q.policy != "no-action" && q.policy != "reactive-copy" && q.policy != "reactive-matched" && q.policy != "shared-forecast") throw std::invalid_argument("unsupported remote policy");
    Require(q.first_decision <= q.last_decision, "invalid decision interval");
    q.rule.nodes = q.nodes; q.rule.threshold = static_cast<double>(q.threshold);
    if (q.policy == "shared-forecast" && q.forecast_file.empty()) throw std::invalid_argument("forecast file required");
    if (!q.read_batch_size || q.read_batch_size > 1024) throw std::invalid_argument("read batch size must be 1..1024");
    Require(!q.physical_load || q.coalesce_reads, "physical-load requires coalesce-reads");
    return q;
}
const char* OpName(KvOp op) {
    switch (op) {
        case KvOp::Create: return "CREATE";
        case KvOp::GetPrimary: return "GET_PRIMARY";
        case KvOp::Update: return "UPDATE";
        case KvOp::Delete: return "DELETE";
        case KvOp::SnapshotBucket: return "SNAPSHOT";
        case KvOp::InstallReplica: return "INSTALL";
        case KvOp::GetReplica: return "GET_REPLICA";
        case KvOp::DropReplica: return "DROP";
        case KvOp::AdvanceWindow: return "WINDOW";
    }
    throw std::invalid_argument("unknown KV operation");
}
struct NetworkEndpoint : KvEndpoint {
    RdmaReplicaSession session;
    std::size_t node, calls{}, sent{}, received{}, installs{}, drops{}, replica_gets{};
    std::ostream& log;
    std::mutex& log_mutex;
    Clock::time_point epoch;
    NetworkEndpoint(const Options& q, std::size_t id, std::ostream& output, std::mutex& mutex, Clock::time_point origin)
        : session(q.endpoints.empty() ? q.server : q.endpoints.at(id).first,
                  q.endpoints.empty() ? static_cast<std::uint16_t>(q.port + id) : q.endpoints.at(id).second, id,
                  kKvMaxMessageBytes, RdmaService::KeyValue), node(id), log(output), log_mutex(mutex), epoch(origin) {}
    KvMessage Call(const KvMessage& request) override {
        const auto started_ms = Ms(epoch);
        const auto result = session.CallKv(request);
        const auto finished_ms = Ms(epoch);
        ++calls; sent += result.request_bytes; received += result.response_bytes;
        installs += request.op == KvOp::InstallReplica && result.response.status == KvStatus::Ok;
        drops += request.op == KvOp::DropReplica && result.response.status == KvStatus::Ok;
        replica_gets += request.op == KvOp::GetReplica && result.response.status == KvStatus::Ok;
        const std::lock_guard<std::mutex> guard(log_mutex);
        log << node << ',' << result.sequence << ',' << OpName(request.op) << ',' << request.key << ','
            << request.bucket << ',' << static_cast<unsigned>(result.response.status) << ','
            << result.request_bytes << ',' << result.response_bytes << ',' << result.write_completion_ms
            << ',' << result.end_to_end_ms << ',' << started_ms << ',' << finished_ms << '\n';
        return result.response;
    }
};
struct TraceOp { std::size_t index{}, window{}; std::string op; std::uint64_t key{}; std::vector<std::uint8_t> value; };
std::vector<TraceOp> ReadTrace(const std::string& path) {
    std::ifstream stream(path); Require(static_cast<bool>(stream), "cannot read workload");
    std::string line; std::getline(stream, line);
    if (!line.empty() && line.back() == '\r') line.pop_back();
    Require(line == "index,window,operation,key,value_hex", "unexpected workload schema");
    std::vector<TraceOp> result;
    while (std::getline(stream, line)) {
        if (!line.empty() && line.back() == '\r') line.pop_back();
        std::vector<std::string> fields;
        std::size_t offset = 0, end;
        while ((end = line.find(',', offset)) != std::string::npos) { fields.push_back(line.substr(offset, end - offset)); offset = end + 1; }
        fields.push_back(line.substr(offset));
        Require(fields.size() == 5, "expected five unquoted CSV fields");
        TraceOp op; op.index = Number(fields[0]); op.window = Number(fields[1]); op.op = fields[2]; op.key = Number(fields[3]);
        Require(op.index == result.size() && (result.empty() || op.window >= result.back().window), "unordered workload");
        Require(op.op == "CREATE" || op.op == "GET" || op.op == "UPDATE" || op.op == "DELETE" || op.op == "WINDOW", "invalid workload operation");
        const auto& hex = fields[4]; Require(hex.size() % 2 == 0, "odd hex length");
        const auto digit = [](char c) -> unsigned {
            if (c >= '0' && c <= '9') return static_cast<unsigned>(c - '0');
            if (c >= 'a' && c <= 'f') return static_cast<unsigned>(c - 'a' + 10);
            throw std::invalid_argument("invalid value hex");
        };
        for (std::size_t i = 0; i < hex.size(); i += 2) op.value.push_back(static_cast<std::uint8_t>(digit(hex[i]) * 16 + digit(hex[i + 1])));
        Require(op.value.empty() || op.op == "CREATE" || op.op == "UPDATE", "unexpected request value");
        result.push_back(std::move(op));
    }
    Require(!result.empty(), "empty workload");
    return result;
}

struct ForecastWindow { std::vector<SharedForecast> predictions; double prediction_ms{}; };
std::map<std::size_t, ForecastWindow> ReadForecasts(const std::string& path, std::size_t buckets) {
    std::ifstream input(path); Require(static_cast<bool>(input), "cannot open forecasts");
    std::string line; std::getline(input, line);
    if (!line.empty() && line.back() == '\r') line.pop_back();
    Require(line == "window,bucket,predicted_gets,confidence,prediction_ms", "unexpected forecast schema");
    std::map<std::size_t, ForecastWindow> result;
    while (std::getline(input, line)) {
        std::replace(line.begin(), line.end(), ',', ' ');
        std::istringstream row(line);
        std::size_t window, bucket; double gets, confidence, cost; std::string extra;
        Require(static_cast<bool>(row >> window >> bucket >> gets >> confidence >> cost) && !(row >> extra), "invalid forecast row");
        Require(bucket < buckets && std::isfinite(gets) && gets >= 0 && std::isfinite(confidence) && confidence >= 0 &&
                confidence <= 1 && std::isfinite(cost) && cost >= 0, "invalid forecast values");
        auto& entry = result[window];
        Require(entry.predictions.empty() || entry.prediction_ms == cost, "inconsistent window inference cost");
        Require(std::none_of(entry.predictions.begin(), entry.predictions.end(), [&](const auto& p) { return p.bucket == bucket; }), "duplicate forecast key");
        entry.prediction_ms = cost; entry.predictions.push_back({bucket, gets, confidence});
    }
    return result;
}

std::size_t Verify(RemoteKvCluster& cluster, const Options& q, const std::vector<NetworkEndpoint*>& peers) {
    Require(q.nodes >= 2, "verification requires at least two nodes");
    const auto key = static_cast<std::uint64_t>(q.buckets);
    auto entity = MakeBattlefieldScenario(1).front(); entity.entity_id = key;
    const auto old = SerializeEntity(entity); entity.callsign = "Tank-updated";
    const auto updated = SerializeEntity(entity);
    Require(cluster.Create(key, old) == KvStatus::Ok, "remote CREATE failed");
    std::size_t verified = 0;
    const auto first = cluster.Get(key);
    Require(first.record.value == old, "first remote GET mismatch"); ++verified;
    const auto version = first.record.version;
    Require(cluster.Create(key, old) == KvStatus::Exists, "duplicate CREATE not rejected");
    Require(cluster.Get(key).record.value == old, "remote GET value mismatch"); ++verified;
    cluster.Replicate(0, 1, 3);
    bool replica_read = false;
    for (int i = 0; i < 4; ++i) {
        const auto value = cluster.Get(key); replica_read |= value.replica;
        Require(value.record.value == old, "replicated GET mismatch");
        ++verified;
    }
    Require(replica_read, "no GET reached remote replica");
    for (const auto& read : cluster.GetMany({key, key, key, key})) {
        Require(read.status == KvStatus::Ok && read.record.value == old, "parallel replicated GET mismatch"); ++verified;
    }
    Require(cluster.Update(key, updated, version) == KvStatus::Ok, "remote UPDATE failed");
    for (int i = 0; i < 4; ++i) { Require(cluster.Get(key).record.value == updated, "stale read after UPDATE"); ++verified; }
    KvMessage inspect; inspect.op = KvOp::GetReplica; inspect.bucket = 0; inspect.key = key; inspect.generation = 1;
    Require(peers[1]->Call(inspect).status == KvStatus::ReplicaUnavailable, "invalidated remote bytes still readable");
    for (const auto& read : cluster.GetMany({key, key})) {
        Require(!read.replica && read.record.value == updated, "stale parallel read after UPDATE"); ++verified;
    }
    Require(cluster.Update(key, old, version) == KvStatus::Conflict, "stale version accepted");
    cluster.Replicate(0, 1, 3);
    Require(cluster.Delete(key) == KvStatus::Ok && cluster.Get(key).status == KvStatus::NotFound, "remote DELETE failed");
    inspect.generation = 2;
    Require(peers[1]->Call(inspect).status == KvStatus::ReplicaUnavailable, "deleted entity retained as readable replica");
    Require(cluster.Create(key, updated) == KvStatus::Ok, "recreate failed");
    const auto recreated = cluster.Get(key);
    Require(recreated.record.version > version && recreated.record.value == updated, "ABA version reset"); ++verified;
    cluster.Replicate(0, 1, 2); cluster.AdvanceWindow(1);
    inspect.generation = 3;
    const auto live = peers[1]->Call(inspect);
    Require(live.status == KvStatus::Ok && live.records.size() == 1 && live.records[0].value == updated, "replica expired early"); ++verified;
    cluster.AdvanceWindow(2);
    Require(peers[1]->Call(inspect).status == KvStatus::ReplicaUnavailable, "replica did not physically expire");
    std::vector<std::uint8_t> binary(65536);
    for (std::size_t i = 0; i < binary.size(); ++i) binary[i] = static_cast<std::uint8_t>((i * 131U) & 255U);
    Require(cluster.Update(key, binary) == KvStatus::Ok && cluster.Get(key).record.value == binary, "binary/large value round trip"); ++verified;
    Require(cluster.Update(key + q.buckets, old) == KvStatus::NotFound, "missing UPDATE created an entity");
    std::cout << "verification_passed=1\n";
    return verified;
}
}

int main(int argc, char** argv) {
    try {
        const auto program_started = Clock::now();
        const auto q = Parse(argc, argv);
        if (q.mode == "server") { RunRdmaKvServer(static_cast<std::uint16_t>(q.port), q.node, q.nodes, q.buckets, 256U * 1024U * 1024U, q.bind_ip); return 0; }
        Require(q.mode == "verify" || q.mode == "replay", "unknown mode");
        const auto trace = q.mode == "replay" ? ReadTrace(q.trace) : std::vector<TraceOp>{};
        const auto forecasts = q.policy == "shared-forecast" ? ReadForecasts(q.forecast_file, q.buckets) : std::map<std::size_t, ForecastWindow>{};
        std::filesystem::create_directories(q.output);
        std::ofstream rpc(q.output + "/rpc.csv"), operations(q.output + "/operations.csv"), events(q.output + "/events.csv");
        std::ofstream decisions(q.output + "/decisions.csv");
        Require(rpc && operations && events, "cannot open output files");
        rpc << std::fixed << std::setprecision(6);
        rpc << "node,sequence,operation,key,bucket,status,request_bytes,response_bytes,request_write_ms,rpc_ms,start_ms,finish_ms\n";
        operations << "index,window,operation,key,status,node,replica,version,value_checksum,elapsed_ms,backend_get,read_batch,shared_from_index\n" << std::fixed << std::setprecision(6);
        events << "window,bucket,target,copied_message_bytes,elapsed_ms\n" << std::fixed << std::setprecision(6);
        decisions << "window,applied,bucket,target,predicted_gets,confidence,estimated_benefit_ms,estimated_copy_ms,estimated_net_ms,prediction_ms,weight,samples,relief,life\n" << std::fixed << std::setprecision(6);
        std::vector<std::unique_ptr<KvEndpoint>> endpoints;
        std::vector<NetworkEndpoint*> peers;
        std::mutex rpc_mutex;
        const auto connect_started = Clock::now();
        for (std::size_t node = 0; node < q.nodes; ++node) {
            auto endpoint = std::make_unique<NetworkEndpoint>(q, node, rpc, rpc_mutex, program_started);
            peers.push_back(endpoint.get()); endpoints.push_back(std::move(endpoint));
        }
        const auto setup_ms = Ms(connect_started);
        RemoteKvCluster cluster(q.buckets, std::move(endpoints));
        Require(q.pad_kib<=4096,"padding limit");
        if(q.pad_kib){
            std::vector<std::uint8_t> pad(q.pad_kib*1024,0x5a);
            for(std::size_t i=0;i<q.buckets;++i)
                Require(cluster.Create(1000000000ULL+i,pad)==KvStatus::Ok,"cold preload failed");
        }
        const auto batch_started = Clock::now();
        std::size_t app_ops = 0, copies = 0, verified = 0;
        std::size_t read_batches = 0, max_read_batch = 0;
        std::size_t logical_gets = 0, backend_gets = 0;
        double prediction_charge_ms = 0;
        if (q.mode == "verify") { verified = Verify(cluster, q, peers); copies = 3; }
        else {
            std::map<std::uint64_t, std::vector<std::uint8_t>> oracle;
            std::map<std::uint32_t, std::size_t> recent_gets;
            std::vector<double> offered_gets(q.buckets), offered_puts(q.buckets), node_reads(q.nodes), node_writes(q.nodes);
            std::vector<double> logical_bucket_gets(q.buckets);
            std::vector<std::vector<double>> bucket_node_reads(q.buckets, std::vector<double>(q.nodes));
            bool observed_window = false;
            const bool joint=q.admission=="joint";
            const bool direct=q.admission=="net";
            double net_prediction=0.;
            const bool peak_mode=q.policy=="shared-forecast"; std::vector<std::vector<double>> history;
            struct Observation {std::size_t bucket,node;};
            std::vector<std::vector<Observation>> batches;
            int relief=0;
            const bool adapting=joint || q.admission=="prior" || q.admission=="reuse";
            Require(peak_mode || adapting || q.admission=="two" || q.admission=="gate","unknown admission");
            Require((q.admission=="gate") || (q.read_batch_size>1 && !q.coalesce_reads && q.rule.horizon==3),"requires unmerged batched reads and 3-window TTL");
            struct Pending {std::size_t origin,bucket,group,hits; double expected; bool valid;};
            std::vector<Pending> pending;
            std::vector<double> samples[2], older(q.buckets);
            std::vector<std::size_t> cursor(q.buckets);
            const double priors[2]={0.1422990537024904,0.7026620352144335};
            double admission_weight=1.;std::size_t sample_count=0;

            for (std::size_t position = 0; position < trace.size(); ++position) {
                const auto& op = trace[position];
                const auto started = Clock::now();
                if (op.op == "GET" && q.read_batch_size > 1) {
                    std::vector<std::uint64_t> keys;
                    for (auto i = position; i < trace.size() && keys.size() < q.read_batch_size &&
                         trace[i].op == "GET" && trace[i].window == op.window; ++i) keys.push_back(trace[i].key);
                    if(peak_mode) batches.emplace_back();
                    const auto reads = cluster.GetMany(keys, q.coalesce_reads);
                    const auto batch_elapsed = Ms(started);
                    std::map<std::uint64_t, std::size_t> representatives;
                    ++read_batches; max_read_batch = std::max(max_read_batch, keys.size());
                    for (std::size_t i = 0; i < keys.size(); ++i) {
                        const auto& source = trace[position + i]; const auto& value = reads[i];
                        const auto found = oracle.find(source.key);
                        const auto expected = found == oracle.end() ? KvStatus::NotFound : KvStatus::Ok;
                        Require(value.status == expected, "batched GET returned wrong status at row " + std::to_string(source.index));
                        std::uint32_t checksum = 0;
                        if (value.status == KvStatus::Ok) {
                            Require(value.record.value == found->second, "batched GET differs from byte-exact oracle");
                            checksum = KvChecksum(value.record.value); ++verified;
                        }
                        ++app_ops; ++recent_gets[static_cast<std::uint32_t>(source.key % q.buckets)];
                        ++logical_gets; backend_gets += value.backend_read;
                        ++logical_bucket_gets[source.key % q.buckets];
                        if (!q.physical_load || value.backend_read) {
                            ++offered_gets[source.key % q.buckets]; ++node_reads[value.node];
                            ++bucket_node_reads[source.key % q.buckets][value.node];
                        }
                        if(adapting){
                            const auto key_bucket=source.key%q.buckets;
                            if(cursor[key_bucket]++%2) for(auto& a:pending)
                                if(a.valid && a.bucket==key_bucket) ++a.hits;
                        }
                        if(peak_mode){
                            const auto bucket=source.key%q.buckets;
                            if(!adapting) ++cursor[bucket];
                            batches.back().push_back({bucket,static_cast<std::size_t>(value.node)});
                        }
                        const auto representative = representatives.emplace(source.key, source.index).first->second;
                        operations << source.index << ',' << source.window << ",GET," << source.key << ','
                                   << static_cast<unsigned>(value.status) << ',' << value.node << ',' << value.replica
                                   << ',' << value.record.version << ',' << checksum << ',' << batch_elapsed << ','
                                   << value.backend_read << ',' << op.index << ','
                                   << (q.coalesce_reads ? representative : source.index) << '\n';
                    }
                    position += keys.size() - 1;
                    continue;
                }
                KvStatus status = KvStatus::Ok;
                std::size_t node = (op.key % q.buckets) % q.nodes;
                bool replica = false; std::uint64_t version = 0; std::uint32_t checksum = 0;
                if (op.op == "WINDOW") {
                    cluster.AdvanceWindow(op.window); if(peak_mode && observed_window){history.push_back(logical_bucket_gets);if(history.size()>6)history.erase(history.begin());}
                    while(!pending.empty() && pending.front().origin+3<=op.window){
                        const auto completed=pending.front();
                        auto& recent=samples[completed.group];
                        recent.push_back(std::min(1.,static_cast<double>(completed.hits)/std::max(1e-12,completed.expected)));
                        if(recent.size()>8) recent.erase(recent.begin());
                        pending.erase(pending.begin());
                    }
                    const bool reactive = q.policy == "reactive-matched" && op.window >= q.first_decision
                        && op.window <= q.last_decision && observed_window;
                    if (reactive || (q.policy == "shared-forecast" && forecasts.count(op.window))) {
                        Require(observed_window, "forecast cannot precede observed history");
                        ForecastWindow forecast;
                        if (reactive) {
                            for (std::size_t b = 0; b < q.buckets; ++b) {
                                if (logical_bucket_gets[b] >= q.rule.threshold)
                                    forecast.predictions.push_back({b, logical_bucket_gets[b], 1.0});
                            }
                            std::stable_sort(forecast.predictions.begin(), forecast.predictions.end(),
                                [](const SharedForecast& a, const SharedForecast& b) { return a.gets > b.gets; });
                            if (forecast.predictions.size() > 2) forecast.predictions.resize(2);
                        } else {
                            forecast = forecasts.at(op.window);
                        }
                        auto& predictions = forecast.predictions;
                        if (q.physical_load) {
                            for (auto& prediction : predictions) {
                                const auto count = logical_bucket_gets[prediction.bucket];
                                prediction.gets *= count > 0 ? offered_gets[prediction.bucket] / count : 0;
                            }
                        }
                        std::vector<bool> replicated(q.buckets);
                        for (std::size_t bucket = 0; bucket < q.buckets; ++bucket) replicated[bucket] = cluster.HasReplica(static_cast<std::uint32_t>(bucket));
                        const auto projected_reads = q.route_aware_load
                            ? ReprojectReadLoads(offered_gets, bucket_node_reads, replicated, q.nodes) : node_reads;
const auto b=predictions.at(0).bucket;
Require(history.size()==6 && !replicated[b] && batches.size()==4,"history mismatch");
Require(b==static_cast<std::size_t>(std::max_element(history.back().begin(),history.back().end())-history.back().begin()) && history.back()[b]>=10,"candidate mismatch");
double x[6];for(int j=0;j<6;j++)x[j]=history[j][b]/128.;
std::size_t home=b%3,target=3;
int totals[3]={};
for(auto& batch:batches)for(auto& ob:batch)totals[ob.bucket%3]++;
for(std::size_t j=0;j<3;j++)if(j!=home && (target==3 || totals[j]<totals[target]))target=j;
relief=0;
for(auto& batch:batches){
 int u[3]={},n=0;
 for(auto& ob:batch){u[ob.bucket%3]++;if(ob.bucket==b)n++;}
 relief+=*std::max_element(u,u+3);u[home]-=n/2;u[target]+=n/2;relief-=*std::max_element(u,u+3);
}
double life=3;
if(q.admission=="ridge"){const double a[]={3.204204016078621,3.072539386645328,1.086057865197168,1.2085499205163768,-0.013959044993207085,-0.6407625554859085};life=1.2034831332503186;for(int j=0;j<6;j++)life+=a[j]*x[j];}
else if(q.admission=="tree")life=(x[0]<=0.03515625?(x[3]<=0.0859375?(x[5]<=0.44140625?(x[4]<=0.02734375?0.34146341463414637:0.8095238095238095):(x[4]<=0.03515625?1.8:0.7777777777777778)):(x[2]<=0.16015625?(x[5]<=0.24609375?2.5:1.8):1.0)):(x[3]<=0.04296875?1.8:(x[1]<=0.15234375?(x[0]<=0.14453125?2.375:2.9655172413793105):(x[5]<=0.31640625?2.970979443772672:2.8125))));
else if(q.admission=="lstm"){
static const double wi[]={-0.3334823817554508,0.14507935189857715,0.7094823751629568,0.3250930456285277,0.5769049455508612,0.6189781503855387,0.651443441336285,-0.3661847022181756,-0.22810474047290877,0.37158954663355825,0.3663092912988097,0.23814628492553477,0.05228389415486916,0.6357339731773319,0.4367043040752715,-0.2906805121867842,-0.021777043585340536,-0.10166722767288501,0.6739963465736463,0.4666326255299661,0.22806900701432978,-0.5264877781950456,-0.2054840946642246,0.18114007205845303,-0.11506054722934435,0.4107501449832694,0.30494782269510595,-0.3048586028407606,-0.01944977379682441,0.10455824178519203,0.31313430368512,-0.7142879307924793};
static const double wh[]={0.27406135400528253,0.6952358150441893,-0.24571455514632462,0.3041429111525099,-0.629860101361288,0.41034213028970085,0.00535648300092977,0.2659358667962951,-0.1647956926855766,-0.21593494589431736,0.4643518084473611,0.11787428492077603,0.5817164696438358,-0.3325279400979535,-0.34953404534246096,0.18219444970338022,0.4362608610186949,-0.22529328603029627,0.5325904943233858,0.7036761731208463,0.3148650921690938,-0.09911326091856655,-0.4175157326790161,0.4867490677069801,0.4199934233100627,-0.49951245734379285,0.47258045587089853,0.09479212791014961,0.49566114250314414,-0.11035440437146277,-0.5216568213219016,0.18644084784925707,0.18862968697831106,-0.3703254484755044,0.23959571514732544,0.2205986920777257,0.16559245761737237,-0.528292746030955,-0.5535625947842594,0.1153331141883203,-0.06830937168000167,-0.5410189939541067,0.15267480047533669,0.3064861447432676,0.5652241854748764,-0.2526497987508653,-0.6869114878915529,0.10307514675639325,0.004476417133853792,-0.4311148088176741,0.3175852699502765,0.21641183520499715,0.5348584502662089,-0.17840828356357114,-0.39737014477531823,-0.4279844818340131,-0.13113303727351344,-0.3800667366520819,0.33452865935259474,0.3233018844221679,0.009155886445358492,-0.17230161341769776,0.3648935324172489,0.11235742108173367,0.2947852805773697,0.21788266886433205,-0.05388093575761343,-0.10619153930902007,0.02692075576523848,0.5104241637090725,0.002162027237320301,0.4331024733912923,0.1255164755187234,-0.17863540239876186,0.12687058211815755,0.7324811575939059,0.481971777463686,-0.5101308945164422,-0.32708847318854367,0.09126487207232697,0.23073725146226218,-0.13286458566010334,0.49178050250785343,0.17902958669014235,0.232247443741459,-0.12693598530317066,-0.4330933184373262,0.5944066549693258,0.22494956104187788,-0.44791094033367473,0.3856180546165059,0.504556608123684,0.23226086524966102,0.05675836689366013,0.13241768106773844,0.3197449162409535,0.3790175535700767,-0.5100173567326318,0.5912253438149964,0.6912533528939889,0.6047958937907811,-0.6617460679775006,-0.07656600079867455,0.07049680307621116,-0.31545247479803523,-0.11110163909430167,0.12521063781274766,-0.07141144297197814,0.49863709780623117,-0.12444760747452333,-0.37636613369406263,-0.2010426723221382,-0.16318067793267607,-0.40066045080323975,0.4091243656341314,0.24121740804226233,0.38891144459639354,-0.5933594571022067,-0.2936142446059572,-0.22677617309735384,-0.12521315816374068,-0.2598359800623374,-0.1465506585543431,-0.1969035006743716,-0.21352231227419383,-0.04184276945106146,0.6172437551474035,-0.008503205200568307,-0.47487976580505376,0.13026167523406634,-0.024510654150590453,-0.4735666156172963,0.17422910058826444,-0.17257070515255868,-0.23356967336171738,-0.328540709800218,0.18949741977242654,0.3277341702644714,-0.6507697517926695,0.08597314116507314,-0.6214689236571443,0.8057977566395224,0.5019660960547276,0.43199341481511455,-0.3277350982583911,-0.3637765845230007,0.5761116840616419,0.40570642634589,0.7297513821332295,-0.1581244249328948,-0.4975743794299179,-0.05215509679938376,0.1208929380780261,-0.5093018767429083,0.07135250259991788,-0.0682522201024651,0.4267254243708595,-0.8121934083920448,-0.484981467298902,-0.14852854073110416,0.034078237942636556,0.001616587311333712,0.20606892080649766,0.40201545861531834,0.18430348622998957,-0.7797514362988536,-0.7663109913446079,0.1522630389896409,0.5166733557002071,0.46470396531175373,-0.3792531621958029,-0.15599552583096152,-0.5387597545469129,0.6728668089327788,0.2733951849357586,0.21863072213875173,0.28371702986205427,0.6230087272849708,-0.6426381678896075,0.16909283969953914,-0.3399957268838836,0.3824663162158341,0.7060359944256938,0.050267570548190504,-0.1298733615570827,-0.6295184587572354,0.1691597467051506,-0.17613832841877797,0.5559024945064317,-0.28384982873336634,-0.38638166762626813,-0.5306414744763343,0.5526004956900071,0.52228653294458,-0.5797696110682972,0.22872540583651677,-0.14282889192702367,0.6427869944892907,0.4104011295049582,-0.0846620413736906,0.04587772444354817,-0.557518952729177,0.021617923012231505,0.4592900684761709,0.2558830762616712,-0.056297228767661314,-0.07030903073737643,-0.09666654638393929,-0.06368507617303823,-0.3770420080019261,0.6948695223929532,0.1479920088730114,0.7015501551871316,-0.6611463955240122,-0.47833526302645957,0.3577965670253626,-0.123812749095608,0.20020945474038415,-0.20917968185928404,-0.11320905001322283,0.010733578582576054,0.12133147105026264,-0.2224184655015549,0.24489491906313215,-0.21068057185347464,-0.26722878008683126,0.5763908446038194,0.34998818081938043,-0.031311055678814,-0.4911071890410058,0.06136011540851029,-0.36627954493507675,-0.08682393858275068,-0.05195019429370642,0.49874603012279456,0.09381197925597672,0.3649925377929078,-0.45708867833874417,-0.48880483997270274,-0.03941553577507827,0.012991166339595822,-0.39115425927599246,0.19336374967025008,0.18479894921609916,0.02990215029667801,-0.16401084561926377,-0.1226987913809997,0.021810294308115014,0.4451581294641557,0.334229635636301,0.13891093647505431,0.002540863544280754,0.03194813579221184,0.5810782463919956,0.4311110107214427,-0.42301816793754515};
static const double bi[]={-0.33376422890535346,0.3368816876007936,0.24576087138417227,-0.04917474752920841,0.49223541506611623,0.14340258000300013,0.18694925015582484,-0.04900389065282792,-0.23723198391103462,0.5719896602997625,0.07579317296256305,0.4439084040350893,0.2948516628982284,0.5791321072192446,0.7261398795865108,0.02542098987450676,0.23582794991163222,-0.2531366758488209,0.23690439280306552,0.41651537658487364,0.22121895503734257,-0.6891070467809799,-0.5216753551435687,-0.015696017473005027,-0.28544283887247374,0.031651886108102344,0.5242599270213198,-0.22115527113962172,0.48939157397933536,0.34999445652221267,0.5583831376512729,-0.5662647521733748};
static const double bh[]={-0.023939642990741607,0.31691887017029746,0.005720837328462501,0.27643079393845843,0.4914298880942993,0.24420342204973775,0.7286992639841025,-0.5595315312339582,-0.40471553720140174,0.10273883227203771,0.4872621854614189,0.16164786688756733,0.2833661160709121,0.4256385538192045,0.14911878741007345,-0.004085574265813087,0.10402418401864977,-0.592091526880124,0.6321675133351007,0.3173282110861402,0.7079864556763039,-0.429870234189427,-0.7299220928621508,0.405776740581728,-0.02038643738130845,0.5002026277806182,0.5369830152857852,-0.0007379951148034415,0.1500342723865084,0.378707429520832,0.2810860431869708,-0.11371420683855882};
static const double wo[]={-0.0603606791924106,-0.4811083515280481,0.3800883091683106,0.1413955866706062,0.26154956455637995,-0.47147715919398514,-0.6937589790097685,0.029669898330913536};
static const double bo[]={0.6706363903548141};
double hidden[8]={},cell[8]={};
auto sig=[](double v){return 1./(1.+std::exp(-v));};
for(double input:x){
 double g[32];
 for(int j=0;j<32;j++){
  g[j]=wi[j]*input+bi[j]+bh[j];
  for(int k=0;k<8;k++)g[j]+=wh[j*8+k]*hidden[k];
 }
 for(int j=0;j<8;j++){
  cell[j]=sig(g[8+j])*cell[j]+sig(g[j])*std::tanh(g[16+j]);
  hidden[j]=sig(g[24+j])*std::tanh(cell[j]);
 }
}
life=bo[0];for(int j=0;j<8;j++)life+=hidden[j]*wo[j];
}
life=std::clamp(life,0.,3.);

double gross=relief*life*.317509,quote=7.547636709876544;
SharedRuleDecision decision{q.admission=="always" || gross>quote,b,target,history.back()[b],1.,gross,quote,gross-quote};
net_prediction=life;

                        if (decision.apply) {
                            const auto copy_started = Clock::now();
                            
                            const auto bytes = cluster.Replicate(static_cast<std::uint32_t>(decision.bucket), decision.target, q.rule.horizon);
                            events << op.window << ',' << decision.bucket << ',' << decision.target << ',' << bytes << ',' << Ms(copy_started) << '\n';
                            ++copies;
                        }
                        decisions << op.window << ',' << decision.apply << ',' << decision.bucket << ',' << decision.target << ','
                                  << decision.predicted_gets << ',' << decision.confidence << ',' << decision.benefit_ms << ','
                                  << decision.copy_ms << ',' << decision.net_ms << ',' << forecast.prediction_ms << ',' << admission_weight << ',' << sample_count << ',' << relief << ',' << net_prediction << '\n';
                    }
                    if (q.policy == "reactive-copy" && !recent_gets.empty()) {
                        const auto hottest = std::max_element(recent_gets.begin(), recent_gets.end(), [](const auto& a, const auto& b) { return a.second < b.second; });
                        if (hottest->second >= q.threshold) {
                            const auto target = (hottest->first % q.nodes + 1) % q.nodes;
                            const auto copy_started = Clock::now();
                            const auto bytes = cluster.Replicate(hottest->first, target, 2);
                            events << op.window << ',' << hottest->first << ',' << target << ',' << bytes << ',' << Ms(copy_started) << '\n';
                            ++copies;
                        }
                    }
                    if(q.admission!="gate") older=logical_bucket_gets;
                    if(peak_mode)batches.clear();
                    recent_gets.clear();
                    std::fill(offered_gets.begin(), offered_gets.end(), 0); std::fill(offered_puts.begin(), offered_puts.end(), 0);
                    std::fill(logical_bucket_gets.begin(), logical_bucket_gets.end(), 0);
                    std::fill(node_reads.begin(), node_reads.end(), 0); std::fill(node_writes.begin(), node_writes.end(), 0);
                    for (auto& counts : bucket_node_reads) std::fill(counts.begin(), counts.end(), 0);
                    observed_window = true;
                } else {
                    ++app_ops;
                    const auto found = oracle.find(op.key);
                    const auto exists = found != oracle.end();
                    KvStatus expected = exists ? KvStatus::Ok : KvStatus::NotFound;
                    if (op.op == "CREATE") {
                        expected = exists ? KvStatus::Exists : KvStatus::Ok;
                        status = cluster.Create(op.key, op.value);
                        if (status == KvStatus::Ok) oracle[op.key] = op.value;
                    } else if (op.op == "UPDATE") {
                        status = cluster.Update(op.key, op.value);
                        if (status == KvStatus::Ok) oracle[op.key] = op.value;
                    } else if (op.op == "DELETE") {
                        status = cluster.Delete(op.key);
                        if (status == KvStatus::Ok) oracle.erase(op.key);
                    } else {
                        const auto result = cluster.Get(op.key);
                        status = result.status; node = result.node; replica = result.replica; version = result.record.version;
                        if (status == KvStatus::Ok) {
                            Require(exists && result.record.value == found->second, "GET differs from byte-exact oracle");
                            checksum = KvChecksum(result.record.value); ++verified;
                        }
                        ++recent_gets[static_cast<std::uint32_t>(op.key % q.buckets)];
                        ++logical_gets; ++backend_gets;
                    }
                    Require(status == expected, "CRUD returned wrong status at input row " + std::to_string(op.index));
                    if (observed_window) {
                        if (op.op == "GET") {
                            ++logical_bucket_gets[op.key % q.buckets];
                            ++offered_gets[op.key % q.buckets]; ++node_reads[node];
                            ++bucket_node_reads[op.key % q.buckets][node];
                        }
                        else { if(adapting) for(auto& a:pending) if(a.bucket==op.key%q.buckets)a.valid=false; ++offered_puts[op.key % q.buckets]; ++node_writes[node]; }
                    }
                }
                operations << op.index << ',' << op.window << ',' << op.op << ',' << op.key << ',' << static_cast<unsigned>(status)
                           << ',' << node << ',' << replica << ',' << version << ',' << checksum << ',' << Ms(started)
                           << ',' << (op.op == "GET") << ',' << op.index << ',' << op.index << '\n';
            }
        }
        const auto batch_ms = Ms(batch_started);
        std::size_t calls = 0, sent = 0, received = 0, installs = 0, drops = 0, replica_gets = 0;
        for (const auto* peer : peers) { calls += peer->calls; sent += peer->sent; received += peer->received; installs += peer->installs; drops += peer->drops; replica_gets += peer->replica_gets; }
        std::cout << std::fixed << std::setprecision(6) << "mode=" << q.mode << "\npolicy=" << (q.mode == "verify" ? "verification" : q.policy) << "\nsetup_ms=" << setup_ms
                  << "\nbatch_elapsed_ms=" << batch_ms << "\nprogram_elapsed_ms=" << Ms(program_started)
                  << "\napplication_operations=" << app_ops << "\nverified_gets=" << verified << "\ncopies=" << copies
                  << "\nrpc_calls=" << calls << "\nrequest_bytes=" << sent << "\nresponse_bytes=" << received
                  << "\nreplica_installs=" << installs << "\nreplica_drops=" << drops << "\nreplica_gets=" << replica_gets
                  << "\nread_batch_size=" << q.read_batch_size << "\nparallel_read_batches=" << read_batches
                  << "\nmax_read_batch=" << max_read_batch
                  << "\nlogical_gets=" << logical_gets << "\nbackend_gets=" << backend_gets
                  << "\ncoalesced_gets=" << logical_gets - backend_gets
                  << "\nprediction_charge_ms=" << prediction_charge_ms
                  << "\naccounted_total_ms=" << batch_ms + prediction_charge_ms
                  << "\nfailures=0\n";
        return 0;
    } catch (const std::exception& error) { std::cerr << "remote_kv_error=" << error.what() << '\n'; return 1; }
}
