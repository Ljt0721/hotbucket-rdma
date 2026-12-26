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
        decisions << "window,applied,bucket,target,predicted_gets,confidence,estimated_benefit_ms,estimated_copy_ms,estimated_net_ms,prediction_ms,weight,samples,relief,score\n" << std::fixed << std::setprecision(6);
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

        for(std::size_t i=9;i<27;++i){
            std::vector<std::uint8_t> pad((i<18?1:4)*1024*1024,0x5a);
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
            const bool peak_mode=direct || joint || q.admission=="peak";
            struct Observation {std::size_t bucket,node;};
            std::vector<std::vector<Observation>> batches;
            int relief=0;
            const bool adapting=joint || q.admission=="prior" || q.admission=="reuse";
            Require(q.admission=="always" || q.admission=="analytic" || q.admission=="ridge" || q.admission=="tree" || q.admission=="forest" || peak_mode || adapting || q.admission=="two" || q.admission=="gate","unknown admission");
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
                    cluster.AdvanceWindow(op.window);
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

                        Require(predictions.size()==1,"one candidate");
                        const auto b=predictions[0].bucket;
                        const auto home=b%3;
                        Require(!replicated[b] && logical_bucket_gets[b]==24 && b<27,"candidate history");
                        const double x0=b<9?0.:(b<18?1.:4.);
                        const double x1=node_reads[home]/2.;
                        const double x2=x1-std::max(x1-6.,(32.-x1)/2.+6.);
                        const double quote=x0==0?.8534465:(x0==1?9.039273:34.120012);
                        const double gross=6*.317509*x2;
                        double score=0.;
                        if(q.admission=="always")score=1.;
                        else if(q.admission=="analytic")score=gross-quote;
                        else if(q.admission=="ridge")score=(-2.8296471051850727)+(-7.5001907880036542)*x0+(0.13540228921367706)*x1+(0.78656829132421435)*x2;
else if(q.admission=="tree")score=(x0 <= 2.5 ? (x2 <= 0.5 ? (x0 <= 0.5 ? -4.508403333333334 : -11.377965555555555) : (x0 <= 0.5 ? 4.717336481481482 : -2.5915284351851846)) : (x1 <= 15 ? -35.308053018518514 : (x1 <= 21 ? -26.977011203703707 : -25.59676377777778)));
else if(q.admission=="forest")score=(((x0 <= 2.5 ? (x2 <= 0.5 ? (x0 <= 0.5 ? -7.793666969696971 : -11.684365633333334) : (x0 <= 0.5 ? (x1 <= 21 ? 1.3641705000000006 : 5.871414116666666) : (x2 <= 5.5 ? -4.634772666666667 : -3.967779472222221))) : (x2 <= 0.5 ? -32.22828094444444 : (x1 <= 21 ? -26.335209777777777 : -26.551356520833334))))+
((x0 <= 2.5 ? (x1 <= 15 ? (x0 <= 0.5 ? -3.128347 : -13.385365625) : (x0 <= 0.5 ? (x1 <= 21 ? 2.463583515151516 : 5.117809583333334) : (x2 <= 5.5 ? -4.046782666666665 : -1.7267969583333325))) : (x1 <= 15 ? -36.97998436111111 : (x2 <= 5.5 ? -26.947792012820514 : -28.611314530303034))))+
((x0 <= 2.5 ? (x2 <= 0.5 ? (x0 <= 0.5 ? -4.5421911875 : -10.469504600000002) : (x0 <= 0.5 ? (x2 <= 5.5 ? 4.052246984848485 : 4.815878125) : (x2 <= 5.5 ? -4.035557916666667 : 1.7344050925925936))) : (x2 <= 0.5 ? -36.907458261904765 : (x1 <= 21 ? -27.223859717948717 : -24.949650583333334))))+
((x0 <= 2.5 ? (x0 <= 0.5 ? (x1 <= 15 ? -1.479540333333333 : (x1 <= 21 ? 5.394352616666666 : 4.921558981481483)) : (x2 <= 0.5 ? -11.15048763888889 : (x1 <= 21 ? -2.4047554833333336 : -2.6507661458333334))) : (x1 <= 15 ? -35.99516235185185 : (x2 <= 5.5 ? -27.107860833333334 : -26.8546315))))+
((x0 <= 2.5 ? (x1 <= 15 ? (x0 <= 0.5 ? -4.376779166666667 : -13.6658275) : (x0 <= 0.5 ? (x1 <= 21 ? 4.044442392857143 : 6.361075055555555) : (x2 <= 5.5 ? -2.45053575 : 1.5131704047619046))) : (x2 <= 0.5 ? -33.55800116666667 : (x1 <= 21 ? -24.803393855555555 : -22.28225075925926))))+
((x0 <= 2.5 ? (x1 <= 15 ? (x0 <= 0.5 ? -4.692189766666667 : -9.473170648148148) : (x0 <= 0.5 ? 4.756195388888889 : (x1 <= 21 ? -4.600746708333332 : 0.5141177878787881))) : (x2 <= 0.5 ? -34.33724743333333 : (x2 <= 5.5 ? -25.894611469696965 : -24.583759893939394))))+
((x0 <= 2.5 ? (x0 <= 0.5 ? (x1 <= 15 ? -4.719129888888889 : (x1 <= 21 ? 4.373796986111111 : 4.088747818181819)) : (x1 <= 15 ? -8.444857916666667 : -4.522425499999999)) : (x2 <= 0.5 ? -35.01274387777778 : (x2 <= 5.5 ? -26.302470666666668 : -29.9338884))))+
((x0 <= 2.5 ? (x0 <= 0.5 ? (x2 <= 0.5 ? -4.224305791666667 : (x2 <= 5.5 ? 5.033980111111112 : 7.666722261904764)) : (x1 <= 15 ? -10.590664027777779 : (x2 <= 5.5 ? -1.9919925000000005 : -3.7209811333333334))) : (x2 <= 0.5 ? -33.228063150000004 : (x1 <= 21 ? -26.697074683333334 : -25.199764333333334))))+
((x0 <= 2.5 ? (x2 <= 0.5 ? (x0 <= 0.5 ? -4.3226830000000005 : -9.103004142857143) : (x0 <= 0.5 ? (x1 <= 21 ? 5.736432833333333 : 8.051072066666666) : (x2 <= 5.5 ? -3.072948166666666 : -0.24841708333333273))) : (x1 <= 15 ? -36.43423858333333 : (x2 <= 5.5 ? -24.896695166666667 : -26.54007570833333))))+
((x0 <= 2.5 ? (x1 <= 15 ? -8.474184756410255 : (x0 <= 0.5 ? (x2 <= 5.5 ? 4.744935064102564 : 3.1042338750000003) : (x2 <= 5.5 ? 0.813791777777778 : -0.025122300000000396))) : (x1 <= 15 ? -35.05167453030303 : (x2 <= 5.5 ? -26.331989649999997 : -26.332138666666662))))+
((x0 <= 2.5 ? (x1 <= 15 ? (x0 <= 0.5 ? -4.450111641025641 : -8.532674083333333) : (x0 <= 0.5 ? (x1 <= 21 ? 3.3850956999999995 : 6.461493416666668) : (x2 <= 5.5 ? -4.373377499999999 : -2.9740405166666664))) : (x2 <= 0.5 ? -36.091752257575756 : (x1 <= 21 ? -26.147707416666666 : -27.14106598809524))))+
((x0 <= 2.5 ? (x2 <= 0.5 ? (x0 <= 0.5 ? -3.985541916666667 : -10.931602566666669) : (x0 <= 0.5 ? (x1 <= 21 ? 6.093140083333332 : 4.934933818181818) : (x2 <= 5.5 ? -0.3211291904761901 : -0.3414398833333331))) : (x2 <= 0.5 ? -34.722418851851856 : (x1 <= 21 ? -27.125222999999995 : -22.038556051282054))))+
((x0 <= 2.5 ? (x1 <= 15 ? (x0 <= 0.5 ? -2.804967909090909 : -9.955653833333333) : (x0 <= 0.5 ? (x2 <= 5.5 ? 1.781771816666667 : 5.536951152777778) : (x2 <= 5.5 ? -0.9470798750000005 : -0.2567804999999995))) : (x1 <= 15 ? -35.1320245 : (x1 <= 21 ? -25.81675843939394 : -24.590720878787877))))+
((x0 <= 2.5 ? (x0 <= 0.5 ? (x2 <= 5.5 ? (x2 <= 0.5 ? -5.551180199999999 : 1.617594571428572) : 9.243848952380954) : (x2 <= 0.5 ? -12.121621416666667 : (x1 <= 21 ? -4.878914651515152 : -3.6936877222222204))) : (x1 <= 15 ? -37.22001183333334 : (x2 <= 5.5 ? -23.775965035714282 : -23.360819925925927))))+
((x0 <= 2.5 ? (x1 <= 15 ? (x0 <= 0.5 ? -4.044259928571429 : -12.084771530303032) : (x0 <= 0.5 ? (x1 <= 21 ? 6.956883047619046 : 1.2598392222222234) : (x1 <= 21 ? -3.67273525 : 0.022918015151516258))) : (x1 <= 15 ? -34.88186698148148 : (x2 <= 5.5 ? -24.69036588888889 : -25.690334619047615))))+
((x0 <= 2.5 ? (x2 <= 0.5 ? (x0 <= 0.5 ? -2.9927859090909092 : -11.930675902777779) : (x0 <= 0.5 ? (x2 <= 5.5 ? 1.9613823939393946 : 3.4650251969696977) : (x1 <= 21 ? -0.20438312500000022 : -2.1620000555555543))) : (x1 <= 15 ? -38.43746002380952 : (x2 <= 5.5 ? -27.85171719047619 : -27.166895166666663))))+
((x0 <= 2.5 ? (x2 <= 0.5 ? (x0 <= 0.5 ? -4.601706592592593 : -11.669014357142858) : (x0 <= 0.5 ? (x2 <= 5.5 ? 4.772573966666665 : 3.4434645625) : (x2 <= 5.5 ? -1.6468853541666661 : -2.5893644523809516))) : (x1 <= 15 ? -37.09960913636364 : (x2 <= 5.5 ? -25.97905085714286 : -25.720010833333333))))+
((x0 <= 2.5 ? (x0 <= 0.5 ? (x1 <= 15 ? -2.7943698571428577 : (x2 <= 5.5 ? 5.065966538461538 : 5.551231642857142)) : (x2 <= 0.5 ? -10.789181333333335 : (x1 <= 21 ? -3.5966477222222224 : -1.5720460925925916))) : (x2 <= 0.5 ? -35.09301436111111 : (x1 <= 21 ? -28.321166500000004 : -30.764140805555556))))+
((x0 <= 2.5 ? (x2 <= 0.5 ? (x0 <= 0.5 ? -4.8219724374999995 : -11.88037525925926) : (x0 <= 0.5 ? (x2 <= 5.5 ? 5.069756729166666 : 7.813501363636363) : (x2 <= 5.5 ? -3.6179720333333334 : -1.396273))) : (x2 <= 0.5 ? -34.823002736111114 : (x2 <= 5.5 ? -27.836227907407405 : -23.6029367037037))))+
((x0 <= 2.5 ? (x2 <= 0.5 ? (x0 <= 0.5 ? -2.6315889583333334 : -9.818247466666666) : (x0 <= 0.5 ? (x2 <= 5.5 ? 2.090244545454546 : 3.5200140000000006) : (x2 <= 5.5 ? 0.11552283333333371 : -5.397789777777777))) : (x2 <= 0.5 ? -34.920965949999996 : (x2 <= 5.5 ? -29.014067129629634 : -24.83789088333333))))+
((x0 <= 2.5 ? (x2 <= 0.5 ? (x0 <= 0.5 ? -3.2936468333333337 : -10.697632291666666) : (x0 <= 0.5 ? (x1 <= 21 ? 3.383484208333333 : 7.188013592592593) : (x1 <= 21 ? -2.885776229166666 : -2.470425212121212))) : (x2 <= 0.5 ? -38.38845707142857 : (x1 <= 21 ? -26.75785866666667 : -25.075484916666667))))+
((x0 <= 2.5 ? (x2 <= 0.5 ? (x0 <= 0.5 ? -4.101776624999999 : -10.797543259259259) : (x0 <= 0.5 ? (x2 <= 5.5 ? 2.038318425925926 : 7.939586041666668) : (x1 <= 21 ? -2.5800882499999997 : -2.9556375208333323))) : (x1 <= 15 ? -35.41638908333333 : (x2 <= 5.5 ? -28.197835979166666 : -24.269275444444443))))+
((x0 <= 2.5 ? (x0 <= 0.5 ? (x1 <= 15 ? -4.125741095238095 : (x2 <= 5.5 ? 2.9465016481481485 : 6.244346074074074)) : (x1 <= 15 ? -9.607378214285715 : (x2 <= 5.5 ? -3.6572547407407408 : -3.9949362916666655))) : (x1 <= 15 ? -33.68283354545454 : (x1 <= 21 ? -26.21663572222222 : -28.12924451851852))))+
((x0 <= 2.5 ? (x1 <= 15 ? (x0 <= 0.5 ? -5.4415291875000005 : -11.927110047619049) : (x0 <= 0.5 ? (x1 <= 21 ? 4.242536351851852 : 4.740190933333334) : (x1 <= 21 ? -4.9258418 : -2.5381062575757576))) : (x1 <= 15 ? -35.19308023333333 : (x2 <= 5.5 ? -24.81222040277778 : -25.001557981481483))))+
((x0 <= 2.5 ? (x1 <= 15 ? (x0 <= 0.5 ? -5.75349809375 : -11.555055300000001) : (x0 <= 0.5 ? (x2 <= 5.5 ? 2.6885335606060607 : 2.4523693928571437) : (x1 <= 21 ? -4.136440277777778 : -3.5594346999999984))) : (x1 <= 15 ? -34.14494361111112 : (x2 <= 5.5 ? -29.340694316666667 : -30.717591399999996))))+
((x0 <= 2.5 ? (x2 <= 0.5 ? (x0 <= 0.5 ? -4.305160226190476 : -12.316439416666668) : (x2 <= 5.5 ? (x0 <= 0.5 ? -0.3439467999999982 : -1.9352985952380946) : (x0 <= 0.5 ? 1.3377113095238102 : 0.2667957380952392))) : (x1 <= 15 ? -36.762770350000004 : (x2 <= 5.5 ? -29.591714616666668 : -28.328312518518516))))+
((x0 <= 2.5 ? (x1 <= 15 ? (x0 <= 0.5 ? -4.6893818 : -11.469481910256409) : (x0 <= 0.5 ? (x2 <= 5.5 ? 4.332826092592591 : 7.48228237878788) : (x2 <= 5.5 ? -3.5324638333333334 : -1.8443516249999994))) : (x1 <= 15 ? -35.43964023809524 : (x2 <= 5.5 ? -26.489836555555556 : -28.139720928571425))))+
((x0 <= 2.5 ? (x0 <= 0.5 ? (x2 <= 0.5 ? -3.983311095238095 : (x1 <= 21 ? 3.771022409090909 : 5.467010458333334)) : (x1 <= 15 ? -13.68373492857143 : (x2 <= 5.5 ? -4.741712833333333 : -4.809897555555555))) : (x2 <= 0.5 ? -35.84131511111111 : (x2 <= 5.5 ? -26.79129212121212 : -21.767275095238094))))+
((x0 <= 2.5 ? (x0 <= 0.5 ? (x2 <= 5.5 ? 3.409394287878787 : 6.440991642857142) : (x1 <= 15 ? -10.4666855 : (x1 <= 21 ? -1.4193994743589744 : -2.5098109333333323))) : (x1 <= 15 ? -34.49918316666667 : (x1 <= 21 ? -27.52435908888889 : -28.90288973809524))))+
((x0 <= 2.5 ? (x0 <= 0.5 ? (x2 <= 0.5 ? -4.389911777777777 : (x2 <= 5.5 ? 4.320815630952381 : 5.3391775)) : (x2 <= 0.5 ? -10.691719787878787 : (x2 <= 5.5 ? -4.75493758974359 : -3.7830051428571427))) : (x1 <= 15 ? -36.60548747916666 : (x2 <= 5.5 ? -26.784743972222227 : -22.0564045))))+
((x0 <= 2.5 ? (x0 <= 0.5 ? (x2 <= 0.5 ? -3.636895416666667 : (x1 <= 21 ? 3.9478080416666668 : 7.941634047619049)) : (x2 <= 0.5 ? -10.031140283333333 : (x1 <= 21 ? -4.846947883333334 : -6.285604833333333))) : (x1 <= 15 ? -39.00026731481481 : (x2 <= 5.5 ? -27.674554216666667 : -26.7132096875))))+
((x0 <= 2.5 ? (x1 <= 15 ? (x0 <= 0.5 ? -5.08034508974359 : -10.143647800000002) : (x0 <= 0.5 ? (x1 <= 21 ? 2.015140194444444 : 3.8266837777777787) : (x1 <= 21 ? -5.839705888888889 : -0.9145152564102557))) : (x1 <= 15 ? -34.55758905 : (x2 <= 5.5 ? -28.113619796296298 : -25.467827448717948))))+
((x0 <= 2.5 ? (x1 <= 15 ? -5.6427388921568635 : (x0 <= 0.5 ? (x2 <= 5.5 ? 4.816727194444444 : 7.90965675) : (x1 <= 21 ? -2.5531432083333336 : 1.8541646944444448))) : (x2 <= 5.5 ? (x1 <= 15 ? -32.47880422222222 : -28.858228814814808) : -24.762095757575754)))+
((x0 <= 2.5 ? (x2 <= 0.5 ? (x0 <= 0.5 ? -5.473298083333334 : -12.204500703703706) : (x0 <= 0.5 ? (x1 <= 21 ? 5.363621138888888 : 2.252254566666667) : (x1 <= 21 ? -2.1174983333333333 : -1.2785026388888885))) : (x1 <= 15 ? -32.828406148148154 : (x2 <= 5.5 ? -24.576081037037042 : -25.253598291666663))))+
((x0 <= 2.5 ? (x2 <= 0.5 ? (x0 <= 0.5 ? -6.38365869047619 : -10.7563025625) : (x0 <= 0.5 ? (x2 <= 5.5 ? 3.999148633333333 : 3.516692685185186) : (x1 <= 21 ? -2.500025242424243 : -0.34768762121212055))) : (x1 <= 15 ? -35.388653875 : (x2 <= 5.5 ? -25.335478636363636 : -27.31066401666667))))+
((x0 <= 2.5 ? (x2 <= 0.5 ? (x0 <= 0.5 ? -4.025135355555556 : -12.057302433333335) : (x0 <= 0.5 ? (x2 <= 5.5 ? 5.488979583333332 : 5.04618746875) : (x1 <= 21 ? -3.2568534722222218 : -5.4949317666666655))) : (x2 <= 0.5 ? -36.37752738888888 : (x1 <= 21 ? -27.330987895833328 : -25.327795895833336))))+
((x0 <= 2.5 ? (x1 <= 15 ? (x0 <= 0.5 ? -3.6480902333333334 : -14.163369520833333) : (x0 <= 0.5 ? (x1 <= 21 ? 2.7445754444444446 : 3.6504241818181824) : (x1 <= 21 ? -0.3319965625 : -2.681639933333333))) : (x2 <= 0.5 ? -34.27567472222222 : (x2 <= 5.5 ? -24.25062271428572 : -21.972253749999997))))+
((x0 <= 2.5 ? (x1 <= 15 ? (x0 <= 0.5 ? -3.8020512333333345 : -11.899974291666666) : (x0 <= 0.5 ? (x1 <= 21 ? 3.4078784814814815 : 4.286881166666668) : (x1 <= 21 ? -3.2514606874999994 : 0.40222008333333453))) : (x1 <= 15 ? -35.44229204166667 : (x1 <= 21 ? -26.54118747916667 : -27.48713536363636))))+
((x0 <= 2.5 ? (x2 <= 0.5 ? (x0 <= 0.5 ? -7.692097904761906 : -15.712921680555558) : (x0 <= 0.5 ? (x1 <= 21 ? 1.7574524000000011 : 5.867421111111111) : (x1 <= 21 ? 0.15355786666666554 : -4.107896729166666))) : (x1 <= 15 ? -38.83226242592592 : (x2 <= 5.5 ? -26.03542527777778 : -28.91945978333333))))+
((x0 <= 2.5 ? (x2 <= 0.5 ? (x0 <= 0.5 ? -6.270421104166666 : -12.015144555555556) : (x0 <= 0.5 ? (x2 <= 5.5 ? 4.146084888888889 : 7.922963486111111) : (x2 <= 5.5 ? -0.638291357142857 : -0.7534961666666655))) : (x1 <= 21 ? (x1 <= 15 ? -33.668519555555555 : -27.393231222222223) : -18.599464266666665)))+
((x0 <= 2.5 ? (x2 <= 0.5 ? (x0 <= 0.5 ? -8.14059938095238 : -9.178973055555554) : (x0 <= 0.5 ? (x1 <= 21 ? 7.631063805555556 : 5.186503653846155) : (x1 <= 21 ? -3.1536581666666668 : -0.8856236904761892))) : (x1 <= 15 ? -37.149301166666675 : (x1 <= 21 ? -27.11903632051282 : -24.3043571875))))+
((x0 <= 2.5 ? (x0 <= 0.5 ? (x1 <= 15 ? -5.524046187500001 : (x2 <= 5.5 ? 2.5001434791666663 : 6.433959216666667)) : (x1 <= 15 ? -11.119959000000001 : (x2 <= 5.5 ? -4.2642157727272725 : -3.6579586071428563))) : (x1 <= 15 ? -32.531460375 : (x2 <= 5.5 ? -26.364468145833335 : -28.070998472222225))))+
((x0 <= 2.5 ? (x1 <= 15 ? (x0 <= 0.5 ? -2.460659958333333 : -11.467357799999998) : (x0 <= 0.5 ? (x2 <= 5.5 ? 2.509752629629629 : 5.6031037) : (x2 <= 5.5 ? -1.108715833333333 : -2.7037410833333335))) : (x1 <= 15 ? -34.619566500000005 : (x1 <= 21 ? -28.67962146296296 : -24.539986791666667))))+
((x0 <= 2.5 ? (x2 <= 0.5 ? (x0 <= 0.5 ? -1.4726888666666667 : -11.998269516666667) : (x0 <= 0.5 ? (x2 <= 5.5 ? 4.841597166666667 : 8.033742462962964) : (x1 <= 21 ? -1.8150461666666664 : 2.086507791666668))) : (x2 <= 5.5 ? -29.539458588888888 : -28.26612268518518)))+
((x0 <= 2.5 ? (x0 <= 0.5 ? (x1 <= 15 ? -4.624566550000001 : (x2 <= 5.5 ? 6.638662166666666 : 5.641869481481482)) : (x2 <= 0.5 ? -13.741480300000001 : (x2 <= 5.5 ? -3.557442138888889 : -4.638812383333333))) : (x1 <= 15 ? -36.94804073809524 : -24.55294117948718)))+
((x0 <= 2.5 ? (x1 <= 15 ? (x0 <= 0.5 ? -4.7750125416666656 : -12.095639214285715) : (x0 <= 0.5 ? (x2 <= 5.5 ? 3.7252154166666673 : 4.7631851060606065) : (x1 <= 21 ? -0.42421443939393927 : -1.8936279242424234))) : (x1 <= 15 ? -35.45809921666667 : (x1 <= 21 ? -21.704085805555554 : -23.68617788888889))))+
((x0 <= 2.5 ? (x1 <= 15 ? (x0 <= 0.5 ? -4.5572700392156875 : -12.683113266666668) : (x0 <= 0.5 ? (x1 <= 21 ? 5.867385083333332 : 3.818496722222223) : (x2 <= 5.5 ? -3.6994678571428565 : -4.39166219047619))) : (x1 <= 15 ? -34.698032041666664 : (x2 <= 5.5 ? -25.094790437500002 : -21.10191071428571))))+
((x0 <= 2.5 ? (x0 <= 0.5 ? (x1 <= 15 ? -4.915848116666667 : (x2 <= 5.5 ? 5.5643743974358975 : 7.28807830952381)) : (x2 <= 0.5 ? -10.458394125 : (x1 <= 21 ? -1.548773986111111 : -5.459370599999999))) : (x1 <= 15 ? -33.2030710625 : (x1 <= 21 ? -28.20599827777778 : -26.687176229166667))))+
((x0 <= 2.5 ? (x1 <= 15 ? (x0 <= 0.5 ? -6.133380074074074 : -11.963226624999999) : (x0 <= 0.5 ? (x2 <= 5.5 ? 4.60208925 : 5.445293454545454) : (x1 <= 21 ? -0.5862576388888893 : 0.5121766363636374))) : (x1 <= 15 ? -34.9416444047619 : (x1 <= 21 ? -25.450397083333332 : -24.249373462962964))))+
((x0 <= 2.5 ? (x1 <= 15 ? (x0 <= 0.5 ? -4.947170444444445 : -12.2794493) : (x0 <= 0.5 ? (x1 <= 21 ? 6.090242791666666 : 5.107111312500001) : (x2 <= 5.5 ? -2.211793257575758 : -2.771282624999999))) : (x2 <= 5.5 ? -27.087946777777777 : -28.479342944444443)))+
((x0 <= 2.5 ? (x2 <= 5.5 ? (x0 <= 0.5 ? (x2 <= 0.5 ? -4.987517416666667 : 2.2067637222222234) : (x1 <= 15 ? -10.804592541666667 : -6.518465314814815)) : (x0 <= 0.5 ? 5.0963613589743595 : 0.08620948333333449)) : (x1 <= 15 ? -34.33669944444444 : (x1 <= 21 ? -27.134327462962965 : -28.396276874999998))))+
((x0 <= 2.5 ? (x1 <= 15 ? (x0 <= 0.5 ? -4.268561066666665 : -11.410883777777778) : (x0 <= 0.5 ? (x1 <= 21 ? 3.714291027777778 : 2.6422133939393944) : (x2 <= 5.5 ? -0.30776893055555526 : -1.3782959285714276))) : (x1 <= 15 ? -37.699340666666664 : (x1 <= 21 ? -26.91218025757576 : -24.380538216666668))))+
((x0 <= 2.5 ? (x2 <= 0.5 ? (x0 <= 0.5 ? -6.2482235555555565 : -10.923483233333334) : (x0 <= 0.5 ? (x1 <= 21 ? 4.506001041666667 : 4.9816143166666675) : (x2 <= 5.5 ? -3.944277291666666 : -5.008257266666666))) : (x1 <= 15 ? -34.20292233333333 : (x1 <= 21 ? -27.267877416666668 : -23.467985666666667))))+
((x0 <= 2.5 ? (x1 <= 15 ? (x0 <= 0.5 ? -3.73654580952381 : -13.051463733333332) : (x0 <= 0.5 ? (x1 <= 21 ? 4.541459074074074 : 5.937784833333333) : (x2 <= 5.5 ? -3.563455314814815 : -2.1305764629629618))) : (x2 <= 0.5 ? -35.8162178125 : (x2 <= 5.5 ? -27.347913428571427 : -25.697923777777778))))+
((x0 <= 2.5 ? (x1 <= 15 ? (x0 <= 0.5 ? -2.9321223125 : -10.838960699999998) : (x0 <= 0.5 ? (x1 <= 21 ? 7.070082722222222 : 7.029425395833335) : (x1 <= 21 ? -1.4337104761904769 : 1.381465166666666))) : (x1 <= 15 ? -32.51920618518519 : (x2 <= 5.5 ? -26.523674314814816 : -24.008955986111108))))+
((x0 <= 2.5 ? (x1 <= 15 ? (x0 <= 0.5 ? -2.300562166666667 : -9.817510106060606) : (x0 <= 0.5 ? 5.642613690476191 : (x2 <= 5.5 ? -3.307760933333333 : -0.7341879444444444))) : (x1 <= 15 ? -35.500660616666664 : (x2 <= 5.5 ? -26.25510488888889 : -28.18997514285714))))+
((x0 <= 2.5 ? (x1 <= 15 ? (x0 <= 0.5 ? -3.5846380952380947 : -11.053601925925927) : (x0 <= 0.5 ? (x2 <= 5.5 ? 2.596224816666667 : 3.220828958333335) : (x2 <= 5.5 ? -0.8075347666666663 : 0.7593086666666676))) : (x2 <= 0.5 ? -36.39599395 : (x1 <= 21 ? -26.942305051282048 : -26.32408584722222))))+
((x0 <= 2.5 ? (x0 <= 0.5 ? (x1 <= 15 ? -4.5617900757575764 : (x2 <= 5.5 ? 4.4104075952380954 : 3.8458346904761913)) : (x2 <= 0.5 ? -10.931070095238097 : (x1 <= 21 ? -5.218878015151514 : -3.9748349285714286))) : (x2 <= 0.5 ? -33.77293483333334 : (x1 <= 21 ? -26.44117535714286 : -24.573971833333335))))+
((x0 <= 2.5 ? (x2 <= 0.5 ? (x0 <= 0.5 ? -2.9982049833333337 : -11.81656188095238) : (x0 <= 0.5 ? (x2 <= 5.5 ? 3.527116958333334 : 2.2716541025641033) : (x1 <= 21 ? -2.4379332499999995 : 1.089133574074074))) : (x1 <= 15 ? -34.437279499999995 : (x2 <= 5.5 ? -29.591808222222223 : -26.17575745833333))))+
((x0 <= 2.5 ? (x2 <= 0.5 ? (x0 <= 0.5 ? -4.7312112708333345 : -10.581363404761905) : (x0 <= 0.5 ? (x2 <= 5.5 ? 1.4759282777777782 : 2.76480175) : (x2 <= 5.5 ? -4.217865116666665 : -2.894523124999999))) : (x1 <= 15 ? -33.71025146666666 : (x2 <= 5.5 ? -25.975093145833334 : -26.330970129629623))))+
((x0 <= 2.5 ? (x2 <= 0.5 ? (x0 <= 0.5 ? -6.7581408666666665 : -15.4198430625) : (x0 <= 0.5 ? (x2 <= 5.5 ? 2.9661092291666664 : 3.7473101515151517) : (x1 <= 21 ? -5.442494545454545 : -1.0039526666666665))) : (x1 <= 15 ? -34.58216886904762 : (x2 <= 5.5 ? -25.710765583333334 : -25.39579464583333))))+
((x0 <= 2.5 ? (x1 <= 15 ? (x0 <= 0.5 ? -5.761857033333334 : -12.014611564102562) : (x0 <= 0.5 ? (x1 <= 21 ? 0.6730843333333343 : 2.807315190476191) : (x1 <= 21 ? 0.2992518888888891 : -1.5611711))) : (x1 <= 15 ? -33.93390521428571 : (x1 <= 21 ? -25.7663371875 : -26.0567322))))+
((x0 <= 2.5 ? (x1 <= 15 ? (x0 <= 0.5 ? -5.198211666666667 : -12.237861562500001) : (x0 <= 0.5 ? (x2 <= 5.5 ? 1.80067825 : 5.220109407407408) : (x1 <= 21 ? -2.246646351851852 : -2.228760416666666))) : (x2 <= 0.5 ? -35.34895457575758 : (x1 <= 21 ? -27.67340835555556 : -27.93225685185185))))+
((x0 <= 2.5 ? (x1 <= 15 ? (x0 <= 0.5 ? -6.48366737878788 : -10.849618316666668) : (x0 <= 0.5 ? (x2 <= 5.5 ? 4.875813083333332 : 4.510858800000001) : (x1 <= 21 ? -2.171379333333333 : -2.7624089333333326))) : (x2 <= 0.5 ? -35.4456078125 : (x2 <= 5.5 ? -25.73767403333333 : -25.131715893939393)))))/64.;

                        else throw std::runtime_error("unexpected arm");
                        SharedRuleDecision decision{score>0,b,(home+1)%3,24.,1.,gross,quote,gross-quote};
                        net_prediction=score;
                        relief=static_cast<int>(x2);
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
