#include <bits/stdc++.h>
#include "v1_models.hpp"
void Require(bool ok, const std::string& why) { if (!ok) throw std::runtime_error(why); }
std::uint64_t Mix(std::uint64_t& s) {   // splitmix64
    std::uint64_t z = (s += 0x9e3779b97f4a7c15ULL);
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL; z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL; return z ^ (z >> 31);
}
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

int main(int argc,char** argv){
V1Models models[3];const int lag_of[3]={5,10,20};models[2].Load("cloud-v1-531/inputs/m20.bin");
std::cout<<"label,index,t,position,arm,requests,replica_reads,replica_writes,copies,busiest_requests,reads\n";
for(int z=1;z<argc;z++){
auto in=ReadInput(argv[z]);const int entities=in.entities;
struct Request {std::uint16_t bucket;bool write;std::uint32_t entity;};
for(int index=0;index<in.count;index++){
const auto& w = in.windows[index]; std::vector<Request> requests;
        for (std::size_t b = 0; b < B; ++b) { for (int i = 0; i < w.reads[b]; ++i) requests.push_back({static_cast<std::uint16_t>(b), false, 0}); for (int i = 0; i < w.writes[b]; ++i) requests.push_back({static_cast<std::uint16_t>(b), true, 0}); }
        std::uint64_t s = in.seed * 1000003ULL + static_cast<std::uint64_t>(w.t);
        for (std::size_t i = requests.size(); i > 1; --i) std::swap(requests[i - 1], requests[Mix(s) % i]);
        for (auto& r : requests) r.entity = static_cast<std::uint32_t>(Mix(s) % entities);
        
for(int pos=0;pos<6;pos++){
int arm=w.order[pos];
std::vector<Copy> plan;
        const Arm& policy = kArm[arm];
        if (policy.model != kNone) {
            static std::vector<float> x; std::vector<double> p(B); const std::int32_t* seen = w.past + (kPast - policy.lag) * B;
            if (policy.model == kLast) for (std::size_t b = 0; b < B; ++b) p[b] = seen[b];
            else { const auto& m = models[std::find(lag_of, lag_of + 3, policy.lag) - lag_of]; V1Models::Features(w.past + (kPast - policy.lag - 7) * B, x); if (policy.model == kFeedForward) m.FeedForward(x, p); else m.Lstm(x, p); }
            plan = Plan(p, in, 16, 16 / 2);
            if (policy.gate) Gate(plan, p, seen, w.past_writes + (kPast - policy.lag) * B, in, 16);
        }
        
int ar[B]={}, dst[B],rr=0,rw=0,peak=0,reads=0;
std::fill(dst,dst+B,-1);for(auto c:plan) dst[c.bucket]=c.target;
for(size_t i=0;i<requests.size();i+=64){
int loads[16]={};
for(size_t j=i;j<std::min(i+64,requests.size());j++){
auto q=requests[j];int b=q.bucket,h=in.node_of[b];
if(q.write){loads[h]++;if(dst[b]>=0){rw++;loads[dst[b]]++;}}
else{reads++;if(dst[b]>=0 && ar[b]++%2){loads[dst[b]]++;rr++;}else loads[h]++;}
}
peak+=*std::max_element(loads,loads+16);
}
std::cout<<std::filesystem::path(argv[z]).stem().string()<<','<<index<<','<<w.t<<','<<pos<<','<<policy.name<<','<<requests.size()<<','<<rr<<','<<rw<<','<<plan.size()<<','<<peak<<','<<reads<<'\n';
}}}}
