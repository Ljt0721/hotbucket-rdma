#include "hotbucket/remote_kv.hpp"
#include <iostream>
#include <stdexcept>
using namespace hotbucket;
#define CHECK(x) do { if (!(x)) throw std::runtime_error(std::string("failed: ") + #x + " line " + std::to_string(__LINE__)); } while (0)
static KvMessage Msg(KvOp op, std::uint32_t bucket, std::uint64_t key, std::uint64_t generation = 0) {
    KvMessage m; m.op = op; m.bucket = bucket; m.key = key; m.generation = generation; return m;
}
int main() {
    // 2 nodes, 4 buckets: bucket 2 lives on node 0, its copy on node 1.
    KvMemoryStore home(0, 2, 4), other(1, 2, 4);
    auto put = Msg(KvOp::WriteThrough, 2, 6); put.records = {KvRecord{6, 1, {1, 2, 3}}};
    CHECK(DecodeKvMessage(EncodeKvMessage(put)).records[0].version == 1);
    CHECK(home.Execute(put).status == KvStatus::Ok);                       // create
    CHECK(home.used_bytes() == 3);
    CHECK(home.Execute(put).status == KvStatus::Conflict);                 // same version is refused
    CHECK(other.Execute(put).status == KvStatus::Invalid);                 // generation 0 only at the home server
    auto snap = home.Execute(Msg(KvOp::SnapshotBucket, 2, 0)); CHECK(snap.records.size() == 1 && snap.records[0].version == 1);
    snap.op = KvOp::InstallReplica; snap.generation = 7; snap.expires_after = 1;
    CHECK(other.Execute(snap).status == KvStatus::Ok);
    auto copy = put; copy.generation = 7; copy.records[0] = KvRecord{6, 5, {9, 9, 9, 9, 9}}; auto main_ = copy; main_.generation = 0;
    CHECK(home.Execute(main_).status == KvStatus::Ok && other.Execute(copy).status == KvStatus::Ok);
    CHECK(home.used_bytes() == 5 && other.used_bytes() == 5);
    const auto a = home.Execute(Msg(KvOp::GetPrimary, 2, 6)), b = other.Execute(Msg(KvOp::GetReplica, 2, 6, 7));
    CHECK(a.records[0].value == b.records[0].value && a.records[0].version == 5 && b.records[0].version == 5);
    auto stale = copy; stale.generation = 6; stale.records[0].version = 8; CHECK(other.Execute(stale).status == KvStatus::Conflict);
    auto unknown = copy; unknown.key = 10; unknown.records[0] = KvRecord{10, 9, {1}}; CHECK(other.Execute(unknown).status == KvStatus::NotFound);
    auto wrong = put; wrong.key = 7; CHECK(home.Execute(wrong).status == KvStatus::Invalid);
    auto zero = put; zero.records[0].version = 0; CHECK(home.Execute(zero).status == KvStatus::Invalid);
    KvMessage advance; advance.op = KvOp::AdvanceWindow; advance.window = 1; CHECK(other.Execute(advance).status == KvStatus::Ok);
    copy.records[0].version = 11; CHECK(other.Execute(copy).status == KvStatus::ReplicaUnavailable); CHECK(other.used_bytes() == 0);
    // the older invalidating update must still move past coordinator-assigned versions
    auto update = Msg(KvOp::Update, 2, 6); update.records = {KvRecord{6, 0, {4}}};
    const auto updated = home.Execute(update); CHECK(updated.status == KvStatus::Ok && updated.generation == 6);
    std::cout << "write_through_tests_passed\n";
}
