/************************************************************************
Copyright 2017-2019 eBay Inc.
Author/Developer(s): Jung-Sang Ahn

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
**************************************************************************/

#pragma once

#include "attr_unused.hxx"
#include "in_memory_log_store.hxx"
#include "logger_wrapper.hxx"

#include "test_common.h"

#include <cassert>
#include <functional>
#include <limits>
#include <list>
#include <map>
#include <set>
#include <sstream>

#define INT_UNUSED      int ATTR_UNUSED
#define VOID_UNUSED     void ATTR_UNUSED
#define STR_UNUSED      std::string ATTR_UNUSED
#define _msg(...)       TestSuite::_msg(__VA_ARGS__);

using namespace nuraft;

namespace raft_functional_common {

inline std::ostream& operator<<(std::ostream& os, raft_server::PrioritySetResult res) {
    if (res == raft_server::PrioritySetResult::SET)
        os << "SET";
    else if (res == raft_server::PrioritySetResult::IGNORED)
        os << "IGNORED";
    else
        os << "BROADCAST";
    return os;
}

class TestSm : public state_machine {
public:
    TestSm(SimpleLogger* logger = nullptr)
        : customBatchSize(0)
        , lastCommittedConfigIdx(0)
        , targetSnpReadFailures(0)
        , snpDelayMs(0)
        , targetSnpObjRestarts(0)
        , snpObjRestartTo(0)
        , keepReceivedSnapshotApart(false)
        , numSnapshotCreations(0)
        , numSnapshotApplies(0)
        , myLog(logger)
    {
        (void)myLog;
    }

    ~TestSm() {}

    ptr<buffer> commit(const ulong log_idx, buffer& data) {
        std::lock_guard<std::mutex> ll(dataLock);
        if (!matchesPreCommit(log_idx, data)) numCommitsWithoutPreCommit++;
        commits[log_idx] = buffer::copy(data);

        ptr<buffer> ret = buffer::alloc(sizeof(ulong));
        buffer_serializer bs(ret);
        bs.put_u64(log_idx);
        commitResults[log_idx] = ret;
        return ret;
    }

    void commit_config(const ulong log_idx, ptr<cluster_config>& new_conf) {
        lastCommittedConfigIdx = log_idx;
    }

    ptr<buffer> pre_commit(const ulong log_idx, buffer& data) {
        std::lock_guard<std::mutex> ll(dataLock);
        if (preCommits.count(log_idx)) numRepeatedPreCommits++;
        preCommits[log_idx] = buffer::copy(data);
        preCommitIdxs.push_back(log_idx);
        preCommitsAndRollbacks.emplace_back(true, log_idx);

        ptr<buffer> ret = buffer::alloc(sizeof(ulong));
        buffer_serializer bs(ret);
        bs.put_u64(log_idx);
        return ret;
    }

    void rollback(const ulong log_idx, buffer& data) {
        std::lock_guard<std::mutex> ll(dataLock);
        if (!matchesPreCommit(log_idx, data)) numRollbacksWithoutPreCommit++;
        rollbacks.push_back(log_idx);
        preCommitsAndRollbacks.emplace_back(false, log_idx);
        preCommits.erase(log_idx);
        events.push_back("rollback " + std::to_string(log_idx));
    }

    void rollback_config(const ulong log_idx, ptr<cluster_config>& conf) {
        std::lock_guard<std::mutex> ll(dataLock);
        events.push_back("rollback_config " + std::to_string(log_idx));
    }

    void save_logical_snp_obj(snapshot& s,
                              ulong& obj_id,
                              buffer& data,
                              bool is_first_obj,
                              bool is_last_obj)
    {
        if (snpDelayMs) {
            TestSuite::sleep_ms(snpDelayMs);
        }

        if (!is_first_obj && targetSnpObjRestarts > 0) {
            // Like a state machine that lost its receive in progress:
            // ask to restart the transfer, by default from the first object.
            targetSnpObjRestarts--;
            obj_id = snpObjRestartTo;
            return;
        }

        if (obj_id == 0) {
            // Special object containing metadata.
            if (keepReceivedSnapshotApart) receivedCommits.clear();
            // Request next object.
            obj_id++;
            return;
        }

        if (data.size() == sizeof(ulong)) {
            // Special object representing config change.
            // Nothing to do for state machine.
            // Request next object.
            obj_id++;
            return;
        }

        buffer_serializer bs(data);
        ulong log_idx = bs.get_u64();

        // In this test state machine implementation,
        // obj id should be always the same as log index.
        assert(log_idx == obj_id);

        int32 data_size = bs.get_i32();
        ptr<buffer> data_commit = buffer::alloc(data_size);
        bs.get_buffer( data_commit );

        if (keepReceivedSnapshotApart) {
            receivedCommits[log_idx] = data_commit;
        } else {
            commits[log_idx] = data_commit;

            ptr<buffer> data_precommit = buffer::copy(*data_commit);
            preCommits[log_idx] = data_precommit;
        }

        // Request next object.
        obj_id++;
    }

    bool apply_snapshot(snapshot& s) {
        {   std::lock_guard<std::mutex> ll(dataLock);
            events.push_back("apply_snapshot " +
                             std::to_string(s.get_last_log_idx()));
            for (auto& entry: receivedCommits) {
                commits[entry.first] = entry.second;
                preCommits[entry.first] = buffer::copy(*entry.second);
            }
            receivedCommits.clear();
        }
        std::lock_guard<std::mutex> ll(lastSnapshotLock);
        // NOTE: We only handle logical snapshot.
        ptr<buffer> snp_buf = s.serialize();
        lastSnapshot = snapshot::deserialize(*snp_buf);
        numSnapshotApplies++;
        return true;
    }

    int read_logical_snp_obj(snapshot& s,
                             void*& user_snp_ctx,
                             ulong obj_id,
                             ptr<buffer>& data_out,
                             bool& is_last_obj)
    {
        if (!user_snp_ctx) {
            // Create a dummy context with a magic number.
            int ctx = 0xabcdef;
            user_snp_ctx = malloc( sizeof(ctx) );
            memcpy(user_snp_ctx, &ctx, sizeof(ctx));

            std::lock_guard<std::mutex> ll(openedUserCtxsLock);
            openedUserCtxs.insert(user_snp_ctx);
        }

        if (targetSnpReadFailures > 0) {
            targetSnpReadFailures--;
            return -1;
        }

        if (obj_id == 0) {
            // First object contains metadata:
            //   Put first log index and the last log index.
            data_out = buffer::alloc( sizeof(ulong) * 2 );
            buffer_serializer bs(data_out);

            ulong first_idx = 0;
            auto entry = commits.begin();
            if (entry != commits.end()) {
                first_idx = entry->first;
            }

            bs.put_u64(first_idx);
            bs.put_u64(s.get_last_log_idx());

            if (!first_idx) {
                // It means that no data in the state machine.
                is_last_obj = true;
            }
            return 0;
        }

        // Otherwise:
        //   just copy data corresponding to obj id (== log number).
        auto entry = commits.find(obj_id);
        if (entry == commits.end()) {
            // Corresponding log number doesn't exist,
            // it happens when that log number is used for config change.
            data_out = buffer::alloc( sizeof(ulong) );
            buffer_serializer bs(data_out);
            bs.put_u64( obj_id );
        } else {
            ptr<buffer> local_data = entry->second;
            data_out = buffer::alloc( sizeof(ulong) + sizeof(int32) +
                                      local_data->size() );
            buffer_serializer bs(data_out);
            bs.put_u64( obj_id );
            bs.put_i32( (int32)local_data->size() );
            bs.put_buffer( *local_data );
        }

        if (obj_id == s.get_last_log_idx()) {
            is_last_obj = true;
        }

        return 0;
    }

    void free_user_snp_ctx(void*& user_snp_ctx) {
        if (!user_snp_ctx) return;

        int ctx = 0;
        memcpy(&ctx, user_snp_ctx, sizeof(ctx));
        // Check magic number.
        assert(ctx == 0xabcdef);
        free(user_snp_ctx);

        std::lock_guard<std::mutex> ll(openedUserCtxsLock);
        openedUserCtxs.erase(user_snp_ctx);
    }

    size_t getNumOpenedUserCtxs() const {
        std::lock_guard<std::mutex> ll(openedUserCtxsLock);
        return openedUserCtxs.size();
    }

    ptr<snapshot> last_snapshot() {
        std::lock_guard<std::mutex> ll(lastSnapshotLock);
        return lastSnapshot;
    }

    ulong last_commit_index() {
        std::lock_guard<std::mutex> ll(dataLock);
        auto entry = commits.rbegin();
        if (entry == commits.rend()) return 0;
        return std::max(entry->first, lastCommittedConfigIdx.load());
    }

    void create_snapshot(snapshot& s,
                         async_result<bool>::handler_type& when_done)
    {
        {   std::lock_guard<std::mutex> ll(lastSnapshotLock);
            // NOTE: We only handle logical snapshot.
            ptr<buffer> snp_buf = s.serialize();
            lastSnapshot = snapshot::deserialize(*snp_buf);
            numSnapshotCreations++;
        }
        ptr<std::exception> except(nullptr);
        bool ret = true;
        when_done(ret, except);
    }

    void set_next_batch_size_hint_in_bytes(ulong to) {
        customBatchSize = to;
    }

    int64 get_next_batch_size_hint_in_bytes() {
        return customBatchSize;
    }

    uint64_t adjust_commit_index(const adjust_commit_index_params& params) {
        std::lock_guard<std::mutex> l(serversForCommitLock);
        if (serversForCommit.empty()) {
            return params.expected_commit_index_;
        }

        uint64_t min_index = std::numeric_limits<uint64_t>::max();
        for (int srv_id: serversForCommit) {
            auto entry = params.peer_index_map_.find(srv_id);
            if (entry == params.peer_index_map_.end()) {
                // Something went wrong.
                assert(0);
                return params.expected_commit_index_;
            }
            min_index = std::min(entry->second, min_index);
        }
        return min_index;
    }

    const std::list<uint64_t>& getRollbackIdxs() const {
        return rollbacks;
    }

    const std::list<uint64_t>& getPreCommitIdxs() const {
        return preCommitIdxs;
    }

    uint64_t getNumCommitsWithoutPreCommit() const {
        std::lock_guard<std::mutex> ll(dataLock);
        return numCommitsWithoutPreCommit;
    }

    uint64_t getNumRollbacksWithoutPreCommit() const {
        std::lock_guard<std::mutex> ll(dataLock);
        return numRollbacksWithoutPreCommit;
    }

    // Pre-commits of an index that is still pre-committed (not rolled back).
    uint64_t getNumRepeatedPreCommits() const {
        std::lock_guard<std::mutex> ll(dataLock);
        return numRepeatedPreCommits;
    }

    // Pre-commits (`true`) and rollbacks (`false`) in call order.
    const std::list<std::pair<bool, uint64_t>>& getPreCommitsAndRollbacks() const {
        return preCommitsAndRollbacks;
    }

    /**
     * `rollback`, `rollback_config` and `apply_snapshot` calls, in order.
     */
    std::list<std::string> getEvents() const {
        std::lock_guard<std::mutex> ll(dataLock);
        return events;
    }

    bool isSame(const TestSm& with, bool check_precommit = false) {
        // NOTE:
        //   To avoid false alarm by TSAN (regarding lock order inversion),
        //   always grab lock of the smaller address one first.
        if (this < &with) {
            std::lock_guard<std::mutex> ll_mine(dataLock);
            std::lock_guard<std::mutex> ll_with(with.dataLock);
        } else {
            std::lock_guard<std::mutex> ll_with(with.dataLock);
            std::lock_guard<std::mutex> ll_mine(dataLock);
        }

        if (check_precommit) {
            if (preCommits.size() != with.preCommits.size()) return false;
            for (auto& e1: preCommits) {
                auto e2 = with.preCommits.find(e1.first);
                if (e2 == with.preCommits.end()) return false;

                ptr<buffer> e1_buf = e1.second;
                ptr<buffer> e2_buf = e2->second;
                if (e1_buf->size() != e2_buf->size()) return false;

                e1_buf->pos(0);
                e2_buf->pos(0);
                if ( memcmp( e1_buf->data(),
                             e2_buf->data(),
                             e1_buf->size() ) ) return false;
            }
        }

        if (commits.size() != with.commits.size()) return false;
        for (auto& e1: commits) {
            auto e2 = with.commits.find(e1.first);
            if (e2 == with.commits.end()) return false;

            ptr<buffer> e1_buf = e1.second;
            ptr<buffer> e2_buf = e2->second;
            if (e1_buf->size() != e2_buf->size()) return false;

            e1_buf->pos(0);
            e2_buf->pos(0);
            if ( memcmp( e1_buf->data(),
                         e2_buf->data(),
                         e1_buf->size() ) ) return false;
        }

        return true;
    }

    ulong isCommitted(const std::string& msg) {
        std::lock_guard<std::mutex> ll(dataLock);
        for (auto& entry: commits) {
            ptr<buffer> bb = entry.second;
            bb->pos(0);
            const char* str = bb->get_str();
            bb->pos(0);
            if (std::string(str) == msg) {
                return entry.first;
            }
        }
        return 0;
    }

    ptr<buffer> getData(ulong log_idx) const {
        std::lock_guard<std::mutex> ll(dataLock);
        auto entry = commits.find(log_idx);
        if (entry == commits.end()) return nullptr;
        return entry->second;
    }

    // The buffer `commit` returned for `log_idx`, if anybody still holds it.
    ptr<buffer> getHeldCommitResult(ulong log_idx) const {
        std::lock_guard<std::mutex> ll(dataLock);
        auto entry = commitResults.find(log_idx);
        if (entry == commitResults.end()) return nullptr;
        return entry->second.lock();
    }

    void truncateData(ulong log_idx_upto) {
        auto entry = preCommits.lower_bound(log_idx_upto);
        preCommits.erase(entry, preCommits.end());
        auto entry2 = commits.lower_bound(log_idx_upto);
        commits.erase(entry2, commits.end());

        if (lastCommittedConfigIdx > log_idx_upto) {
            lastCommittedConfigIdx = log_idx_upto;
        }
    }

    void setSnpReadFailure(int num_failures) {
        targetSnpReadFailures = num_failures;
    }

    void setSnpDelay(size_t delay_ms) {
        snpDelayMs = delay_ms;
    }

    void setSnpObjRestart(int num, ulong restart_to = 0) {
        targetSnpObjRestarts = num;
        snpObjRestartTo = restart_to;
    }

    int getSnpObjRestart() const {
        return targetSnpObjRestarts;
    }

    bool keeps_received_snapshot_apart() {
        return keepReceivedSnapshotApart;
    }

    void setKeepReceivedSnapshotApart(bool to) {
        keepReceivedSnapshotApart = to;
    }

    void setServersForCommit(const std::list<int>& src) {
        std::lock_guard<std::mutex> l(serversForCommitLock);
        serversForCommit = src;
    }

    uint64_t getNumSnapshotCreations() const {
        return numSnapshotCreations;
    }

    uint64_t getNumSnapshotApplies() const {
        return numSnapshotApplies;
    }

private:
    // Caller holds `dataLock`.
    bool matchesPreCommit(ulong log_idx, buffer& data) const {
        auto entry = preCommits.find(log_idx);
        if (entry == preCommits.end()) return false;
        const ptr<buffer>& pre = entry->second;
        size_t len = data.size() - data.pos();
        return pre->size() == len &&
               !memcmp(pre->data_begin(), data.data(), len);
    }

    std::map<uint64_t, ptr<buffer>> preCommits;
    std::list<uint64_t> preCommitIdxs;
    std::list<std::pair<bool, uint64_t>> preCommitsAndRollbacks;
    uint64_t numCommitsWithoutPreCommit = 0;
    uint64_t numRollbacksWithoutPreCommit = 0;
    uint64_t numRepeatedPreCommits = 0;
    std::map<uint64_t, ptr<buffer>> commits;
    std::map<uint64_t, std::weak_ptr<buffer>> commitResults;
    // Objects of the snapshot in transfer, see `keepReceivedSnapshotApart`.
    std::map<uint64_t, ptr<buffer>> receivedCommits;
    std::list<uint64_t> rollbacks;
    std::list<std::string> events;
    mutable std::mutex dataLock;

    ptr<snapshot> lastSnapshot;
    mutable std::mutex lastSnapshotLock;

    std::atomic<uint64_t> customBatchSize;

    std::atomic<uint64_t> lastCommittedConfigIdx;

    std::atomic<int> targetSnpReadFailures;

    std::atomic<size_t> snpDelayMs;

    std::atomic<int> targetSnpObjRestarts;

    std::atomic<ulong> snpObjRestartTo;

    /**
     * If `true`, received snapshot objects go to `receivedCommits`,
     * and only `apply_snapshot` moves them to `commits`.
     */
    std::atomic<bool> keepReceivedSnapshotApart;

    std::set<void*> openedUserCtxs;
    mutable std::mutex openedUserCtxsLock;

    /**
     * If non-empty, the commit index will be min(log index of servers).
     */
    std::list<int> serversForCommit;
    mutable std::mutex serversForCommitLock;

    std::atomic<uint64_t> numSnapshotCreations;

    std::atomic<uint64_t> numSnapshotApplies;

    SimpleLogger* myLog;
};

class TestMgr : public state_mgr {
public:
    TestMgr(int srv_id,
            const std::string& endpoint)
        : myId(srv_id)
        , myEndpoint(endpoint)
        , curLogStore( cs_new<inmem_log_store>() )
    {
        mySrvConfig = cs_new<srv_config>
                      ( srv_id,
                        1,
                        endpoint,
                        "server " + std::to_string(srv_id),
                        false,
                        50 );

        savedConfig = cs_new<cluster_config>();
        savedConfig->get_servers().push_back(mySrvConfig);
    }
    ~TestMgr() {}

    ptr<cluster_config> load_config() {
        return savedConfig;
    }
    void save_config(const cluster_config& config) {
        ptr<buffer> buf = config.serialize();
        savedConfig = cluster_config::deserialize(*buf);
    }
    void save_state(const srv_state& state) {
        ptr<buffer> buf = state.serialize();
        savedState = srv_state::deserialize(*buf);
    }
    ptr<srv_state> read_state() {
        return savedState;
    }
    ptr<log_store> load_log_store() {
        return curLogStore;
    }
    int32 server_id() {
        return myId;
    }
    void system_exit(const int exit_code) {
        abort();
    }

    ptr<srv_config> get_srv_config() const { return mySrvConfig; }

    void set_disk_delay(raft_server* raft, size_t delay_ms) {
        curLogStore->set_disk_delay(raft, delay_ms);
    }

    ptr<inmem_log_store> get_inmem_log_store() const { return curLogStore; }

private:
    int myId;
    std::string myEndpoint;
    ptr<inmem_log_store> curLogStore;
    ptr<srv_config> mySrvConfig;
    ptr<cluster_config> savedConfig;
    ptr<srv_state> savedState;
};

// Waits until `cond` holds, for at most `timeout_ms` of wall-clock time. It
// polls, so the test waits no longer than it must, and a slow machine waits
// longer, up to that limit.
// Returns `cond()`, so a caller can check it: `CHK_TRUE( wait_until(...) )`.
static bool ATTR_UNUSED wait_until(std::function<bool()> cond,
                                   size_t timeout_ms,
                                   size_t poll_ms = 10) {
    TestSuite::Timer timer(timeout_ms);
    while (!timer.timeout()) {
        if (cond()) return true;
        TestSuite::sleep_ms(poll_ms);
    }
    return cond();
}

static VOID_UNUSED reset_log_files() {
    // `srv*.log*`: a stale rotated `srv<N>.log.1` makes SimpleLogger log into it
    // instead of `srv<N>.log`.
    std::stringstream ss;
    ss << "srv*.log* ";

#if defined(__linux__) || defined(__APPLE__) || defined(__FreeBSD__)
    std::string cmd = "rm -f base.log " + ss.str() + "2> /dev/null";
    FILE* fp = popen(cmd.c_str(), "r");
    int r = pclose(fp);
    (void)r;

#elif defined(WIN32) || defined(_WIN32)
    std::string cmd = "del /s /f /q base.log " + ss.str() + "> NUL";
    int r = system(cmd.c_str());
    (void)r;

#else
    #makeerror "not supported platform"
#endif
}

} // namespace raft_functional_common

