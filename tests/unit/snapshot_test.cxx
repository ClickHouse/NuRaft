/************************************************************************
Copyright 2017-present eBay Inc.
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

#include "debugging_options.hxx"
#include "fake_network.hxx"
#include "raft_package_fake.hxx"
#include "fake_executer.hxx"

#include "event_awaiter.hxx"
#include "raft_params.hxx"
#include "snapshot_sync_ctx.hxx"
#include "test_common.h"

#include <atomic>
#include <map>
#include <mutex>
#include <stdio.h>
#include <thread>

using namespace nuraft;
using namespace raft_functional_common;

using raft_result = cmd_result< ptr<buffer> >;

namespace snapshot_test {

class StaleSnapshotTestServer : public raft_server {
public:
    StaleSnapshotTestServer(context* ctx, const init_options& opt)
        : raft_server(ctx, opt)
        {}

    bool handle_stale_final_snapshot_as_leader(snapshot_sync_req& req) {
        std::unique_lock<std::recursive_mutex> guard(lock_);
        role_ = srv_role::leader;
        quick_commit_index_ = req.get_snapshot().get_last_log_idx();
        bool ret = handle_snapshot_sync_req(req, guard);
        state_->set_receiving_snapshot(false);
        return ret;
    }
};

class BlockingUserCtxSm : public raft_functional_common::TestSm
{
public:
    nuraft::EventAwaiter read_started;
    nuraft::EventAwaiter release_read;
    std::atomic<size_t> free_count{0};

    int read_logical_snp_obj(snapshot& s,
                             void*& user_snp_ctx,
                             ulong obj_id,
                             ptr<buffer>& data_out,
                             bool& is_last_obj) override
    {
        int rc = raft_functional_common::TestSm::read_logical_snp_obj(
            s, user_snp_ctx, obj_id, data_out, is_last_obj);
        read_started.invoke();
        release_read.wait();
        return rc;
    }

    void free_user_snp_ctx(void*& user_snp_ctx) override
    {
        if (user_snp_ctx)
        {
            free_count.fetch_add(1);
        }
        raft_functional_common::TestSm::free_user_snp_ctx(user_snp_ctx);
        user_snp_ctx = nullptr;
    }
};

// Like Keeper, applies only the snapshot whose last object was saved last.
class LastObjectRaceSm : public raft_functional_common::TestSm
{
public:
    static const size_t WAIT_LIMIT_MS = 10000;

    raft_server* server = nullptr;
    ulong blockIdx = 0;
    nuraft::EventAwaiter commitStarted;
    nuraft::EventAwaiter releaseCommit;
    std::map<ulong, nuraft::EventAwaiter> saved;
    // Runs in the save of a first object that is not the last one, under `lock_`.
    std::function<void()> inFirstObjSave;

    std::mutex recordLock;
    ulong pendingIdx = 0;
    ulong pendingTerm = 0;
    std::string saves;
    std::string applies;
    size_t unpausedApplies = 0;

    ptr<buffer> commit(const ulong log_idx, buffer& data) override
    {
        if (log_idx == blockIdx)
        {
            commitStarted.invoke();
            releaseCommit.wait_ms(WAIT_LIMIT_MS);
        }
        return raft_functional_common::TestSm::commit(log_idx, data);
    }

    void save_logical_snp_obj(snapshot& s,
                              ulong& obj_id,
                              buffer& data,
                              bool is_first_obj,
                              bool is_last_obj) override
    {
        if (is_last_obj)
        {
            std::lock_guard<std::mutex> l(recordLock);
            pendingIdx = s.get_last_log_idx();
            pendingTerm = s.get_last_log_term();
            if (!saves.empty()) saves += ", ";
            saves += std::to_string(pendingIdx);
        }
        raft_functional_common::TestSm::save_logical_snp_obj(
            s, obj_id, data, is_first_obj, is_last_obj);
        if (is_last_obj)
        {
            auto entry = saved.find(s.get_last_log_idx());
            if (entry != saved.end()) entry->second.invoke();
        }
        if (is_first_obj && !is_last_obj && inFirstObjSave) inFirstObjSave();
    }

    bool apply_snapshot(snapshot& s) override
    {
        {
            std::lock_guard<std::mutex> l(recordLock);
            if (!server->is_state_machine_execution_paused()) unpausedApplies++;
            bool is_pending = s.get_last_log_idx() == pendingIdx &&
                              s.get_last_log_term() == pendingTerm;
            if (!applies.empty()) applies += ", ";
            applies += (is_pending ? "applied " : "refused ") +
                       std::to_string(s.get_last_log_idx());
            // Keeper throws on a refused snapshot and the server exits.
            if (!is_pending) return true;
            pendingIdx = 0;
            pendingTerm = 0;
        }
        return raft_functional_common::TestSm::apply_snapshot(s);
    }
};

static ptr<buffer> make_test_msg(const std::string& test_msg) {
    ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
    msg->put(test_msg);
    return msg;
}

static ptr<buffer> make_resp_appendix_ctx(uint8_t order) {
    ptr<buffer> ctx = buffer::alloc(2);
    buffer_serializer bs(*ctx);
    bs.put_u8(0);
    bs.put_u8(order);
    return ctx;
}

static int append_and_replicate(RaftPkg& leader,
                                const std::vector<RaftPkg*>& pkgs,
                                size_t begin,
                                size_t count) {
    for (size_t ii = begin; ii < begin + count; ++ii) {
        ptr< cmd_result< ptr<buffer> > > ret =
            leader.raftServer->append_entries(
                { make_test_msg("test" + std::to_string(ii)) } );
        CHK_TRUE( ret->get_accepted() );

        leader.fNet->execReqResp();
        leader.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }
    return 0;
}

int snapshot_basic_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Append a message using separate thread.
    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    for (size_t ii=0; ii<5; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        exec_args.setMsg(msg);
        exec_args.eaExecuter.invoke();

        // Wait for executer thread.
        TestSuite::sleep_ms(EXECUTOR_WAIT_MS);

        CHK_NULL( exec_args.getMsg().get() );

        // NOTE: Send it to S2 only, S3 will be lagging behind.
        s1.fNet->execReqResp("S2"); // replication.
        s1.fNet->execReqResp("S2"); // commit.
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.
    }
    // Make req to S3 failed.
    s1.fNet->makeReqFail("S3");

    // Trigger heartbeat to S3, it will initiate snapshot transmission.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->execReqResp();

    // Send the entire snapshot.
    do {
        s1.fNet->execReqResp();
    } while (s3.raftServer->is_receiving_snapshot());

    s1.fNet->execReqResp(); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // State machine should be identical.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    // There shouldn't be any open snapshot ctx.
    CHK_Z( s1.getTestSm()->getNumOpenedUserCtxs() );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    f_base->destroy();

    return 0;
}

// The voters, how many of them (the last ones) receive a snapshot, whether
// S1 excludes them, the custom commit and election quorums of S1 (0: the
// default), and the number of follower acks S1 needs to commit. An
// `acks_to_commit` above the healthy follower count means S1 never commits
// within the test.
struct SnpReceiverQuorumCase {
    size_t num_voters;
    size_t num_receivers;
    bool exclude_receivers;
    int32 custom_commit_quorum;
    int32 custom_election_quorum;
    size_t acks_to_commit;
};

static const SnpReceiverQuorumCase snp_receiver_quorum_cases[] = {
    {2, 1, true, 0, 0, 0},
    {3, 2, true, 0, 0, 1},
    {4, 1, true, 0, 0, 2},
    {4, 3, true, 0, 0, 2},
    {5, 2, true, 0, 0, 2},
    {5, 4, true, 0, 0, 2},
    {5, 2, true, 2, 0, 1},
    {5, 2, true, 4, 0, 3},
    {5, 2, true, 4, 2, 3},
    {5, 1, true, 5, 1, 4},
    {5, 2, true, 0, 4, 2},
    {5, 2, false, 0, 2, 2},
    {5, 0, true, 0, 2, 2},
    {2, 1, true, 0, 1, 1},
    {2, 0, true, 0, 0, 1},
    {2, 1, false, 0, 0, 1},
};

static ptr<raft_result> append_one(RaftPkg& leader) {
    std::string test_msg = "test";
    ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
    msg->put(test_msg);
    return leader.raftServer->append_entries( {msg} );
}

// S1 excludes the voters receiving a snapshot from the commit quorum, and
// commits a new entry exactly at the follower ack the case expects.
int snapshot_receivers_keep_commit_quorum_test(size_t variant) {
    const SnpReceiverQuorumCase& tc = snp_receiver_quorum_cases[variant];
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::vector< ptr<RaftPkg> > servers;
    std::vector<RaftPkg*> pkgs;
    for (size_t ii = 1; ii <= tc.num_voters; ++ii) {
        servers.push_back( cs_new<RaftPkg>( f_base, (int)ii,
                                            "S" + std::to_string(ii) ) );
        pkgs.push_back( servers.back().get() );
    }
    RaftPkg& s1 = *pkgs[0];
    // The healthy followers are pkgs[1 .. num_healthy].
    size_t num_healthy = tc.num_voters - 1 - tc.num_receivers;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (RaftPkg* pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.exclude_snp_receiver_from_quorum_ = tc.exclude_receivers;
        if (pp == &s1) {
            param.custom_commit_quorum_size_ = tc.custom_commit_quorum;
            param.custom_election_quorum_size_ = tc.custom_election_quorum;
        }
        pp->raftServer->update_params(param);
    }

    CHK_Z( append_and_replicate(s1, pkgs, 0, 6) );
    CHK_NONNULL( s1.fNet->getLastSnapshot(s1.raftServer.get()).get() );

    for (size_t ii = num_healthy + 1; ii < tc.num_voters; ++ii) {
        s1.fNet->setPeerSnapshotSyncNeeded(s1.raftServer.get(),
                                           pkgs[ii]->myId, true);
        s1.fNet->setPeerNextLogIdx(s1.raftServer.get(), pkgs[ii]->myId, 1);
    }
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    // Nothing is ever delivered to a receiver, so it keeps its snapshot
    // request pending and stays excluded.
    for (size_t ii = 1; ii < tc.num_voters; ++ii) {
        bool receiver = ii > num_healthy;
        CHK_EQ( receiver, s1.fNet->hasPeerSnapshotSyncCtx(s1.raftServer.get(),
                                                          pkgs[ii]->myId) );
    }
    for (size_t ii = 1; ii <= num_healthy; ++ii) {
        CHK_GT( drain_peer(s1, pkgs[ii]->myEndpoint, 10), -1 );
    }

    CHK_TRUE( append_one(s1)->get_accepted() );
    ulong new_idx = s1.raftServer->get_last_log_idx();
    for (size_t acks = 0; acks <= num_healthy; ++acks) {
        if (acks > 0) {
            // The new entry to the next healthy follower, and its ack.
            CHK_TRUE( s1.fNet->execReqResp(pkgs[acks]->myEndpoint) );
        }
        if (acks >= tc.acks_to_commit) {
            CHK_GTEQ( s1.raftServer->get_target_committed_log_idx(), new_idx );
        } else {
            CHK_GT( new_idx, s1.raftServer->get_target_committed_log_idx() );
        }
        if (acks > 0) {
            CHK_GT( drain_peer(s1, pkgs[acks]->myEndpoint, 10), -1 );
        }
    }
    for (size_t ii = num_healthy + 1; ii < tc.num_voters; ++ii) {
        CHK_TRUE( s1.fNet->hasPeerSnapshotSyncCtx(s1.raftServer.get(),
                                                  pkgs[ii]->myId) );
    }

    for (size_t ii = 1; ii < tc.num_voters; ++ii) {
        s1.fNet->makeReqFailAll(pkgs[ii]->myEndpoint);
    }
    for (RaftPkg* pp: pkgs) {
        pp->raftServer->shutdown();
    }
    f_base->destroy();

    return 0;
}

// The ack at which S1 commits a removal while a voter receives a snapshot.
int snapshot_receivers_keep_commit_quorum_on_removal_test(size_t variant) {
    struct RemovalCase {
        size_t num_voters;
        int32 custom_commit_quorum;
        int32 custom_election_quorum;
        size_t acks_to_commit;
    };
    static const RemovalCase cases[] = {
        {3, 0, 0, 1},
        {5, 0, 0, 2},
        {5, 4, 2, 3},
    };
    const RemovalCase& tc = cases[variant];
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::vector< ptr<RaftPkg> > servers;
    std::vector<RaftPkg*> pkgs;
    for (size_t ii = 1; ii <= tc.num_voters; ++ii) {
        servers.push_back( cs_new<RaftPkg>( f_base, (int)ii,
                                            "S" + std::to_string(ii) ) );
        pkgs.push_back( servers.back().get() );
    }
    RaftPkg& s1 = *pkgs[0];
    RaftPkg& receiver = *pkgs[tc.num_voters - 2];
    RaftPkg& leaving = *pkgs[tc.num_voters - 1];
    // The healthy followers are pkgs[1 .. num_healthy].
    size_t num_healthy = tc.num_voters - 3;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (RaftPkg* pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        if (pp == &s1) {
            param.exclude_snp_receiver_from_quorum_ = true;
            param.custom_commit_quorum_size_ = tc.custom_commit_quorum;
            param.custom_election_quorum_size_ = tc.custom_election_quorum;
        }
        pp->raftServer->update_params(param);
    }

    CHK_Z( append_and_replicate(s1, pkgs, 0, 6) );
    CHK_NONNULL( s1.fNet->getLastSnapshot(s1.raftServer.get()).get() );

    s1.fNet->setPeerSnapshotSyncNeeded(s1.raftServer.get(),
                                       receiver.myId, true);
    s1.fNet->setPeerNextLogIdx(s1.raftServer.get(), receiver.myId, 1);
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_TRUE( s1.fNet->hasPeerSnapshotSyncCtx(s1.raftServer.get(),
                                              receiver.myId) );
    for (size_t ii = 1; ii <= num_healthy; ++ii) {
        CHK_GT( drain_peer(s1, pkgs[ii]->myEndpoint, 10), -1 );
    }
    CHK_GT( drain_peer(s1, leaving.myEndpoint, 10), -1 );

    CHK_TRUE( s1.raftServer->remove_srv(leaving.myId)->get_accepted() );
    ptr<req_msg> leave_req = s1.fNet->getFirstPendingReq(leaving.myEndpoint);
    CHK_NONNULL( leave_req.get() );
    CHK_EQ( (int)msg_type::leave_cluster_request, (int)leave_req->get_type() );
    CHK_TRUE( s1.fNet->execReqResp(leaving.myEndpoint) );
    ulong conf_idx = s1.raftServer->get_last_log_idx();
    CHK_EQ( (int)log_val_type::conf,
            (int)s1.getTestMgr()->load_log_store()->entry_at(conf_idx)
                                                 ->get_val_type() );

    for (size_t acks = 0; acks <= num_healthy; ++acks) {
        if (acks > 0) {
            // The removal entry to the next healthy follower, and its ack.
            CHK_TRUE( s1.fNet->execReqResp(pkgs[acks]->myEndpoint) );
        }
        if (acks >= tc.acks_to_commit) {
            CHK_GTEQ( s1.raftServer->get_target_committed_log_idx(), conf_idx );
        } else {
            CHK_GT( conf_idx, s1.raftServer->get_target_committed_log_idx() );
        }
        if (acks > 0) {
            CHK_GT( drain_peer(s1, pkgs[acks]->myEndpoint, 10), -1 );
        }
    }
    CHK_TRUE( s1.fNet->hasPeerSnapshotSyncCtx(s1.raftServer.get(),
                                              receiver.myId) );

    for (size_t ii = 1; ii < tc.num_voters; ++ii) {
        s1.fNet->makeReqFailAll(pkgs[ii]->myEndpoint);
    }
    for (RaftPkg* pp: pkgs) {
        pp->raftServer->shutdown();
    }
    f_base->destroy();

    return 0;
}

// S2 receives a snapshot after S1 commits the removal of S3: S1 commits
// alone only once S3 has left, also an entry it held back.
int snapshot_receiver_waits_for_removed_server_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (RaftPkg* pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.exclude_snp_receiver_from_quorum_ = true;
        pp->raftServer->update_params(param);
    }

    CHK_Z( append_and_replicate(s1, pkgs, 0, 6) );
    CHK_NONNULL( s1.fNet->getLastSnapshot(s1.raftServer.get()).get() );
    CHK_GT( drain_peer(s1, s2.myEndpoint, 10), -1 );
    CHK_GT( drain_peer(s1, s3.myEndpoint, 10), -1 );

    CHK_TRUE( s1.raftServer->remove_srv(3)->get_accepted() );
    ptr<req_msg> leave_req = s1.fNet->getFirstPendingReq(s3.myEndpoint);
    CHK_NONNULL( leave_req.get() );
    CHK_EQ( (int)msg_type::leave_cluster_request, (int)leave_req->get_type() );
    CHK_TRUE( s1.fNet->execReqResp(s3.myEndpoint) );
    ulong conf_idx = s1.raftServer->get_last_log_idx();
    CHK_EQ( (int)log_val_type::conf,
            (int)s1.getTestMgr()->load_log_store()->entry_at(conf_idx)
                                                 ->get_val_type() );
    CHK_GT( conf_idx, s1.raftServer->get_target_committed_log_idx() );

    CHK_TRUE( s1.fNet->execReqResp(s2.myEndpoint) );
    CHK_GTEQ( s1.raftServer->get_target_committed_log_idx(), conf_idx );
    CHK_GT( drain_peer(s1, s2.myEndpoint, 10), -1 );
    CHK_Z( wait_for_sm_exec({&s1, &s2}, COMMIT_TIMEOUT_SEC) );
    // S2 reports that it applied the removal.
    if (!s1.fNet->getNumPendingReqs(s2.myEndpoint)) {
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    }
    CHK_TRUE( s1.fNet->execReqResp(s2.myEndpoint) );
    CHK_GTEQ( s2.raftServer->get_committed_log_idx(), conf_idx );
    CHK_NULL( s1.raftServer->get_config()->get_server(3).get() );
    CHK_NONNULL( s1.fNet->getSrvToLeave(s1.raftServer.get()).get() );

    s1.fNet->setPeerSnapshotSyncNeeded(s1.raftServer.get(), s2.myId, true);
    s1.fNet->setPeerNextLogIdx(s1.raftServer.get(), s2.myId, 1);
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_TRUE( s1.fNet->hasPeerSnapshotSyncCtx(s1.raftServer.get(), s2.myId) );

    CHK_TRUE( append_one(s1)->get_accepted() );
    ulong x_idx = s1.raftServer->get_last_log_idx();
    CHK_NONNULL( s1.fNet->getSrvToLeave(s1.raftServer.get()).get() );
    CHK_GT( x_idx, s1.raftServer->get_target_committed_log_idx() );

    for (size_t ii = 0; ii < 10; ++ii) {
        if (!s1.fNet->getPeer(s1.raftServer.get(), 3)) break;
        if (!s1.fNet->getNumPendingReqs(s3.myEndpoint)) {
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        }
        CHK_TRUE( s1.fNet->execReqResp(s3.myEndpoint) );
    }
    CHK_NULL( s1.fNet->getSrvToLeave(s1.raftServer.get()).get() );
    CHK_NULL( s1.fNet->getPeer(s1.raftServer.get(), 3).get() );
    CHK_TRUE( s1.fNet->hasPeerSnapshotSyncCtx(s1.raftServer.get(), s2.myId) );

    // With no new write, the next heartbeat commits the held-back entry.
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_GTEQ( s1.raftServer->get_target_committed_log_idx(), x_idx );

    CHK_TRUE( append_one(s1)->get_accepted() );
    CHK_GTEQ( s1.raftServer->get_target_committed_log_idx(),
              s1.raftServer->get_last_log_idx() );

    s1.fNet->makeReqFailAll(s2.myEndpoint);
    s1.fNet->makeReqFailAll(s3.myEndpoint);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    f_base->destroy();

    return 0;
}

// S1 removes S3, and S3 leaves, while S2 has not applied the removal: S2
// does not learn its commit (kind 0), or its state machine has not applied
// it (kind 1). While S2 receives a snapshot, S1 does not commit alone.
int snapshot_receiver_waits_for_applied_config_test(int kind) {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (RaftPkg* pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.exclude_snp_receiver_from_quorum_ = true;
        pp->raftServer->update_params(param);
    }

    CHK_Z( append_and_replicate(s1, pkgs, 0, 6) );
    CHK_NONNULL( s1.fNet->getLastSnapshot(s1.raftServer.get()).get() );
    CHK_GT( drain_peer(s1, s2.myEndpoint, 10), -1 );
    CHK_GT( drain_peer(s1, s3.myEndpoint, 10), -1 );

    CHK_TRUE( s1.raftServer->remove_srv(3)->get_accepted() );
    ptr<req_msg> leave_req = s1.fNet->getFirstPendingReq(s3.myEndpoint);
    CHK_NONNULL( leave_req.get() );
    CHK_EQ( (int)msg_type::leave_cluster_request, (int)leave_req->get_type() );
    CHK_TRUE( s1.fNet->execReqResp(s3.myEndpoint) );
    ulong conf_idx = s1.raftServer->get_last_log_idx();
    CHK_EQ( (int)log_val_type::conf,
            (int)s1.getTestMgr()->load_log_store()->entry_at(conf_idx)
                                                 ->get_val_type() );

    if (kind == 1) {
        s2.raftServer->pause_state_machine_execution();
    }
    CHK_TRUE( s1.fNet->execReqResp(s2.myEndpoint) );
    CHK_GTEQ( s1.raftServer->get_target_committed_log_idx(), conf_idx );
    if (kind == 0) {
        // The request with the commit stays undelivered. A failed request
        // would reset S1's progress of S2 on the reconnection.
        s1.fNet->setPeerFree(s1.raftServer.get(), s2.myId);
        CHK_GT( conf_idx, s2.raftServer->get_target_committed_log_idx() );
    } else {
        CHK_GT( drain_peer(s1, s2.myEndpoint, 10), -1 );
        CHK_GTEQ( s2.raftServer->get_target_committed_log_idx(), conf_idx );
        CHK_GT( conf_idx, s2.raftServer->get_committed_log_idx() );
    }

    s1.fNet->setPeerSnapshotSyncNeeded(s1.raftServer.get(), s2.myId, true);
    s1.fNet->setPeerNextLogIdx(s1.raftServer.get(), s2.myId, 1);
    for (size_t ii = 0; ii < 3; ++ii) {
        if (s1.fNet->hasPeerSnapshotSyncCtx(s1.raftServer.get(), s2.myId)) {
            break;
        }
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    }
    CHK_TRUE( s1.fNet->hasPeerSnapshotSyncCtx(s1.raftServer.get(), s2.myId) );

    for (size_t ii = 0; ii < 10; ++ii) {
        if (!s1.fNet->getPeer(s1.raftServer.get(), 3)) break;
        if (!s1.fNet->getNumPendingReqs(s3.myEndpoint)) {
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        }
        CHK_TRUE( s1.fNet->execReqResp(s3.myEndpoint) );
    }
    CHK_NULL( s1.fNet->getSrvToLeave(s1.raftServer.get()).get() );
    CHK_NULL( s1.fNet->getPeer(s1.raftServer.get(), 3).get() );
    CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );
    CHK_EQ( 2, s1.fNet->getNumVotingMembers(s1.raftServer.get()) );
    CHK_TRUE( s1.fNet->hasPeerSnapshotSyncCtx(s1.raftServer.get(), s2.myId) );

    CHK_TRUE( append_one(s1)->get_accepted() );
    ulong x_idx = s1.raftServer->get_last_log_idx();
    CHK_GT( x_idx, s1.raftServer->get_target_committed_log_idx() );
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_GT( x_idx, s1.raftServer->get_target_committed_log_idx() );

    if (kind == 1) {
        s2.raftServer->resume_state_machine_execution();
    }
    s1.fNet->makeReqFailAll(s2.myEndpoint);
    s1.fNet->makeReqFailAll(s3.myEndpoint);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    f_base->destroy();

    return 0;
}

// S1 adds S3 to S1 and S2, and commits the add with S2 before its own state
// machine applies it. While S2 receives a snapshot, S1 does not commit alone.
int snapshot_receiver_waits_for_applied_add_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( {&s1, &s2} ) );

    for (RaftPkg* pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.exclude_snp_receiver_from_quorum_ = true;
        pp->raftServer->update_params(param);
    }

    CHK_Z( append_and_replicate(s1, {&s1, &s2}, 0, 6) );
    CHK_NONNULL( s1.fNet->getLastSnapshot(s1.raftServer.get()).get() );
    CHK_GT( drain_peer(s1, s2.myEndpoint, 10), -1 );
    CHK_Z( wait_for_sm_exec({&s1, &s2}, COMMIT_TIMEOUT_SEC) );
    // S2 reports that it applied S1's config.
    if (!s1.fNet->getNumPendingReqs(s2.myEndpoint)) {
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    }
    CHK_TRUE( s1.fNet->execReqResp(s2.myEndpoint) );

    s1.raftServer->pause_state_machine_execution();
    CHK_TRUE( s1.raftServer->add_srv( *s3.getTestMgr()->get_srv_config() )
                  ->get_accepted() );
    // The join request, then the log sync, until S1 appends the config.
    for (size_t ii = 0; ii < 10; ++ii) {
        ptr<cluster_config> c_conf =
            s1.fNet->getUncommittedConfig(s1.raftServer.get());
        if (c_conf && c_conf->get_server(3)) break;
        CHK_TRUE( s1.fNet->execReqResp(s3.myEndpoint) );
    }
    ptr<cluster_config> join =
        s1.fNet->getUncommittedConfig(s1.raftServer.get());
    CHK_NONNULL( join.get() );
    CHK_NONNULL( join->get_server(3).get() );
    ulong add_idx = join->get_log_idx();

    CHK_TRUE( s1.fNet->execReqResp(s2.myEndpoint) );
    CHK_GTEQ( s1.raftServer->get_target_committed_log_idx(), add_idx );
    CHK_TRUE( s1.fNet->isConfigChanging(s1.raftServer.get()) );
    CHK_EQ( 2, s1.fNet->getNumVotingMembers(s1.raftServer.get()) );
    CHK_GT( drain_peer(s1, s2.myEndpoint, 10), -1 );

    s1.fNet->setPeerSnapshotSyncNeeded(s1.raftServer.get(), s2.myId, true);
    s1.fNet->setPeerNextLogIdx(s1.raftServer.get(), s2.myId, 1);
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_TRUE( s1.fNet->hasPeerSnapshotSyncCtx(s1.raftServer.get(), s2.myId) );

    CHK_TRUE( append_one(s1)->get_accepted() );
    ulong y_idx = s1.raftServer->get_last_log_idx();
    CHK_GT( y_idx, s1.raftServer->get_target_committed_log_idx() );
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_GT( y_idx, s1.raftServer->get_target_committed_log_idx() );

    s1.raftServer->resume_state_machine_execution();
    s1.fNet->makeReqFailAll(s2.myEndpoint);
    s1.fNet->makeReqFailAll(s3.myEndpoint);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    f_base->destroy();

    return 0;
}

// S2 reports its state machine index with peer tracking but without the
// option (kind 0), or with the option (kinds 1 to 3). S1 leaves S2 out
// while it receives a snapshot only in kinds 1 and 2, in kind 2 no longer
// once a request to S2 fails, and in kind 3 not at all, as S1 replaces its
// connection to S2 before the snapshot.
int snapshot_receiver_waits_for_vote_rule_test(int kind) {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    std::vector<RaftPkg*> pkgs = {&s1, &s2};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (RaftPkg* pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        if (pp == &s1 || kind != 0) {
            param.exclude_snp_receiver_from_quorum_ = true;
        } else {
            param.track_peers_sm_commit_idx_ = true;
        }
        pp->raftServer->update_params(param);
    }

    CHK_Z( append_and_replicate(s1, pkgs, 0, 6) );
    CHK_NONNULL( s1.fNet->getLastSnapshot(s1.raftServer.get()).get() );
    CHK_GT( drain_peer(s1, s2.myEndpoint, 10), -1 );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    // S2 reports that it applied S1's config.
    if (!s1.fNet->getNumPendingReqs(s2.myEndpoint)) {
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    }
    CHK_TRUE( s1.fNet->execReqResp(s2.myEndpoint) );
    CHK_GTEQ( s1.fNet->getPeer(s1.raftServer.get(), 2)->get_sm_committed_idx(),
              s1.raftServer->get_config()->get_log_idx() );

    if (kind == 3) {
        ptr<peer> p2 = s1.fNet->getPeer(s1.raftServer.get(), 2);
        CHK_TRUE( p2->get_vote_rule_reported() );
        // S1 replaces its connection to S2: S2 may have restarted.
        CHK_TRUE( s1.fNet->forceRecreatePeerRpc(s1.raftServer.get(), 2) );
        CHK_FALSE( p2->get_vote_rule_reported() );
    }

    s1.fNet->setPeerSnapshotSyncNeeded(s1.raftServer.get(), s2.myId, true);
    s1.fNet->setPeerNextLogIdx(s1.raftServer.get(), s2.myId, 1);
    for (size_t ii = 0; ii < 3; ++ii) {
        if (s1.fNet->hasPeerSnapshotSyncCtx(s1.raftServer.get(), s2.myId)) {
            break;
        }
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    }
    CHK_TRUE( s1.fNet->hasPeerSnapshotSyncCtx(s1.raftServer.get(), s2.myId) );

    CHK_TRUE( append_one(s1)->get_accepted() );
    ulong x_idx = s1.raftServer->get_last_log_idx();
    if (kind == 0 || kind == 3) {
        CHK_GT( x_idx, s1.raftServer->get_target_committed_log_idx() );
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        CHK_GT( x_idx, s1.raftServer->get_target_committed_log_idx() );
    } else {
        CHK_GTEQ( s1.raftServer->get_target_committed_log_idx(), x_idx );
    }

    if (kind == 2) {
        // The snapshot request fails: S2 may have restarted.
        s1.fNet->makeReqFailAll(s2.myEndpoint);
        CHK_FALSE( s1.fNet->getPeer(s1.raftServer.get(), 2)
                       ->get_vote_rule_reported() );
        CHK_GTEQ( s1.fNet->getPeer(s1.raftServer.get(), 2)
                      ->get_sm_committed_idx(),
                  s1.raftServer->get_config()->get_log_idx() );
        CHK_TRUE( s1.fNet->hasPeerSnapshotSyncCtx(s1.raftServer.get(),
                                                  s2.myId) );

        CHK_TRUE( append_one(s1)->get_accepted() );
        ulong y_idx = s1.raftServer->get_last_log_idx();
        CHK_GT( y_idx, s1.raftServer->get_target_committed_log_idx() );
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        CHK_GT( y_idx, s1.raftServer->get_target_committed_log_idx() );
    }

    s1.fNet->makeReqFailAll(s2.myEndpoint);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    f_base->destroy();

    return 0;
}

// Counts the `ServerJoinFailed` callbacks of S1, and makes S5 decline
// the next `s5_snp_declines` snapshot objects.
static std::atomic<int> s1_join_failed_count(0);
static std::atomic<int> s5_snp_declines(0);

static cb_func::ReturnCode s1_join_failed_cb(cb_func::Type type,
                                             cb_func::Param* param) {
    if (type == cb_func::Type::ServerJoinFailed && param && param->myId == 1) {
        ++s1_join_failed_count;
    }
    if ( type == cb_func::Type::SaveSnapshot && param && param->myId == 5 &&
         s5_snp_declines > 0 ) {
        --s5_snp_declines;
        return cb_func::ReturnCode::ReturnNull;
    }
    return cb_default(type, param);
}

int stalled_join_ends_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s4_addr = "S4";
    std::string s5_addr = "S5";

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    RaftPkg s4(f_base, 4, s4_addr);
    RaftPkg s5(f_base, 5, s5_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    s1_join_failed_count = 0;
    CHK_Z( launch_servers( {&s1, &s2, &s3, &s4, &s5},
                           nullptr, false, s1_join_failed_cb ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        raft_params param = entry->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 5;
        entry->raftServer->update_params(param);
    }
    CHK_Z( append_and_replicate(s1, pkgs, 0, 20) );
    CHK_GT( s1.getTestMgr()->load_log_store()->start_index(), 1 );
    const int64_t long_ago_ms = 3600 * 1000;

    // S4 needs a snapshot. Its join is kept while the transfer advances,
    // however long the transfer takes.
    CHK_TRUE( s1.raftServer->add_srv(*s4.getTestMgr()->get_srv_config())
                  ->get_accepted() );
    for (size_t ii = 0; ii < 4; ++ii) {
        s1.fNet->execReqResp(s4_addr);
    }
    CHK_TRUE( s4.raftServer->is_receiving_snapshot() );
    s1.fNet->ageServerToJoinProgress(s1.raftServer.get(), long_ago_ms);
    s1.fNet->execReqResp(s4_addr);
    CHK_TRUE( s4.raftServer->is_receiving_snapshot() );
    CHK_NONNULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    CHK_EQ( 0, s1_join_failed_count.load() );
    for (size_t ii = 0; ii < 100 && !s1.raftServer->get_config()->get_server(4); ++ii) {
        if (ii % 10 == 9) s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        s1.fNet->execReqResp();
    }
    CHK_NONNULL( s1.raftServer->get_config()->get_server(4).get() );
    pkgs.push_back(&s4);
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    for (size_t ii = 0; ii < 5; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_EQ( 0, s1_join_failed_count.load() );

    // S5's join has not advanced within its sync timeout, and S5 will ask
    // to restart the transfer at the next object, which is not an advance.
    auto start_stalled_join = [&]() {
        CHK_TRUE( s1.raftServer->add_srv(*s5.getTestMgr()->get_srv_config())
                      ->get_accepted() );
        for (size_t ii = 0; ii < 4; ++ii) {
            s1.fNet->execReqResp(s5_addr);
        }
        CHK_TRUE( s5.raftServer->is_receiving_snapshot() );
        CHK_NONNULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
        CHK_EQ( cmd_result_code::SERVER_IS_JOINING,
                s1.raftServer->flip_learner_flag(2, true)->get_result_code() );
        s5.getTestSm()->setSnpObjRestart(1);
        s1.fNet->ageServerToJoinProgress(s1.raftServer.get(), long_ago_ms);
        return 0;
    };

    // After the sync timeout without an advance, the next membership change
    // ends the join.
    CHK_Z( start_stalled_join() );
    CHK_EQ( cmd_result_code::OK,
            s1.raftServer->flip_learner_flag(2, true)->get_result_code() );
    CHK_EQ( 1, s1_join_failed_count.load() );
    CHK_NULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    for (size_t ii = 0; ii < 5; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // So does the next response of the joining server that does not
    // advance the join.
    s5.getTestSm()->setSnpObjRestart(0);
    CHK_Z( start_stalled_join() );
    s1.fNet->execReqResp(s5_addr);
    CHK_EQ( 2, s1_join_failed_count.load() );
    CHK_NULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    CHK_EQ( cmd_result_code::OK,
            s1.raftServer->flip_learner_flag(2, false)->get_result_code() );
    for (size_t ii = 0; ii < 5; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // When S1 fails to read the snapshot after the same number of objects
    // each time and starts the transfer over with a new context, no attempt
    // gets past the first one, so the join ends at the attempt limit.
    const int32 attempt_limit =
        raft_server::get_raft_limits().join_snapshot_attempt_limit_;
    CHK_TRUE( s1.raftServer->add_srv(*s5.getTestMgr()->get_srv_config())
                  ->get_accepted() );
    s1.fNet->execReqResp(s5_addr);
    auto transfer_and_fail = [&]() {
        for (size_t ii = 0; ii < 4; ++ii) {
            s1.fNet->execReqResp(s5_addr);
        }
        s1.getTestSm()->setSnpReadFailure(1);
        s1.fNet->execReqResp(s5_addr);
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    };
    // Transfers 2 to `attempt_limit + 2` do not get past the first one, and
    // the first response of the next one ends the join.
    for (int32 ii = 0; ii < attempt_limit + 2; ++ii) {
        transfer_and_fail();
    }
    CHK_NONNULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    CHK_EQ( 2, s1_join_failed_count.load() );
    s1.fNet->execReqResp(s5_addr);
    CHK_EQ( 3, s1_join_failed_count.load() );
    CHK_NULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );

    // A failed read clears the transfer, but until it is retried the join
    // keeps the snapshot sync timeout, here longer than the response one.
    raft_params s1_param = s1.raftServer->get_current_params();
    const int64_t response_ms =
        (int64_t)raft_server::get_raft_limits().response_limit_ *
        s1_param.heart_beat_interval_;
    s1_param.snapshot_sync_ctx_timeout_ = (int32)(4 * response_ms);
    s1.raftServer->update_params(s1_param);
    s1.getTestSm()->setSnpReadFailure(0);
    auto start_and_fail_read = [&](int64_t stalled_ms) {
        CHK_TRUE( s1.raftServer->add_srv(*s5.getTestMgr()->get_srv_config())
                      ->get_accepted() );
        for (size_t ii = 0; ii < 4; ++ii) {
            s1.fNet->execReqResp(s5_addr);
        }
        s1.getTestSm()->setSnpReadFailure(1);
        s1.fNet->execReqResp(s5_addr);
        s1.fNet->ageServerToJoinProgress(s1.raftServer.get(), stalled_ms);
        return 0;
    };

    // Past the snapshot sync timeout, the retry ends the join.
    CHK_Z( start_and_fail_read(5 * response_ms) );
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_EQ( 4, s1_join_failed_count.load() );
    CHK_NULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );

    // The next join, not transferring a snapshot yet, has the response one.
    CHK_TRUE( s1.raftServer->add_srv(*s5.getTestMgr()->get_srv_config())
                  ->get_accepted() );
    s1.fNet->ageServerToJoinProgress(s1.raftServer.get(), 2 * response_ms);
    CHK_EQ( cmd_result_code::OK,
            s1.raftServer->flip_learner_flag(2, true)->get_result_code() );
    CHK_EQ( 5, s1_join_failed_count.load() );
    for (size_t ii = 0; ii < 5; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // While no client to S5 can be created, a join with a failed send is
    // kept after the response timeout, until its progress is older than the
    // snapshot sync timeout.
    CHK_TRUE( s1.raftServer->add_srv(*s5.getTestMgr()->get_srv_config())
                  ->get_accepted() );
    for (size_t ii = 0; ii < 4; ++ii) {
        s1.fNet->execReqResp(s5_addr);
    }
    CHK_TRUE( s1.fNet->makeReqFail(s5_addr) );
    s1.fNet->ageServerToJoinResponse(s1.raftServer.get(), 2 * response_ms);
    f_base->removeNetwork(s5_addr);
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    s1.fNet->ageServerToJoinProgress(s1.raftServer.get(), 2 * response_ms);
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_NONNULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    CHK_EQ( 5, s1_join_failed_count.load() );
    s1.fNet->ageServerToJoinProgress(s1.raftServer.get(), 5 * response_ms);
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_EQ( 6, s1_join_failed_count.load() );
    CHK_NULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    f_base->addNetwork(s5.fNet);
    CHK_EQ( cmd_result_code::OK,
            s1.raftServer->flip_learner_flag(2, false)->get_result_code() );
    for (size_t ii = 0; ii < 5; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // A join whose object S5 declined, which clears the transfer, keeps
    // the snapshot sync timeout.
    auto start_and_decline = [&](int64_t stalled_ms) {
        CHK_TRUE( s1.raftServer->add_srv(*s5.getTestMgr()->get_srv_config())
                      ->get_accepted() );
        for (size_t ii = 0; ii < 4; ++ii) {
            s1.fNet->execReqResp(s5_addr);
        }
        s5_snp_declines = 1;
        s1.fNet->ageServerToJoinProgress(s1.raftServer.get(), stalled_ms);
        s1.fNet->execReqResp(s5_addr);
        CHK_EQ( 0, s5_snp_declines.load() );
        return 0;
    };
    CHK_Z( start_and_decline(5 * response_ms) );
    CHK_EQ( 7, s1_join_failed_count.load() );
    CHK_NULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    for (size_t ii = 0; ii < 5; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    CHK_Z( start_and_decline(2 * response_ms) );
    CHK_NONNULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    CHK_EQ( cmd_result_code::SERVER_IS_JOINING,
            s1.raftServer->flip_learner_flag(2, true)->get_result_code() );
    s1.fNet->ageServerToJoinProgress(s1.raftServer.get(), 5 * response_ms);
    CHK_EQ( cmd_result_code::OK,
            s1.raftServer->flip_learner_flag(2, true)->get_result_code() );
    CHK_EQ( 8, s1_join_failed_count.load() );
    for (size_t ii = 0; ii < 5; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // A response to an object with a malformed context is dropped, and the
    // object is sent again, so the join is timed: past the snapshot sync
    // timeout, the task ends it.
    CHK_TRUE( s1.raftServer->add_srv(*s5.getTestMgr()->get_srv_config())
                  ->get_accepted() );
    for (size_t ii = 0; ii < 4; ++ii) {
        s1.fNet->execReqResp(s5_addr);
    }
    CHK_TRUE( s1.fNet->delieverReqTo(s5_addr) );
    ptr<buffer> bad_ctx = buffer::alloc(5);
    {
        buffer_serializer bs(*bad_ctx);
        bs.put_u8(1);
        while (bs.pos() < bad_ctx->size()) bs.put_u8(0);
        bad_ctx->pos(0);
    }
    s1.fNet->getFirstPendingResp(s5_addr)->set_ctx(bad_ctx);
    CHK_TRUE( s1.fNet->handleRespFrom(s5_addr) );
    CHK_TRUE( s1.fNet->isServerToJoinSnapshotRetryRequired(s1.raftServer.get()) );
    s1.fNet->ageServerToJoinProgress(s1.raftServer.get(), 5 * response_ms);
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_EQ( 9, s1_join_failed_count.load() );
    CHK_NULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    for (size_t ii = 0; ii < 5; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Within the snapshot sync timeout, the join survives the failed read.
    CHK_Z( start_and_fail_read(2 * response_ms) );
    CHK_EQ( cmd_result_code::SERVER_IS_JOINING,
            s1.raftServer->flip_learner_flag(2, true)->get_result_code() );
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_NONNULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    for (size_t ii = 0; ii < 100 && !s1.raftServer->get_config()->get_server(5); ++ii) {
        if (ii % 10 == 9) s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        s1.fNet->execReqResp();
    }
    CHK_NONNULL( s1.raftServer->get_config()->get_server(5).get() );
    CHK_EQ( 9, s1_join_failed_count.load() );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    s4.raftServer->shutdown();
    s5.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int join_snapshot_restart_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s4_addr = "S4";
    std::string s5_addr = "S5";
    std::string s6_addr = "S6";
    std::string s7_addr = "S7";

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    RaftPkg s4(f_base, 4, s4_addr);
    RaftPkg s5(f_base, 5, s5_addr);
    RaftPkg s6(f_base, 6, s6_addr);
    RaftPkg s7(f_base, 7, s7_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    s1_join_failed_count = 0;
    s5_snp_declines = 0;
    CHK_Z( launch_servers( {&s1, &s2, &s3, &s4, &s5, &s6, &s7},
                           nullptr, false, s1_join_failed_cb ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        raft_params param = entry->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 5;
        entry->raftServer->update_params(param);
    }
    CHK_Z( append_and_replicate(s1, pkgs, 0, 20) );
    CHK_GT( s1.getTestMgr()->load_log_store()->start_index(), 1 );
    const int64_t long_ago_ms = 3600 * 1000;
    const int32 attempt_limit =
        raft_server::get_raft_limits().join_snapshot_attempt_limit_;

    // S4 asks to restart its transfer once, late. Each object that the new
    // attempt acknowledges for the first time is an advance, so the join is
    // kept however long sending the earlier objects again takes.
    CHK_TRUE( s1.raftServer->add_srv(*s4.getTestMgr()->get_srv_config())
                  ->get_accepted() );
    for (size_t ii = 0; ii < 12; ++ii) {
        s1.fNet->execReqResp(s4_addr);
    }
    s4.getTestSm()->setSnpObjRestart(1);
    for (size_t ii = 0; ii < 4; ++ii) {
        s1.fNet->execReqResp(s4_addr);
    }
    CHK_TRUE( s4.raftServer->is_receiving_snapshot() );
    CHK_EQ( 0, s4.getTestSm()->getSnpObjRestart() );
    s1.fNet->ageServerToJoinProgress(s1.raftServer.get(), long_ago_ms);
    s1.fNet->execReqResp(s4_addr);
    CHK_NONNULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );

    // The response that completes the install advances the join by the log
    // index that S4 reports.
    for (size_t ii = 0; ii < 100 && s4.raftServer->is_receiving_snapshot(); ++ii) {
        s1.fNet->delieverReqTo(s4_addr);
        if (!s4.raftServer->is_receiving_snapshot()) {
            s1.fNet->ageServerToJoinProgress(s1.raftServer.get(), long_ago_ms);
        }
        s1.fNet->handleRespFrom(s4_addr);
    }
    CHK_FALSE( s4.raftServer->is_receiving_snapshot() );
    CHK_NONNULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    for (size_t ii = 0; ii < 100 && !s1.raftServer->get_config()->get_server(4); ++ii) {
        if (ii % 10 == 9) s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        s1.fNet->execReqResp();
    }
    CHK_NONNULL( s1.raftServer->get_config()->get_server(4).get() );
    CHK_EQ( 0, s1_join_failed_count.load() );
    pkgs.push_back(&s4);
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    for (size_t ii = 0; ii < 5; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // S5 asks to restart at every object after the first, so no attempt
    // gets past the first one, and the restart past the limit ends the join.
    s5.getTestSm()->setSnpObjRestart(attempt_limit + 2);
    CHK_TRUE( s1.raftServer->add_srv(*s5.getTestMgr()->get_srv_config())
                  ->get_accepted() );
    for (size_t ii = 0; ii < 100 && s1_join_failed_count == 0; ++ii) {
        s1.fNet->execReqResp(s5_addr);
    }
    CHK_EQ( 1, s1_join_failed_count.load() );
    CHK_NULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    CHK_EQ( 0, s5.getTestSm()->getSnpObjRestart() );
    for (size_t ii = 0; ii < 5; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // S6 asks to go back to object 2 after each third object, so the IDs
    // cycle. An ID that the attempt already acknowledged starts a new one,
    // and the join ends at the restart past the limit.
    auto cycle_ids = [&](RaftPkg& joiner, int32 num_restarts, bool fail_send) {
        const std::string& addr = joiner.myEndpoint;
        CHK_TRUE( s1.raftServer->add_srv(*joiner.getTestMgr()->get_srv_config())
                      ->get_accepted() );
        for (size_t ii = 0; ii < 6; ++ii) {
            s1.fNet->execReqResp(addr);
        }
        for (int32 ii = 0; ii < num_restarts; ++ii) {
            CHK_NONNULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
            joiner.getTestSm()->setSnpObjRestart(1, 2);
            for (size_t jj = 0; jj < 4; ++jj) {
                s1.fNet->execReqResp(addr);
                if (fail_send && ii == 0 && jj == 1) {
                    // A retried send of the same object is not a restart.
                    CHK_TRUE( s1.fNet->makeReqFail(addr) );
                    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
                }
            }
            CHK_EQ( 0, joiner.getTestSm()->getSnpObjRestart() );
        }
        return 0;
    };
    CHK_Z( cycle_ids(s6, attempt_limit + 2, false) );
    CHK_EQ( 2, s1_join_failed_count.load() );
    CHK_NULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    for (size_t ii = 0; ii < 5; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // S7 cycles one time fewer, also with a failed send, so its join
    // completes.
    CHK_Z( cycle_ids(s7, attempt_limit + 1, true) );
    for (size_t ii = 0; ii < 100 && !s1.raftServer->get_config()->get_server(7); ++ii) {
        if (ii % 10 == 9) s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        s1.fNet->execReqResp();
    }
    CHK_NONNULL( s1.raftServer->get_config()->get_server(7).get() );
    CHK_EQ( 2, s1_join_failed_count.load() );
    pkgs.push_back(&s7);
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    for (size_t ii = 0; ii < 5; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // S5 asks to restart one time fewer than above, so its join completes.
    s5.getTestSm()->setSnpObjRestart(attempt_limit + 1);
    CHK_TRUE( s1.raftServer->add_srv(*s5.getTestMgr()->get_srv_config())
                  ->get_accepted() );
    for (size_t ii = 0; ii < 100 && !s1.raftServer->get_config()->get_server(5); ++ii) {
        if (ii % 10 == 9) s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        s1.fNet->execReqResp();
    }
    CHK_NONNULL( s1.raftServer->get_config()->get_server(5).get() );
    CHK_EQ( 0, s5.getTestSm()->getSnpObjRestart() );
    CHK_EQ( 2, s1_join_failed_count.load() );
    pkgs.push_back(&s5);
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    for (size_t ii = 0; ii < 5; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    s4.raftServer->shutdown();
    s5.raftServer->shutdown();
    s6.raftServer->shutdown();
    s7.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int stale_join_heartbeat_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s5_addr = "S5";

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    RaftPkg s5(f_base, 5, s5_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    s1_join_failed_count = 0;
    s5_snp_declines = 0;
    CHK_Z( launch_servers( {&s1, &s2, &s3, &s5},
                           nullptr, false, s1_join_failed_cb ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        raft_params param = entry->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 5;
        entry->raftServer->update_params(param);
    }
    CHK_Z( append_and_replicate(s1, pkgs, 0, 20) );
    CHK_GT( s1.getTestMgr()->load_log_store()->start_index(), 1 );
    const int64_t long_ago_ms = 3600 * 1000;

    auto start_and_fail_send = [&]() {
        CHK_TRUE( s1.raftServer->add_srv(*s5.getTestMgr()->get_srv_config())
                      ->get_accepted() );
        for (size_t ii = 0; ii < 4; ++ii) {
            s1.fNet->execReqResp(s5_addr);
        }
        CHK_TRUE( s1.fNet->makeReqFail(s5_addr) );
        CHK_EQ( 0, s1.fNet->getNumPendingReqs(s5_addr) );
        return 0;
    };

    // The first join of S5 waits for the retry of a failed send when the
    // next membership change ends it, which cancels its heartbeat task.
    CHK_Z( start_and_fail_send() );
    ptr<delayed_task> old_hb_task =
        s1.fNet->getServerToJoin(s1.raftServer.get())->get_hb_task();
    CHK_NONNULL( old_hb_task.get() );
    CHK_TRUE( s1.fNet->isServerToJoinSnapshotRetryRequired(s1.raftServer.get()) );
    size_t num_hb_tasks =
        s1.fTimer->getNumPendingTasks(timer_task_type::heartbeat_timer);
    s1.fNet->ageServerToJoinProgress(s1.raftServer.get(), long_ago_ms);
    CHK_EQ( cmd_result_code::OK,
            s1.raftServer->flip_learner_flag(2, true)->get_result_code() );
    CHK_EQ( 1, s1_join_failed_count.load() );
    CHK_EQ( num_hb_tasks - 1,
            s1.fTimer->getNumPendingTasks(timer_task_type::heartbeat_timer) );
    CHK_FALSE( s1.fNet->isServerToJoinSnapshotRetryRequired(s1.raftServer.get()) );
    for (size_t ii = 0; ii < 5; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // The next join of S5 waits for the retry of its own failed send. The
    // heartbeat task of the first join, even when it runs, does nothing.
    CHK_Z( start_and_fail_send() );
    old_hb_task->reset();
    old_hb_task->execute();
    CHK_EQ( 0, s1.fNet->getNumPendingReqs(s5_addr) );
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_EQ( 1, s1.fNet->getNumPendingReqs(s5_addr) );
    CHK_NONNULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    CHK_EQ( 1, s1_join_failed_count.load() );

    // A failed send after the transfer timed out ends the join at once.
    s1.fNet->execReqResp(s5_addr);
    s1.fNet->getServerToJoin(s1.raftServer.get())
        ->get_snapshot_sync_ctx()->get_timer().reset(-long_ago_ms);
    CHK_TRUE( s1.fNet->makeReqFail(s5_addr) );
    CHK_EQ( 2, s1_join_failed_count.load() );
    CHK_NULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    CHK_EQ( cmd_result_code::OK,
            s1.raftServer->flip_learner_flag(2, false)->get_result_code() );
    for (size_t ii = 0; ii < 5; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // The error handler of a failed send flags the retry before the failed
    // client is dropped. When the task runs first, it sends the snapshot
    // again on a new client.
    CHK_TRUE( s1.raftServer->add_srv(*s5.getTestMgr()->get_srv_config())
                  ->get_accepted() );
    for (size_t ii = 0; ii < 4; ++ii) {
        s1.fNet->execReqResp(s5_addr);
    }
    ptr<peer> joiner = s1.fNet->getServerToJoin(s1.raftServer.get());
    s1.fNet->handleExtendedRespErr( s1.raftServer.get(),
                                    s1.fNet->getFirstPendingReq(s5_addr) );
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_EQ( 1, s1.fNet->getNumPendingReqs(s5_addr) );

    // When S5 comes back after a heartbeat with no client to it, before the
    // deadline, the same join creates a client again after an old response
    // timer, sends the snapshot again and completes.
    CHK_TRUE( s1.fNet->makeReqFail(s5_addr) );
    s1.fNet->ageServerToJoinResponse(s1.raftServer.get(), long_ago_ms);
    f_base->removeNetwork(s5_addr);
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_EQ( 0, s1.fNet->getNumPendingReqs(s5_addr) );
    f_base->addNetwork(s5.fNet);
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_EQ( joiner.get(), s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    CHK_EQ( 1, s1.fNet->getNumPendingReqs(s5_addr) );
    CHK_EQ( msg_type::install_snapshot_request,
            s1.fNet->getFirstPendingReq(s5_addr)->get_type() );
    CHK_EQ( 0, s1.fNet->getFirstPendingReqTimeout(s5_addr) );

    // While that object is in flight, the task keeps the join, however old
    // its progress is.
    s1.fNet->ageServerToJoinProgress(s1.raftServer.get(), long_ago_ms);
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_EQ( joiner.get(), s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    CHK_EQ( 1, s1.fNet->getNumPendingReqs(s5_addr) );
    CHK_EQ( 2, s1_join_failed_count.load() );

    // Once the join stores its config, its heartbeat task stops, and a run
    // of it that was already due does not end the join for an old progress.
    auto join_config_stored = [&]() {
        ptr<cluster_config> conf =
            s1.fNet->getUncommittedConfig(s1.raftServer.get());
        return conf && conf->get_server(5);
    };
    for (size_t ii = 0; ii < 100 && !join_config_stored(); ++ii) {
        s1.fNet->execReqResp(s5_addr);
    }
    CHK_TRUE( join_config_stored() );
    s1.fNet->ageServerToJoinProgress(s1.raftServer.get(), long_ago_ms);
    ptr<delayed_task> join_task =
        s1.fNet->getServerToJoin(s1.raftServer.get())->get_hb_task();
    join_task->reset();
    join_task->execute();
    CHK_NONNULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    for (size_t ii = 0; ii < 100 && !s1.raftServer->get_config()->get_server(5); ++ii) {
        if (ii % 10 == 9) s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        s1.fNet->execReqResp();
    }
    CHK_NONNULL( s1.raftServer->get_config()->get_server(5).get() );
    CHK_EQ( 2, s1_join_failed_count.load() );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    s5.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

// The IO thread removes a request from its queue when the batch that sent
// it ends. A response to a snapshot object of a join that arrives before
// then is followed by the next object, not by the first one again.
int join_snapshot_resp_before_io_batch_ends_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s5_addr = "S5";

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    RaftPkg s5(f_base, 5, s5_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    s1_join_failed_count = 0;
    s5_snp_declines = 0;
    CHK_Z( launch_servers( {&s1, &s2, &s3, &s5},
                           nullptr, false, s1_join_failed_cb ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        raft_params param = entry->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 5;
        param.use_bg_thread_for_snapshot_io_ = true;
        entry->raftServer->update_params(param);
    }
    CHK_Z( append_and_replicate(s1, pkgs, 0, 20) );
    CHK_GT( s1.getTestMgr()->load_log_store()->start_index(), 1 );

    auto obj_idx = [](ptr<req_msg> req) {
        return snapshot_sync_req::deserialize
                   ( req->log_entries()[0]->get_buf() )->get_offset();
    };
    auto io_queue_has_s5 = [&]() {
        return snapshot_io_mgr::instance().has_pending_request
                   ( s1.raftServer.get(), 5 );
    };
    // The IO thread queues a request to S5 on the fake network before it
    // removes it from its own queue, so the test thread touches the fake
    // network only after that.
    auto wait_for_io_thread = [&]() {
        for (size_t ii = 0; ii < 1000 && io_queue_has_s5(); ++ii) {
            TestSuite::sleep_ms(10);
        }
        return io_queue_has_s5() ? -1 : 0;
    };

    // On the IO thread, inside the send of the first object, once the test
    // thread has left the fake network, S5 installs the object and S1
    // handles the response.
    std::atomic<bool> test_thread_out(false);
    std::atomic<bool> first_obj_answered(false);
    s1.fNet->setSendHook( [&](ptr<req_msg>& req) {
        if ( req->get_type() != msg_type::install_snapshot_request ||
             first_obj_answered ) {
            return;
        }
        for (size_t ii = 0; ii < 1000 && !test_thread_out; ++ii) {
            TestSuite::sleep_ms(10);
        }
        if (test_thread_out) {
            s1.fNet->execReqResp(s5_addr);
        }
        first_obj_answered = true;
    } );

    CHK_TRUE( s1.raftServer->add_srv(*s5.getTestMgr()->get_srv_config())
                  ->get_accepted() );
    CHK_TRUE( s1.fNet->execReqResp(s5_addr) );
    test_thread_out = true;
    for (size_t ii = 0; ii < 1000 && !first_obj_answered; ++ii) {
        TestSuite::sleep_ms(10);
    }
    CHK_TRUE( first_obj_answered );
    CHK_Z( wait_for_io_thread() );
    s1.fNet->setSendHook(nullptr);
    CHK_Z( s1.fNet->getNumPendingReqs(s5_addr) );

    // The join keeps its snapshot context, and its heartbeat task sends the
    // second object.
    ptr<peer> joiner = s1.fNet->getServerToJoin(s1.raftServer.get());
    CHK_NONNULL( joiner.get() );
    CHK_TRUE( s1.fNet->isServerToJoinSnapshotRetryRequired(s1.raftServer.get()) );
    ptr<snapshot_sync_ctx> sync_ctx = joiner->get_snapshot_sync_ctx();
    CHK_NONNULL( sync_ctx.get() );
    ulong next_obj = sync_ctx->get_offset();
    CHK_GT( next_obj, 0 );
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_Z( wait_for_io_thread() );
    CHK_EQ( 1, s1.fNet->getNumPendingReqs(s5_addr) );
    CHK_EQ( next_obj, obj_idx(s1.fNet->getFirstPendingReq(s5_addr)) );

    for (size_t ii = 0; ii < 1000 && !s1.raftServer->get_config()->get_server(5); ++ii) {
        if (ii % 10 == 9) {
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
            CHK_Z( wait_for_io_thread() );
        }
        s1.fNet->execReqResp();
        CHK_Z( wait_for_io_thread() );
    }
    CHK_NONNULL( s1.raftServer->get_config()->get_server(5).get() );
    CHK_Z( s1_join_failed_count.load() );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    s5.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int snapshot_new_member_restart_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};
    std::vector<RaftPkg*> pkgs_orig = {&s1, &s2};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs_orig ) );

    // Append a message using separate thread.
    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    for (size_t ii=0; ii<5; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        exec_args.setMsg(msg);
        exec_args.eaExecuter.invoke();

        // Wait for executer thread.
        TestSuite::sleep_ms(EXECUTOR_WAIT_MS);

        CHK_NULL( exec_args.getMsg().get() );

        s1.fNet->execReqResp(); // replication.
        s1.fNet->execReqResp(); // commit.
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.
    }

    // Add S3 to S1.
    s1.raftServer->add_srv(*(s3.getTestMgr()->get_srv_config()));

    // Join req/resp.
    s1.fNet->execReqResp();
    // Add new server, notify existing peers.
    // After getting response, it will make configuration commit.
    s1.fNet->execReqResp();
    // Notify new commit, start snapshot transmission.
    s1.fNet->execReqResp();
    // Wait for bg commit for configuration change.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Shutdown S3.
    s1.dbgLog(" --- shutting down S3 ---");
    s3.raftServer->shutdown();
    s3.fNet->shutdown();
    s1.dbgLog(" --- shut down S3 ---");

    // Trigger heartbeat, to close connection.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->execReqResp();

    // Restart s3.
    s1.dbgLog(" --- restarting S3 ---");
    CHK_Z( launch_servers( {&s3},
                           /* custom_params = */ nullptr,
                           /* restart = */ true ) );
    s1.dbgLog(" --- restarted S3 ---");

    // Trigger heartbeat, to resume snapshot transmission.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();

    // Send the entire snapshot.
    do {
        s1.fNet->execReqResp();
    } while (s3.raftServer->is_receiving_snapshot());

    // commit.
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // One more heartbeat.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // State machine should be identical.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    f_base->destroy();

    return 0;
}

int snapshot_restart_on_last_object_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    // S3 lags behind while S1 creates a snapshot and compacts its log.
    for (size_t ii = 0; ii < 10; ++ii) {
        ptr<raft_result> ret = s1.raftServer->append_entries(
            { make_test_msg("test" + std::to_string(ii)) } );
        CHK_TRUE( ret->get_accepted() );
        s1.fNet->execReqResp("S2"); // replication.
        s1.fNet->execReqResp("S2"); // commit.
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }
    s1.fNet->makeReqFailAll("S3");
    CHK_NONNULL( s1.getTestSm()->last_snapshot().get() );
    CHK_GT( s1.getTestMgr()->get_inmem_log_store()->start_index(),
            s3.getTestMgr()->get_inmem_log_store()->next_slot() );

    // Transfer the snapshot to S3, stop before its last object is delivered.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    ulong snp_idx = 0;
    size_t num_objs = 0;
    for (size_t steps = 0; ; ++steps) {
        CHK_SM( steps, 100 );
        ptr<snapshot_sync_ctx> ctx =
            s1.fNet->getPeer(s1.raftServer.get(), 3)->get_snapshot_sync_ctx();
        ptr<req_msg> req = s1.fNet->getFirstPendingReq("S3");
        bool is_snp_req =
            req && req->get_type() == msg_type::install_snapshot_request;
        if ( ctx && is_snp_req && ctx->get_offset() > 0 &&
             ctx->get_offset() == ctx->get_snapshot()->get_last_log_idx() ) {
            snp_idx = ctx->get_snapshot()->get_last_log_idx();
            break;
        }
        if (!req) {
            s1.fTimer->invoke(timer_task_type::heartbeat_timer);
            continue;
        }
        if (is_snp_req) num_objs++;
        CHK_TRUE( s1.fNet->delieverReqTo("S3") );
        CHK_TRUE( s1.fNet->handleRespFrom("S3") );
    }
    CHK_GTEQ( num_objs, 2 );
    CHK_TRUE( s3.raftServer->is_receiving_snapshot() );

    // S3 restarts and loses its receive in progress,
    // while S1 keeps the transfer at the last object.
    s1.dbgLog(" --- shutting down S3 ---");
    s3.raftServer->shutdown();
    s3.fNet->shutdown();
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->execReqResp();
    s3.getTestSm()->setSnpObjRestart(1);
    CHK_Z( launch_servers( {&s3},
                           /* custom_params = */ nullptr,
                           /* restart = */ true ) );
    s1.dbgLog(" --- restarted S3 ---");

    ptr<snapshot_sync_ctx> kept_ctx =
        s1.fNet->getPeer(s1.raftServer.get(), 3)->get_snapshot_sync_ctx();
    CHK_NONNULL( kept_ctx.get() );
    CHK_EQ( snp_idx, kept_ctx->get_offset() );
    ulong start_before = s3.getTestMgr()->get_inmem_log_store()->start_index();
    uint64_t applies_before = s3.getTestSm()->getNumSnapshotApplies();

    // S1 resumes the transfer with the last object.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    for (size_t steps = 0; ; ++steps) {
        CHK_SM( steps, 20 );
        ptr<req_msg> req = s1.fNet->getFirstPendingReq("S3");
        if (req && req->get_type() == msg_type::install_snapshot_request) break;
        if (!req) {
            s1.fTimer->invoke(timer_task_type::heartbeat_timer);
            continue;
        }
        CHK_TRUE( s1.fNet->delieverReqTo("S3") );
        CHK_TRUE( s1.fNet->handleRespFrom("S3") );
    }
    ptr<req_msg> last_req = s1.fNet->getFirstPendingReq("S3");
    CHK_EQ( 1, last_req->log_entries().size() );
    ptr<snapshot_sync_req> last_obj =
        snapshot_sync_req::deserialize( last_req->log_entries()[0]->get_buf() );
    CHK_TRUE( last_obj->is_done() );
    CHK_EQ( snp_idx, last_obj->get_offset() );
    CHK_TRUE( s1.fNet->delieverReqTo("S3") );

    _msg( "snapshot idx %zu, S3 applies %zu -> %zu, S3 log start %zu -> %zu\n",
          (size_t)snp_idx,
          (size_t)applies_before,
          (size_t)s3.getTestSm()->getNumSnapshotApplies(),
          (size_t)start_before,
          (size_t)s3.getTestMgr()->get_inmem_log_store()->start_index() );

    // S3 did not install the snapshot whose last object it asked to resend.
    CHK_EQ( applies_before, s3.getTestSm()->getNumSnapshotApplies() );
    CHK_EQ( start_before, s3.getTestMgr()->get_inmem_log_store()->start_index() );

    // S1 does not credit S3 with the snapshot.
    CHK_TRUE( s1.fNet->handleRespFrom("S3") );
    ulong matched_idx =
        s1.fNet->getPeer(s1.raftServer.get(), 3)->get_matched_idx();
    _msg( "S1 matched idx of S3 %zu\n", (size_t)matched_idx );
    CHK_SM( matched_idx, snp_idx );

    // S1 resends the first object.
    ptr<req_msg> next_req = s1.fNet->getFirstPendingReq("S3");
    CHK_NONNULL( next_req.get() );
    CHK_TRUE( next_req->get_type() == msg_type::install_snapshot_request );
    CHK_EQ( 1, next_req->log_entries().size() );
    ptr<snapshot_sync_req> next_obj =
        snapshot_sync_req::deserialize( next_req->log_entries()[0]->get_buf() );
    CHK_FALSE( next_obj->is_done() );
    CHK_Z( next_obj->get_offset() );
    // S1 took the answer as accepted and moved the old context to the first object.
    // A decline, which also resends the first object, clears it at the last object.
    CHK_Z( kept_ctx->get_offset() );

    // S1 transfers a snapshot again and S3 catches up.
    for (size_t steps = 0; ; ++steps) {
        CHK_SM( steps, 500 );
        if ( !s3.raftServer->is_receiving_snapshot() &&
             !s1.fNet->getNumPendingReqs("S3") &&
             !s1.fNet->getNumPendingResps("S3") ) {
            break;
        }
        if (!s1.fNet->getNumPendingReqs("S3")) {
            s1.fTimer->invoke(timer_task_type::heartbeat_timer);
        }
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    CHK_EQ( s1.getTestMgr()->get_inmem_log_store()->next_slot(),
            s3.getTestMgr()->get_inmem_log_store()->next_slot() );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_EQ( applies_before + 1, s3.getTestSm()->getNumSnapshotApplies() );
    CHK_Z( s1.getTestSm()->getNumOpenedUserCtxs() );

    print_stats(pkgs);

    s1.fNet->makeReqFailAll("S2");
    s1.fNet->makeReqFailAll("S3");

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int snapshot_manual_creation_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Append a message using separate thread.
    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 100;
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 10;

    // Append messages asynchronously.
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    for (size_t ii=0; ii<NUM; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );

        handlers.push_back(ret);
    }

    // NOTE: Send it to S2 only, S3 will be lagging behind.
    s1.fNet->execReqResp("S2"); // replication.
    s1.fNet->execReqResp("S2"); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // One more time to make sure.
    s1.fNet->execReqResp("S2");
    s1.fNet->execReqResp("S2");
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Remember the current commit index.
    uint64_t committed_index = s1.raftServer->get_committed_log_idx();

    // Create a manual snapshot.
    ulong log_idx = s1.raftServer->create_snapshot();
    CHK_EQ( committed_index, log_idx );
    CHK_EQ( log_idx, s1.raftServer->get_last_snapshot_idx() );

    // Make req to S3 failed.
    s1.fNet->makeReqFail("S3");

    // Trigger heartbeat to S3, it will initiate snapshot transmission.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->execReqResp();

    // Send the entire snapshot.
    do {
        s1.fNet->execReqResp();
    } while (s3.raftServer->is_receiving_snapshot());

    s1.fNet->execReqResp(); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // State machine should be identical.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    CHK_EQ( committed_index, s3.getTestSm()->last_snapshot()->get_last_log_idx() );

    // There shouldn't be any open snapshot ctx.
    CHK_Z( s1.getTestSm()->getNumOpenedUserCtxs() );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    f_base->destroy();

    return 0;
}

int snapshot_creation_index_inversion_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Append a message using separate thread.
    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 5;

    // Set a callback function to manually create snapshot,
    // right before the automatic snapshot creation.
    bool manual_snp_creation_succ = false;
    s1.ctx->set_cb_func([&](cb_func::Type t, cb_func::Param* p) -> cb_func::ReturnCode {
        // At the beginning of an automatic snapshot creation,
        // create a manual snapshot, to mimic index inversion.
        if (t != cb_func::Type::SnapshotCreationBegin) {
            return cb_default(t, p);
        }

        // This function should be invoked only once, to avoid
        // infinite recursive call.
        static bool invoked = false;
        if (!invoked) {
            invoked = true;
            ulong log_idx = s1.raftServer->create_snapshot();
            manual_snp_creation_succ = (log_idx > 0);
        }
        return cb_func::ReturnCode::Ok;
    });

    // Append messages asynchronously.
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    for (size_t ii=0; ii<NUM; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );

        handlers.push_back(ret);
    }

    // NOTE: Send it to S2 only, S3 will be lagging behind.
    s1.fNet->execReqResp("S2"); // replication.
    s1.fNet->execReqResp("S2"); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // One more time to make sure.
    s1.fNet->execReqResp("S2");
    s1.fNet->execReqResp("S2");
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Snapshot creation should have happened only once, by manual creation.
    CHK_TRUE(manual_snp_creation_succ);
    CHK_EQ(1, s1.getTestSm()->getNumSnapshotCreations());

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    f_base->destroy();

    return 0;
}

int snapshot_scheduled_creation_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Append a message using separate thread.
    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 5;

    // Append messages asynchronously.
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    for (size_t ii = 0; ii < NUM; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );

        handlers.push_back(ret);
    }

    s1.fNet->execReqResp(); // replication.
    s1.fNet->execReqResp(); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // One more time to make sure.
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Manually create a snapshot.
    uint64_t log_idx = s1.raftServer->create_snapshot();
    CHK_GT(log_idx, 0);

    // Schedule snapshot creation and wait 500ms, there shouldn't be any progress.
    auto sched_ret = s1.raftServer->schedule_snapshot_creation();
    TestSuite::sleep_ms(500, "wait for async snapshot creation");
    CHK_FALSE(sched_ret->has_result());

    uint64_t last_idx = s1.raftServer->get_last_log_idx();

    // Append more messages asynchronously.
    for (size_t ii = NUM; ii < NUM * 2; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );

        handlers.push_back(ret);
    }

    s1.fNet->execReqResp(); // replication.
    s1.fNet->execReqResp(); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // One more time to make sure.
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Now it should have the result.
    CHK_TRUE(sched_ret->has_result());
    CHK_EQ(last_idx + 1, sched_ret->get());

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    f_base->destroy();

    return 0;
}

int snapshot_randomized_creation_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    const size_t NUM = 50;

    raft_params params;
    params.with_randomized_snapshot_creation_enabled(true);
    params.with_election_timeout_lower(0);
    params.with_election_timeout_upper(10000);
    params.with_hb_interval(5000);
    params.with_client_req_timeout(1000000);
    params.with_reserved_log_items(0);
    params.with_snapshot_enabled(NUM);
    params.with_log_sync_stopping_gap(1);

    CHK_Z( launch_servers( pkgs, &params ) );
    CHK_Z( make_group( pkgs ) );

    // Append a message using separate thread.
    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    // Append messages asynchronously.
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    for (size_t ii=0; ii<NUM; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );

        handlers.push_back(ret);
    }

    // NOTE: Send it to S2, S3
    s1.fNet->execReqResp(); // replication.
    s1.fNet->execReqResp(); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // One more time to make sure.
    s1.fNet->execReqResp(); // replication.
    s1.fNet->execReqResp(); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    CHK_NEQ(NUM, s1.getTestSm()->last_snapshot()->get_last_log_idx())
    CHK_NEQ(NUM, s2.getTestSm()->last_snapshot()->get_last_log_idx())
    CHK_NEQ(NUM, s3.getTestSm()->last_snapshot()->get_last_log_idx())

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    f_base->destroy();

    return 0;
}

int snapshot_close_for_removed_peer_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        // Set quorum to 1 so as to make S1 commits data locally.
        param.custom_commit_quorum_size_ = 1;
        param.custom_election_quorum_size_ = 1;
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 10;

    // Append messages asynchronously.
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    for (size_t ii=0; ii<NUM; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );

        handlers.push_back(ret);
    }
    // Wait for bg commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Make req to S2 failed.
    s1.fNet->makeReqFailAll("S2");

    // Heartbeat, this will initiate snapshot transfer to S2.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->execReqResp("S2");

    // Now remove S2.
    s1.raftServer->remove_srv(2);

    // Heartbeat, and make request fail.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->makeReqFailAll("S2");

    // After S2 is removed, the snapshot ctx should be destroyed.
    CHK_Z( s1.getTestSm()->getNumOpenedUserCtxs() );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int snapshot_user_ctx_not_created_after_shutdown_test(
        bool use_bg_thread_for_snapshot_io) {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        // Set quorum to 1 so as to make S1 commits data locally.
        param.custom_commit_quorum_size_ = 1;
        param.custom_election_quorum_size_ = 1;
        param.use_bg_thread_for_snapshot_io_ = use_bg_thread_for_snapshot_io;
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 10;

    // Append messages asynchronously.
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    for (size_t ii=0; ii<NUM; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );

        handlers.push_back(ret);
    }
    // Wait for bg commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // S2 got none of the new entries, and S1 has compacted its log
    // (snapshot distance 5, no reserved log items), so S2 needs a
    // snapshot. Drop the requests that are queued to S2.
    s1.fNet->makeReqFailAll("S2");

    // Before shutdown, a request to S2 starts a snapshot transfer
    // and opens a user context. Sync IO only: with async IO the
    // object is read on the IO thread.
    if (!use_bg_thread_for_snapshot_io) {
        ptr<req_msg> pre =
            s1.fNet->createAppendEntriesReq(s1.raftServer.get(), 2);
        CHK_NONNULL( pre.get() );
        CHK_EQ( msg_type::install_snapshot_request, pre->get_type() );
        CHK_EQ( static_cast<size_t>(1),
                s1.getTestSm()->getNumOpenedUserCtxs() );
        CHK_TRUE( s1.fNet->hasPeerSnapshotSyncCtx(s1.raftServer.get(), 2) );
    }

    // Shutdown frees it.
    s1.raftServer->shutdown();
    CHK_Z( s1.getTestSm()->getNumOpenedUserCtxs() );
    CHK_FALSE( s1.fNet->hasPeerSnapshotSyncCtx(s1.raftServer.get(), 2) );

    // Work that runs after shutdown (e.g. a late peer response that
    // advances the commit index) must not start a new transfer:
    // nothing would free its context.
    ptr<req_msg> late = s1.fNet->createAppendEntriesReq(s1.raftServer.get(), 2);
    CHK_NULL( late.get() );
    CHK_Z( s1.getTestSm()->getNumOpenedUserCtxs() );
    CHK_FALSE( s1.fNet->hasPeerSnapshotSyncCtx(s1.raftServer.get(), 2) );
    CHK_FALSE( snapshot_io_mgr::instance().has_pending_request(
                   s1.raftServer.get(), 2) );

    print_stats(pkgs);

    s2.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int snapshot_not_started_by_resp_during_shutdown_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    std::atomic<bool> armed(false);
    std::atomic<bool> stopped(false);

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    auto cb = [&](cb_func::Type t, cb_func::Param* p) -> cb_func::ReturnCode {
        if ( t == cb_func::Type::ReceivedAppendEntriesResp &&
             p && p->myId == 1 && armed.exchange(false) ) {
            s1.raftServer->stop_server();
            stopped = true;
        }
        return cb_default(t, p);
    };

    CHK_Z( launch_servers( pkgs, nullptr, false, cb ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    auto append_msg = [&](size_t idx) {
        std::string test_msg = "test" + std::to_string(idx);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        return s1.raftServer->append_entries( {msg} )->get_accepted();
    };

    // S1 commits the entries with S3 while its first request to S2 is in
    // flight. S1 compacts its log (snapshot distance 5, no reserved log
    // items), so S2 needs a snapshot.
    const size_t NUM = 10;
    for (size_t ii = 0; ii < NUM; ++ii) {
        CHK_TRUE( append_msg(ii) );
        s1.fNet->execReqResp(s3_addr);
    }
    while (s1.fNet->getNumPendingReqs(s3_addr)) {
        s1.fNet->execReqResp(s3_addr);
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // One more entry: S3 accepts it and the answer is still in flight.
    // The request to S2 fails.
    CHK_TRUE( append_msg(NUM) );
    CHK_TRUE( s1.fNet->delieverReqTo(s3_addr) );
    s1.fNet->makeReqFailAll(s2_addr);

    ptr<peer> p2 = s1.fNet->getPeer(s1.raftServer.get(), 2);
    CHK_NONNULL( p2.get() );
    const uint64_t s2_last_idx = p2->get_next_log_idx() - 1;
    CHK_GT( s1.sMgr->load_log_store()->start_index(), s2_last_idx );
    CHK_GT( s1.raftServer->get_last_snapshot_idx(), s2_last_idx );

    // S1 stops while it handles that answer: the commit sends the next
    // request to S2, which must not start a snapshot transfer.
    armed = true;
    CHK_TRUE( s1.fNet->handleRespFrom(s3_addr) );

    CHK_TRUE( stopped );
    CHK_Z( s1.getTestSm()->getNumOpenedUserCtxs() );
    CHK_FALSE( s1.fNet->hasPeerSnapshotSyncCtx(s1.raftServer.get(), 2) );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int snapshot_leader_switch_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Append a message using separate thread.
    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 5;
        if (pp->raftServer->get_id() == 2) {
            // S2: reserve more logs.
            param.reserved_log_items_ = 100;
        }
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 10;

    // Append messages asynchronously.
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    for (size_t ii = 0; ii < NUM; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );

        handlers.push_back(ret);
    }

    // NOTE: Send it to S2 only, S3 will be lagging behind.
    s1.fNet->execReqResp("S2"); // replication.
    s1.fNet->execReqResp("S2"); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // One more time to make sure.
    s1.fNet->execReqResp("S2");
    s1.fNet->execReqResp("S2");
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Make req to S3 failed.
    s1.fNet->makeReqFail("S3");

    // Trigger heartbeat to S3, it will initiate snapshot transmission.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    // Send a couple of messages.
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();

    // Remember the last log index of S3.
    uint64_t last_log_idx = s3.raftServer->get_last_log_idx();

    // Leader switch from S1 to S2.
    s2.raftServer->request_leadership();
    s2.fNet->execReqResp();

    // Send heartbeat.
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    s1.fNet->execReqResp();
    // After getting response of heartbeat, S1 will resign.
    s1.fNet->execReqResp();

    // Now S2 should have received takeover request.
    // Send vote requests.
    s2.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Send new config as a new leader.
    s2.fNet->execReqResp();
    // Follow-up: commit.
    s2.fNet->execReqResp();
    // Wait for bg commit for configuration change.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Send heartbeat twice.
    for (size_t ii = 0; ii < 2; ++ii) {
        s2.fTimer->invoke( timer_task_type::heartbeat_timer );
        s2.fNet->execReqResp();
        s2.fNet->execReqResp();
    }

    // S3 was in the middle of receiving snapshot, should reject the normal
    // append_entries request. That means, the last log index should remain the same.
    // Instead, S2 should re-initiate snapshot transmission.
    CHK_EQ( last_log_idx, s3.raftServer->get_last_log_idx() );

    // S3 should be in receiving snapshot state.
    CHK_TRUE( s3.raftServer->is_receiving_snapshot() );

    // Make req to S3 failed, and invoke heartbeat.
    // This will re-check the snapshot condition,
    // and should resume the previous snapshot transmission.
    s2.fNet->makeReqFail("S3");
    s2.fTimer->invoke( timer_task_type::heartbeat_timer );

    // Send the entire snapshot.
    do {
        s2.fNet->execReqResp();
    } while (s3.raftServer->is_receiving_snapshot());

    s2.fNet->execReqResp(); // Rest of logs and commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // There shouldn't be any open snapshot ctx.
    CHK_Z( s2.getTestSm()->getNumOpenedUserCtxs() );

    // Append one more log.
    for (size_t ii = NUM; ii < NUM + 1; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s2.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );

        handlers.push_back(ret);
    }
    s2.fNet->execReqResp(); // replication.
    s2.fNet->execReqResp(); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // State machine should be identical.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    f_base->destroy();

    return 0;
}

int snapshot_receiver_grants_prevote_after_leader_loss_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Append a message using separate thread.
    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    // Only S3's election timeouts are subject to the elapsed time check.
    const int S3_ELECTION_TIMEOUT_LOWER_MS = 200;
    const int SLEEP_PAST_TIMEOUT_MS = 250;
    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 5;
        if (pp->raftServer->get_id() == 3) {
            param.election_timeout_lower_bound_ = S3_ELECTION_TIMEOUT_LOWER_MS;
            param.election_timeout_upper_bound_ = S3_ELECTION_TIMEOUT_LOWER_MS * 2;
        }
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 10;

    // Append messages asynchronously.
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    for (size_t ii = 0; ii < NUM; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );

        handlers.push_back(ret);
    }

    // NOTE: Send it to S2 only, S3 will be lagging behind.
    s1.fNet->execReqResp("S2"); // replication.
    s1.fNet->execReqResp("S2"); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // One more time to make sure.
    s1.fNet->execReqResp("S2");
    s1.fNet->execReqResp("S2");
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Make req to S3 failed.
    s1.fNet->makeReqFail("S3");

    // Trigger heartbeat to S3, it will initiate snapshot transmission.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    // Send a couple of messages.
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();

    // S3 is in the middle of receiving the snapshot from a live leader.
    CHK_TRUE( s3.raftServer->is_receiving_snapshot() );
    CHK_TRUE( s3.raftServer->is_leader_alive() );

    // A genuine election timeout on S3 while S1 is slow.
    TestSuite::sleep_ms(SLEEP_PAST_TIMEOUT_MS);
    s3.fTimer->invoke( timer_task_type::election_timer );

    // The next snapshot request from S1 takes longer than S3's election
    // timeout to save. Then S3's election timer runs, as a timeout that
    // waited for `lock_` would: it must see the restart by the request.
    s3.getTestSm()->setSnpDelay(SLEEP_PAST_TIMEOUT_MS);
    CHK_GT( s1.fNet->getNumPendingReqs("S3"), 0 );
    s1.fNet->execReqResp("S3");
    s3.getTestSm()->setSnpDelay(0);
    s3.fTimer->invoke( timer_task_type::election_timer );

    // S3 still receives the snapshot and sees S1 as alive.
    CHK_TRUE( s3.raftServer->is_receiving_snapshot() );
    CHK_TRUE( s3.raftServer->is_leader_alive() );

    // S2 is cut off from S1 only: S3 must deny its pre-vote.
    uint64_t s3_term = s3.raftServer->get_term();
    s2.fTimer->invoke( timer_task_type::election_timer );
    for (size_t ii = 0; ii < 2; ++ii) {
        s2.fNet->makeReqFailAll("S1");
        s2.fNet->execReqResp();
    }
    CHK_FALSE( s2.raftServer->is_leader() );
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_EQ( s3_term, s3.raftServer->get_term() );

    // S1 goes offline in the middle of the snapshot transmission.
    s1.fNet->goesOffline();

    const size_t MAX_ATTEMPTS = 10;
    size_t attempts = 0;
    while (true) {
        attempts++;
        // Pre-vote and vote of S2.
        s2.fTimer->invoke( timer_task_type::election_timer );
        s2.fNet->execReqResp();
        s2.fNet->execReqResp();
        if (s2.raftServer->is_leader() || attempts >= MAX_ATTEMPTS) break;

        // A genuine election timeout on S3.
        TestSuite::sleep_ms(SLEEP_PAST_TIMEOUT_MS);
        s3.fTimer->invoke( timer_task_type::election_timer );
        // S3 grants pre-votes now, but never starts one.
        CHK_Z( s3.fNet->getNumPendingReqs("S1") );
        CHK_Z( s3.fNet->getNumPendingReqs("S2") );
    }

    // S2 is elected with the vote of S3.
    CHK_TRUE( s2.raftServer->is_leader() );

    // S3 still keeps the flag and never becomes a leader.
    CHK_TRUE( s3.raftServer->is_receiving_snapshot() );
    CHK_FALSE( s3.raftServer->is_leader() );

    // S2 sends its own snapshot to S3.
    const size_t MAX_ROUNDS = 50;
    for (size_t ii = 0;
         ii < MAX_ROUNDS && s3.raftServer->is_receiving_snapshot();
         ++ii) {
        s2.fTimer->invoke( timer_task_type::heartbeat_timer );
        s2.fNet->execReqResp();
    }
    CHK_FALSE( s3.raftServer->is_receiving_snapshot() );

    // A new log can be committed only with the ack of S3.
    {
        std::string test_msg = "test" + std::to_string(NUM);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s2.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );

        handlers.push_back(ret);
    }
    uint64_t new_log_idx = s2.raftServer->get_last_log_idx();
    // Rest of logs, replication and commit.
    for (size_t ii = 0;
         ii < MAX_ROUNDS
             && s3.raftServer->get_target_committed_log_idx() < new_log_idx;
         ++ii) {
        s2.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    CHK_EQ( new_log_idx, s2.raftServer->get_committed_log_idx() );
    CHK_EQ( new_log_idx, s3.raftServer->get_committed_log_idx() );
    CHK_TRUE( handlers.back()->has_result() );
    CHK_EQ( cmd_result_code::OK, handlers.back()->get_result_code() );

    // There shouldn't be any open snapshot ctx.
    CHK_Z( s2.getTestSm()->getNumOpenedUserCtxs() );

    // State machine should be identical.
    CHK_OK( s3.getTestSm()->isSame( *s2.getTestSm() ) );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    f_base->destroy();

    return 0;
}

int snapshot_request_rearms_prevote_denial_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Append a message using separate thread.
    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 5;
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 10;

    // Append messages asynchronously.
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    for (size_t ii = 0; ii < NUM; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );

        handlers.push_back(ret);
    }

    // NOTE: Send it to S2 only, S3 will be lagging behind.
    s1.fNet->execReqResp("S2"); // replication.
    s1.fNet->execReqResp("S2"); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // One more time to make sure.
    s1.fNet->execReqResp("S2");
    s1.fNet->execReqResp("S2");
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Make req to S3 failed.
    s1.fNet->makeReqFail("S3");

    // Trigger heartbeat to S3: it rejects the append, then S1 queues a snapshot request.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->execReqResp("S3");
    CHK_FALSE( s3.raftServer->is_receiving_snapshot() );

    // S3 times out before the snapshot request arrives and starts a pre-vote.
    s3.fTimer->invoke( timer_task_type::election_timer );
    s3.fNet->makeReqFailAll("S1");
    s3.fNet->makeReqFailAll("S2");

    // S1's snapshot request ends that pre-vote: S3 is a follower again.
    CHK_GT( s1.fNet->getNumPendingReqs("S3"), 0 );
    s1.fNet->execReqResp("S3");
    CHK_TRUE( s3.raftServer->is_receiving_snapshot() );

    // S2 is cut off from S1 only: S3 must deny its pre-vote.
    uint64_t s3_term = s3.raftServer->get_term();
    s2.fTimer->invoke( timer_task_type::election_timer );
    for (size_t ii = 0; ii < 2; ++ii) {
        s2.fNet->makeReqFailAll("S1");
        s2.fNet->execReqResp();
    }
    CHK_FALSE( s2.raftServer->is_leader() );
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_EQ( s3_term, s3.raftServer->get_term() );

    // S1 finishes the transfer, so S3 now covers S1's snapshot.
    const size_t MAX_ROUNDS = 50;
    for (size_t ii = 0;
         ii < MAX_ROUNDS && s3.raftServer->is_receiving_snapshot();
         ++ii) {
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        s1.fNet->execReqResp();
    }
    CHK_FALSE( s3.raftServer->is_receiving_snapshot() );
    for (size_t ii = 0;
         ii < MAX_ROUNDS && s1.fNet->getNumPendingReqs("S3") > 0;
         ++ii) {
        s1.fNet->execReqResp("S3");
    }
    CHK_Z( s1.fNet->getNumPendingReqs("S3") );
    CHK_GTEQ( s3.raftServer->get_target_committed_log_idx(),
              s1.raftServer->get_last_snapshot_idx() );

    // S3 starts another pre-vote.
    s3.fTimer->invoke( timer_task_type::election_timer );
    s3.fNet->makeReqFailAll("S1");
    s3.fNet->makeReqFailAll("S2");

    // S1 sends S3 a snapshot that S3 already covers, which ends that pre-vote.
    s1.fNet->setPeerNextLogIdxFloor(s1.raftServer.get(), 3, 0);
    s1.fNet->setPeerNextLogIdx(s1.raftServer.get(), 3, 1);
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_GT( s1.fNet->getNumPendingReqs("S3"), 0 );
    s1.fNet->execReqResp("S3");
    CHK_FALSE( s3.raftServer->is_receiving_snapshot() );

    // S2 is cut off from S1 only: S3 must deny its pre-vote again.
    s3_term = s3.raftServer->get_term();
    s2.fTimer->invoke( timer_task_type::election_timer );
    for (size_t ii = 0; ii < 2; ++ii) {
        s2.fNet->makeReqFailAll("S1");
        s2.fNet->execReqResp();
    }
    CHK_FALSE( s2.raftServer->is_leader() );
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_EQ( s3_term, s3.raftServer->get_term() );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    f_base->destroy();

    return 0;
}

int out_of_log_range_follower_grants_prevote_after_leader_loss_test(
        bool partial_snapshot) {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Append a message using separate thread.
    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    // Only S3's election timeouts are subject to the elapsed time check.
    const int S3_ELECTION_TIMEOUT_LOWER_MS = 200;
    const int SLEEP_PAST_TIMEOUT_MS = 250;
    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 5;
        if (pp->raftServer->get_id() == 3) {
            param.election_timeout_lower_bound_ = S3_ELECTION_TIMEOUT_LOWER_MS;
            param.election_timeout_upper_bound_ = S3_ELECTION_TIMEOUT_LOWER_MS * 2;
        }
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 10;
    auto append_to_s2_only = [&](size_t from) -> int {
        for (size_t ii = from; ii < from + NUM; ++ii) {
            std::string test_msg = "test" + std::to_string(ii);
            ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
            msg->put(test_msg);
            ptr< cmd_result< ptr<buffer> > > ret =
                s1.raftServer->append_entries( {msg} );
            CHK_TRUE( ret->get_accepted() );
        }
        for (size_t ii = 0; ii < 2; ++ii) {
            s1.fNet->execReqResp("S2"); // replication.
            s1.fNet->execReqResp("S2"); // commit.
            CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
        }
        return 0;
    };

    // S3 is lagging behind, and S1 compacts its log past S3's.
    CHK_Z( append_to_s2_only(0) );

    // Take the snapshot away, so that S1 has neither the logs S3 needs
    // nor a snapshot to replace them with.
    s1.fNet->clearLastSnapshot(s1.raftServer.get());

    // Make req to S3 failed.
    s1.fNet->makeReqFail("S3");

    // S1 warns S3 that it is out of log range.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    for (size_t ii = 0;
         ii < 20 && !s3.fNet->isServerOutOfLogRange(s3.raftServer.get());
         ++ii) {
        s1.fNet->execReqResp("S3");
    }
    CHK_TRUE( s3.fNet->isServerOutOfLogRange(s3.raftServer.get()) );
    CHK_TRUE( s3.raftServer->is_leader_alive() );

    if (partial_snapshot) {
        // S1 takes a new snapshot and sends a part of it to S3.
        uint64_t num_snapshots = s1.getTestSm()->getNumSnapshotCreations();
        CHK_Z( append_to_s2_only(NUM) );
        for (size_t ii = 0;
             ii < 200
                 && s1.getTestSm()->getNumSnapshotCreations() == num_snapshots;
             ++ii) {
            TestSuite::sleep_ms(10, "wait for a snapshot");
        }
        CHK_GT( s1.getTestSm()->getNumSnapshotCreations(), num_snapshots );

        for (size_t ii = 0;
             ii < 20 && !s3.raftServer->is_receiving_snapshot();
             ++ii) {
            s1.fTimer->invoke(timer_task_type::heartbeat_timer);
            s1.fNet->execReqResp("S3");
        }
        CHK_TRUE( s3.raftServer->is_receiving_snapshot() );
        CHK_TRUE( s3.fNet->isServerOutOfLogRange(s3.raftServer.get()) );
    }

    // A genuine election timeout on S3 while S1 is slow.
    TestSuite::sleep_ms(SLEEP_PAST_TIMEOUT_MS);
    s3.fTimer->invoke( timer_task_type::election_timer );
    CHK_Z( s3.fNet->getNumPendingReqs("S1") );
    CHK_Z( s3.fNet->getNumPendingReqs("S2") );

    // The next request from S1 shows S3 that S1 is alive.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->execReqResp("S3");
    CHK_TRUE( s3.fNet->isServerOutOfLogRange(s3.raftServer.get()) );
    CHK_EQ( partial_snapshot, s3.raftServer->is_receiving_snapshot() );
    CHK_TRUE( s3.raftServer->is_leader_alive() );

    // S1 goes offline.
    s1.fNet->goesOffline();

    const size_t MAX_ATTEMPTS = 10;
    size_t attempts = 0;
    while (true) {
        attempts++;
        // Pre-vote and vote of S2.
        s2.fTimer->invoke( timer_task_type::election_timer );
        s2.fNet->execReqResp();
        s2.fNet->execReqResp();
        if (s2.raftServer->is_leader() || attempts >= MAX_ATTEMPTS) break;

        // A genuine election timeout on S3.
        TestSuite::sleep_ms(SLEEP_PAST_TIMEOUT_MS);
        s3.fTimer->invoke( timer_task_type::election_timer );
        // S3 grants pre-votes now, but never starts one.
        CHK_Z( s3.fNet->getNumPendingReqs("S1") );
        CHK_Z( s3.fNet->getNumPendingReqs("S2") );
    }

    // S2 is elected with the vote of S3.
    CHK_TRUE( s2.raftServer->is_leader() );
    CHK_FALSE( s3.raftServer->is_leader() );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    f_base->destroy();

    return 0;
}

int stale_snapshot_finalization_role_change_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    ptr<FakeNetwork> f_net = cs_new<FakeNetwork>(s1_addr, f_base);
    f_base->addNetwork(f_net);

    ptr<FakeTimer> f_timer = cs_new<FakeTimer>(s1_addr, f_base->getLogger());
    ptr<TestMgr> s_mgr = cs_new<TestMgr>(1, s1_addr);
    ptr<TestSm> sm = cs_new<TestSm>(f_base->getLogger());
    ptr<logger_wrapper> log_wrapper = cs_new<logger_wrapper>("./srv1.log");
    ptr<logger> my_log = log_wrapper;

    raft_params params;
    params.with_election_timeout_lower(0);
    params.with_election_timeout_upper(10000);
    params.with_hb_interval(5000);
    params.with_client_req_timeout(1000000);
    params.with_reserved_log_items(0);
    params.with_snapshot_enabled(5);
    params.with_log_sync_stopping_gap(1);
    params.use_bg_thread_for_urgent_commit_ = false;

    context* ctx = new context( s_mgr, sm, {f_net}, my_log,
                                f_net, f_timer, params );
    ptr<StaleSnapshotTestServer> srv =
        cs_new<StaleSnapshotTestServer>
        ( ctx, raft_server::init_options(false, false, true) );

    ptr<snapshot> stale_snp =
        cs_new<snapshot>( 10, 3, s_mgr->load_config(), 0,
                          snapshot::logical_object );
    ptr<buffer> data = buffer::alloc(0);
    snapshot_sync_req req(stale_snp, 0, data, true);

    CHK_TRUE( srv->handle_stale_final_snapshot_as_leader(req) );
    CHK_NULL( sm->last_snapshot().get() );

    f_base->removeNetwork(s1_addr);
    log_wrapper->destroy();
    return 0;
}

// Regression test for incident #1479: stale snapshot_sync_is_needed flag
// when peer has advanced past the leader's snapshot.
//
// Production scenario: TOCTOU race between KeeperStateMachine's
// latest_snapshot_meta and NuRaft's last_snapshot_ causes
// is_snapshot_sync_needed to remain true while the peer's log
// has advanced past the snapshot. The old code called system_exit
// (abort); the fix clears the flag and falls through to normal
// replication or OOL handling.
//
// This test uses the raft_server_handler test helper to directly
// set the flag, since the TOCTOU race cannot be reproduced
// deterministically in the fake network framework.
int snapshot_stale_sync_flag_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Append a message using separate thread.
    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 5;
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 10;

    // Append messages asynchronously.
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    for (size_t ii = 0; ii < NUM; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );
        handlers.push_back(ret);
    }

    // Replicate to both S2 and S3.
    for (int ii = 0; ii < 4; ++ii) {
        s1.fNet->execReqResp();
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }

    // All servers should be in sync now with snapshot at ~index 10.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    uint64_t s3_log_idx = s3.raftServer->get_last_log_idx();

    // Leader must have a snapshot (snapshot_distance_=5, 10 entries appended).
    // This ensures we exercise the "peer caught up past snapshot" path,
    // not the "no snapshot exists" fallback.
    ptr<snapshot> leader_snp =
        s1.fNet->getLastSnapshot(s1.raftServer.get());
    CHK_NONNULL( leader_snp.get() );
    CHK_GTEQ( s3_log_idx, leader_snp->get_last_log_idx() );

    // --- Simulate the TOCTOU race condition ---
    // Force-set is_snapshot_sync_needed on the leader's peer for S3.
    // In production, this flag gets set via RECEIVING_SNAPSHOT response,
    // and becomes stale when the peer advances past the snapshot due to
    // election churn or concurrent snapshot installs.
    s1.fNet->setPeerSnapshotSyncNeeded(s1.raftServer.get(), 3, true);
    CHK_TRUE( s1.fNet->getPeerSnapshotSyncNeeded(
                  s1.raftServer.get(), 3) );

    // Also create a snapshot sync context on the peer, simulating a
    // partial snapshot transfer that was interrupted. Without this,
    // the hasPeerSnapshotSyncCtx assertion below would be vacuous
    // (checking nullptr == nullptr).
    s1.fNet->setPeerSnapshotInSync(
        s1.raftServer.get(), 3, leader_snp);
    CHK_TRUE( s1.fNet->hasPeerSnapshotSyncCtx(
                  s1.raftServer.get(), 3) );

    // Trigger heartbeat. With the old code, create_append_entries_req
    // would enter create_sync_snapshot_req and call system_exit (abort)
    // because peer's last_log_idx >= snapshot's last_log_idx.
    // With the fix, the early check at the top of create_append_entries_req
    // detects that entries_valid is true and the peer has caught up past
    // the snapshot, clears both the flag and context, and proceeds with
    // normal log replication.
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();

    // The flag should now be cleared.
    CHK_FALSE( s1.fNet->getPeerSnapshotSyncNeeded(
                   s1.raftServer.get(), 3) );

    // Snapshot sync context must also be cleaned up alongside the flag,
    // so that late install_snapshot_response messages cannot rewind
    // next_log_idx/matched_idx to a stale snapshot point.
    // (The response handler in handle_install_snapshot_resp drops
    // responses when sync_ctx is null, so clearing it here is sufficient.)
    CHK_FALSE( s1.fNet->hasPeerSnapshotSyncCtx(
                   s1.raftServer.get(), 3) );

    // S3 must NOT have received an out_of_log_range warning — it was
    // in range the whole time; only the stale snapshot_sync flag was wrong.
    CHK_FALSE( s3.fNet->isServerOutOfLogRange(s3.raftServer.get()) );

    // S3's log index should be unchanged (no rollback).
    CHK_EQ( s3_log_idx, s3.raftServer->get_last_log_idx() );

    // Append one more log and verify normal replication works.
    for (size_t ii = NUM; ii < NUM + 1; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );
        handlers.push_back(ret);
    }
    s1.fNet->execReqResp(); // replication.
    s1.fNet->execReqResp(); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // State machines should be identical after normal replication.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    // There shouldn't be any open snapshot ctx.
    CHK_Z( s1.getTestSm()->getNumOpenedUserCtxs() );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    f_base->destroy();

    return 0;
}

int snapshot_receiver_drops_transfer_on_new_term_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Append a message using separate thread.
    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 5;
        if (pp->raftServer->get_id() == 2) {
            // S2: never takes a snapshot.
            param.snapshot_distance_ = 1000000;
        }
        pp->raftServer->update_params(param);
    }

    s3.getTestSm()->setKeepReceivedSnapshotApart(true);

    const size_t NUM = 10;

    // Append messages asynchronously.
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    for (size_t ii = 0; ii < NUM; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );

        handlers.push_back(ret);
    }

    // NOTE: Send it to S2 only, S3 will be lagging behind.
    s1.fNet->execReqResp("S2"); // replication.
    s1.fNet->execReqResp("S2"); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // One more time to make sure.
    s1.fNet->execReqResp("S2");
    s1.fNet->execReqResp("S2");
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Make req to S3 failed.
    s1.fNet->makeReqFail("S3");

    // Trigger heartbeat to S3, it will initiate snapshot transmission.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    // Send a couple of messages.
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();

    CHK_TRUE( s3.raftServer->is_receiving_snapshot() );
    uint64_t last_log_idx = s3.raftServer->get_last_log_idx();
    uint64_t s3_term = s3.raftServer->get_term();

    // Leader switch from S1 to S2.
    s2.raftServer->request_leadership();
    s2.fNet->execReqResp();

    // Send heartbeat.
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    s1.fNet->execReqResp();
    // After getting response of heartbeat, S1 will resign.
    s1.fNet->execReqResp();

    // Now S2 should have received takeover request.
    // Send vote requests.
    s2.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    CHK_TRUE( s2.raftServer->is_leader() );
    CHK_GT( s3.raftServer->get_term(), s3_term );

    // The transfer of S1 ended with its term.
    CHK_FALSE( s3.raftServer->is_receiving_snapshot() );
    CHK_FALSE( s3.getTestMgr()->read_state()->is_receiving_snapshot() );

    // A new log can be committed only with the ack of S3.
    s1.fNet->goesOffline();

    std::string test_msg = "test" + std::to_string(NUM);
    ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
    msg->put(test_msg);
    ptr< cmd_result< ptr<buffer> > > ret =
        s2.raftServer->append_entries( {msg} );
    CHK_TRUE( ret->get_accepted() );
    handlers.push_back(ret);
    uint64_t new_log_idx = s2.raftServer->get_last_log_idx();

    const size_t MAX_ROUNDS = 50;
    for ( size_t ii = 0;
          ii < MAX_ROUNDS &&
          s3.raftServer->get_target_committed_log_idx() < new_log_idx;
          ++ii ) {
        s2.fTimer->invoke( timer_task_type::heartbeat_timer );
        s2.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    CHK_EQ( new_log_idx, s2.raftServer->get_committed_log_idx() );
    CHK_EQ( new_log_idx, s3.raftServer->get_committed_log_idx() );
    CHK_TRUE( handlers.back()->has_result() );
    CHK_EQ( cmd_result_code::OK, handlers.back()->get_result_code() );
    CHK_FALSE( s3.raftServer->is_receiving_snapshot() );
    CHK_GT( s3.raftServer->get_last_log_idx(), last_log_idx );
    CHK_OK( s3.getTestSm()->isSame( *s2.getTestSm() ) );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    f_base->destroy();

    return 0;
}

int snapshot_async_request_state_lifecycle_test() {
    ptr<cluster_config> config = cs_new<cluster_config>();
    ptr<snapshot> snp =
        cs_new<snapshot>(10, 3, config, 0, snapshot::logical_object);
    snapshot_sync_ctx sync_ctx(snp, 2, 1000);

    CHK_FALSE( sync_ctx.is_async_snapshot_transfer_started() );
    CHK_FALSE( sync_ctx.is_async_snapshot_request_in_progress() );

    CHK_TRUE( sync_ctx.begin_async_snapshot_request() );
    CHK_TRUE( sync_ctx.is_async_snapshot_transfer_started() );
    CHK_TRUE( sync_ctx.is_async_snapshot_request_in_progress() );

    CHK_FALSE( sync_ctx.begin_async_snapshot_request() );
    CHK_TRUE( sync_ctx.is_async_snapshot_transfer_started() );
    CHK_TRUE( sync_ctx.is_async_snapshot_request_in_progress() );

    sync_ctx.finish_async_snapshot_request();
    CHK_TRUE( sync_ctx.is_async_snapshot_transfer_started() );
    CHK_FALSE( sync_ctx.is_async_snapshot_request_in_progress() );

    CHK_TRUE( sync_ctx.begin_async_snapshot_request() );
    sync_ctx.finish_async_snapshot_transfer();
    CHK_FALSE( sync_ctx.is_async_snapshot_transfer_started() );
    CHK_FALSE( sync_ctx.is_async_snapshot_request_in_progress() );

    return 0;
}

int async_snapshot_does_not_reselect_snapshot_at_offset_zero_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    for (auto& entry: pkgs) {
        raft_params param = entry->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 5;
        param.use_bg_thread_for_snapshot_io_ = true;
        entry->raftServer->update_params(param);
    }

    for (size_t ii = 0; ii < 10; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< raft_result > ret = s1.raftServer->append_entries( {msg} );
        CHK_TRUE( ret->get_accepted() );
    }
    for (int ii = 0; ii < 4; ++ii) {
        s1.fNet->execReqResp();
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }

    ptr<snapshot> original_snp =
        s1.fNet->getLastSnapshot(s1.raftServer.get());
    CHK_NONNULL( original_snp.get() );

    ptr<snapshot> newer_snp =
        cs_new<snapshot>( original_snp->get_last_log_idx() + 100,
                          original_snp->get_last_log_term(),
                          original_snp->get_last_config(),
                          0,
                          snapshot::logical_object );
    s1.fNet->setLastSnapshot(s1.raftServer.get(), newer_snp);

    s1.fNet->setPeerSnapshotInSync(s1.raftServer.get(), 3, original_snp);
    s1.fNet->setPeerSnapshotSyncNeeded(s1.raftServer.get(), 3, true);
    s1.fNet->setPeerNextLogIdx(s1.raftServer.get(), 3, 1);
    s1.fNet->beginPeerSnapshotAsyncRequest(s1.raftServer.get(), 3);

    ptr<req_msg> req =
        s1.fNet->createAppendEntriesReq(s1.raftServer.get(), 3);
    CHK_NULL( req.get() );

    CHK_EQ( original_snp->get_last_log_idx(),
            s1.fNet->getPeerSnapshotSyncCtxLastLogIdx(
                s1.raftServer.get(), 3) );
    CHK_TRUE( s1.fNet->getPeerAsyncSnapshotRequestInProgress(
                  s1.raftServer.get(), 3) );
    CHK_TRUE( s1.fNet->getPeerAsyncSnapshotTransferStarted(
                  s1.raftServer.get(), 3) );

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    f_base->destroy();
    return 0;
}

int active_async_snapshot_context_not_cleared_by_caught_up_branch_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    for (auto& entry: pkgs) {
        raft_params param = entry->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 5;
        param.use_bg_thread_for_snapshot_io_ = true;
        entry->raftServer->update_params(param);
    }

    for (size_t ii = 0; ii < 10; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< raft_result > ret = s1.raftServer->append_entries( {msg} );
        CHK_TRUE( ret->get_accepted() );
    }
    for (int ii = 0; ii < 4; ++ii) {
        s1.fNet->execReqResp();
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }

    ptr<snapshot> leader_snp =
        s1.fNet->getLastSnapshot(s1.raftServer.get());
    CHK_NONNULL( leader_snp.get() );

    s1.fNet->setPeerSnapshotInSync(s1.raftServer.get(), 3, leader_snp);
    s1.fNet->setPeerSnapshotSyncNeeded(s1.raftServer.get(), 3, true);
    s1.fNet->setPeerNextLogIdx(
        s1.raftServer.get(), 3, leader_snp->get_last_log_idx() + 1);
    s1.fNet->beginPeerSnapshotAsyncRequest(s1.raftServer.get(), 3);

    ptr<req_msg> active_req =
        s1.fNet->createAppendEntriesReq(s1.raftServer.get(), 3);
    CHK_NULL( active_req.get() );
    CHK_TRUE( s1.fNet->hasPeerSnapshotSyncCtx(
                  s1.raftServer.get(), 3) );
    CHK_TRUE( s1.fNet->getPeerAsyncSnapshotTransferStarted(
                  s1.raftServer.get(), 3) );

    s1.fNet->setPeerSnapshotInSync(s1.raftServer.get(), 3, leader_snp);
    s1.fNet->setPeerSnapshotSyncNeeded(s1.raftServer.get(), 3, true);
    s1.fNet->setPeerNextLogIdx(
        s1.raftServer.get(), 3, leader_snp->get_last_log_idx() + 1);

    ptr<req_msg> stale_req =
        s1.fNet->createAppendEntriesReq(s1.raftServer.get(), 3);
    (void)stale_req;
    CHK_FALSE( s1.fNet->hasPeerSnapshotSyncCtx(
                   s1.raftServer.get(), 3) );
    CHK_FALSE( s1.fNet->getPeerSnapshotSyncNeeded(
                   s1.raftServer.get(), 3) );

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    f_base->destroy();
    return 0;
}

// Test for Fix 1: create_sync_snapshot_req handles null snapshot
// gracefully instead of calling system_exit/abort.
//
// Exercises the path via handle_join_leave -> sync_log_to_new_srv
// -> create_sync_snapshot_req, where get_last_snapshot() returns
// nullptr. The fix returns an empty request and sets the retry
// flag instead of aborting.
int snapshot_null_snapshot_join_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Append a message using separate thread.
    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 5;
        param.reserved_log_items_ = 0;
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 10;

    // Append messages.
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    for (size_t ii = 0; ii < NUM; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );
        CHK_TRUE( ret->get_accepted() );
        handlers.push_back(ret);
    }

    // Replicate and commit — triggers snapshot + log compaction.
    for (int ii = 0; ii < 4; ++ii) {
        s1.fNet->execReqResp();
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }

    // Verify snapshot was created and logs compacted.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );

    // Null out the leader's last_snapshot_ to simulate the race
    // condition where the snapshot becomes unavailable.
    s1.fNet->clearLastSnapshot(s1.raftServer.get());

    // Add a brand-new server S3. Its start_idx is 0, which is
    // < log_store_->start_index() (logs are compacted), so
    // sync_log_to_new_srv calls create_sync_snapshot_req.
    // With last_snapshot_ == nullptr, get_last_snapshot() returns null.
    //
    // Old behavior: system_exit -> abort.
    // New behavior (Fix 1): log warning, set retry flag, return.
    std::string s3_addr = "S3";
    RaftPkg s3(f_base, 3, s3_addr);
    CHK_Z( launch_servers( {&s3} ) );
    pkgs.push_back(&s3);

    s1.raftServer->add_srv( *(s3.getTestMgr()->get_srv_config()) );

    // Drive the join request/response. This calls sync_log_to_new_srv
    // which enters create_sync_snapshot_req with a null snapshot.
    // The server must NOT abort.
    s1.fNet->execReqResp();

    // Leader should still be alive.
    CHK_TRUE( s1.raftServer->is_leader() );

    // Restore the snapshot by appending more entries to trigger
    // a new snapshot creation cycle.
    for (size_t ii = NUM; ii < NUM + 5; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );
        CHK_TRUE( ret->get_accepted() );
        handlers.push_back(ret);
    }

    // Replicate and commit — creates a new snapshot, restoring
    // last_snapshot_ to a valid pointer.
    for (int ii = 0; ii < 4; ++ii) {
        s1.fNet->execReqResp();
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }

    // Retry the join: trigger heartbeats and drive the protocol
    // until S3 finishes receiving the snapshot and catches up.
    for (int ii = 0; ii < 10; ++ii) {
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        s1.fNet->execReqResp();
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
        if (!s3.raftServer->is_receiving_snapshot()) break;
    }

    // A few more rounds to finalize log replication and commit.
    for (int ii = 0; ii < 4; ++ii) {
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        s1.fNet->execReqResp();
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }

    // State machines should match.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    // No open snapshot contexts should remain.
    CHK_Z( s1.getTestSm()->getNumOpenedUserCtxs() );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    f_base->destroy();

    return 0;
}

int snapshot_append_rejection_compacted_boundary_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        if (pp->raftServer->get_id() == 3) {
            param.snapshot_distance_ = 5;
            param.reserved_log_items_ = 0;
        } else {
            param.snapshot_distance_ = 100;
            param.reserved_log_items_ = 100;
        }
        pp->raftServer->update_params(param);
    }

    CHK_Z( append_and_replicate(s1, pkgs, 0, 5) );

    ptr<snapshot> s3_snp = s3.fNet->getLastSnapshot(s3.raftServer.get());
    CHK_NONNULL( s3_snp.get() );
    ulong snapshot_idx = s3_snp->get_last_log_idx();
    ulong boundary_next_idx = snapshot_idx + 1;

    raft_params s3_params = s3.raftServer->get_current_params();
    s3_params.snapshot_distance_ = 100;
    s3.raftServer->update_params(s3_params);

    CHK_Z( append_and_replicate(s1, pkgs, 5, 2) );
    CHK_GT( s3.getTestMgr()->get_inmem_log_store()->next_slot(),
            boundary_next_idx );

    ulong matched_before = 1;
    s1.fNet->setPeerNextLogIdx(s1.raftServer.get(), 3, snapshot_idx);
    s1.fNet->setPeerNextLogIdxFloor(s1.raftServer.get(), 3, 0);
    s1.fNet->setPeerMatchedIdx(s1.raftServer.get(), 3, matched_before);
    s1.fNet->setPeerLastAcceptedLogIdx(
        s1.raftServer.get(), 3, matched_before);

    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    CHK_TRUE( s1.fNet->delieverReqTo("S3") );
    CHK_TRUE( s1.fNet->handleRespFrom("S3") );

    CHK_EQ( boundary_next_idx,
            s1.fNet->getPeerNextLogIdx(s1.raftServer.get(), 3) );
    CHK_EQ( boundary_next_idx,
            s1.fNet->getPeerNextLogIdxFloor(s1.raftServer.get(), 3) );
    CHK_EQ( matched_before,
            s1.fNet->getPeerMatchedIdx(s1.raftServer.get(), 3) );
    CHK_EQ( matched_before,
            s1.fNet->getPeerLastAcceptedLogIdx(s1.raftServer.get(), 3) );

    CHK_TRUE( s1.fNet->execReqResp("S3") );
    CHK_GT( s1.fNet->getPeerNextLogIdx(s1.raftServer.get(), 3),
            boundary_next_idx );
    CHK_GTEQ( s1.fNet->getPeerMatchedIdx(s1.raftServer.get(), 3),
              snapshot_idx );

    s1.fNet->makeReqFailAll("S2");
    s1.fNet->makeReqFailAll("S3");

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int snapshot_stops_stream_mode_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        if (pp->raftServer->get_id() == 1) {
            param.max_log_gap_in_stream_ = 3;
        }
        pp->raftServer->update_params(param);
    }

    // S3 is replicated in stream mode.
    CHK_Z( append_and_replicate(s1, pkgs, 0, 1) );
    CHK_GT( drain_peer(s1, "S2", 100), -1 );
    CHK_GT( drain_peer(s1, "S3", 100), -1 );
    CHK_GT( s1.fNet->getPeer(s1.raftServer.get(), 3)->get_last_streamed_log_idx(),
            0 );
    CHK_Z( s1.fNet->getNumPendingReqs("S3") );

    // S3 stops responding: its stream stops at the gap, while S1 commits
    // with S2 and compacts its log past the last streamed entry.
    size_t next_msg = 1;
    auto append_without_s3 = [&]() -> int {
        ptr<raft_result> ret = s1.raftServer->append_entries(
            { make_test_msg("test" + std::to_string(next_msg++)) } );
        CHK_TRUE( ret->get_accepted() );
        CHK_GT( drain_peer(s1, "S2", 100), -1 );
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
        return 0;
    };
    for (size_t ii = 0; ii < 30; ++ii) {
        CHK_Z( append_without_s3() );
        if (s1.fNet->hasPeerSnapshotSyncCtx(s1.raftServer.get(), 3)) break;
    }
    CHK_TRUE( s1.fNet->hasPeerSnapshotSyncCtx(s1.raftServer.get(), 3) );
    size_t pending_at_snapshot = s1.fNet->getNumPendingReqs("S3");

    // While the snapshot request is in flight, appends and heartbeats must
    // not send S3 more snapshot requests.
    raft_params s1_params = s1.raftServer->get_current_params();
    s1_params.snapshot_distance_ = 100;
    s1.raftServer->update_params(s1_params);
    for (size_t ii = 0; ii < 5; ++ii) {
        CHK_Z( append_without_s3() );
    }
    for (size_t ii = 0; ii < 3; ++ii) {
        s1.fTimer->invoke(timer_task_type::heartbeat_timer);
        CHK_GT( drain_peer(s1, "S2", 100), -1 );
    }
    int64_t piled = (int64_t)s1.fNet->getNumPendingReqs("S3") -
                    (int64_t)pending_at_snapshot;

    // S3 comes back: it gets one snapshot, then catches up through the log.
    int steps = -1;
    size_t useless_snapshot_reqs = 0;
    for (int ii = 0; ii < 500; ++ii) {
        ptr<req_msg> req = s1.fNet->getFirstPendingReq("S3");
        if ( req &&
             req->get_type() == msg_type::install_snapshot_request &&
             req->get_last_log_idx() <= s3.raftServer->get_committed_log_idx() ) {
            // S3 already has this snapshot, so it declines it.
            useless_snapshot_reqs++;
        }
        bool delivered = s1.fNet->delieverReqTo("S3");
        bool handled = s1.fNet->handleRespFrom("S3");
        if (!delivered && !handled) {
            steps = ii;
            break;
        }
    }
    int sm_exec_rc = wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC);

    _msg("steps %d, useless snapshot requests %zu, piled snapshot requests %lld\n",
         steps, useless_snapshot_reqs, (long long)piled);
    CHK_GT( steps, -1 );
    CHK_Z( sm_exec_rc );
    CHK_EQ( s1.getTestMgr()->get_inmem_log_store()->next_slot(),
            s3.getTestMgr()->get_inmem_log_store()->next_slot() );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_Z( useless_snapshot_reqs );
    CHK_Z( piled );
    CHK_GT( s1.fNet->getPeer(s1.raftServer.get(), 3)->get_last_streamed_log_idx(),
            0 );
    CHK_Z( s1.getTestSm()->getNumOpenedUserCtxs() );

    s1.fNet->makeReqFailAll("S2");
    s1.fNet->makeReqFailAll("S3");

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int snapshot_install_discards_diverged_log_test(bool conf_above_snapshot) {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    raft_params custom_params;
    custom_params.election_timeout_lower_bound_ = 0;
    custom_params.election_timeout_upper_bound_ = 1000;
    custom_params.heart_beat_interval_ = 500;
    custom_params.snapshot_distance_ = 100;
    CHK_Z( launch_servers( pkgs, &custom_params ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        if (pp->raftServer->get_id() == 2) {
            param.reserved_log_items_ = 0;
        }
        pp->raftServer->update_params(param);
    }

    CHK_Z( append_and_replicate(s1, pkgs, 0, 3) );
    ptr<inmem_log_store> s1_log = s1.getTestMgr()->get_inmem_log_store();
    uint64_t idx_before_div = s1_log->next_slot() - 1;

    // S1 appends a config change and more logs that never leave it. The
    // config change is either the first or the last of them.
    const size_t NUM_DIVERGED = 10;
    if (!conf_above_snapshot) {
        CHK_EQ( cmd_result_code::OK,
                s1.raftServer->flip_learner_flag(3, true)->get_result_code() );
    }
    for (size_t ii = 0; ii < NUM_DIVERGED; ++ii) {
        s1.raftServer->append_entries
            ( { make_test_msg("diverged" + std::to_string(ii)) } );
    }
    if (conf_above_snapshot) {
        CHK_EQ( cmd_result_code::OK,
                s1.raftServer->flip_learner_flag(3, true)->get_result_code() );
    }
    uint64_t s1_last_idx = s1_log->next_slot() - 1;
    CHK_EQ( idx_before_div + 1 + NUM_DIVERGED, s1_last_idx );
    uint64_t conf_idx = conf_above_snapshot ? s1_last_idx : idx_before_div + 1;
    CHK_TRUE( s1_log->is_conf(conf_idx) );
    CHK_TRUE( s1.fNet->isConfigChanging(s1.raftServer.get()) );

    // S2 becomes the leader with S3's vote.
    s2.fTimer->invoke( timer_task_type::election_timer );
    s3.fTimer->invoke( timer_task_type::election_timer );
    s2.fNet->execReqResp( s3_addr );
    s2.fNet->execReqResp( s3_addr );
    s2.fNet->execReqResp( s3_addr );
    s2.fNet->execReqResp( s3_addr );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_TRUE( s2.raftServer->is_leader() );

    s2.fNet->makeReqFailAll( s1_addr );
    s3.fNet->makeReqFailAll( s1_addr );
    s3.fNet->makeReqFailAll( s2_addr );

    // S1's requests are rejected for the old term, S1 becomes a follower.
    s1.fNet->execReqResp();
    CHK_FALSE( s1.raftServer->is_leader() );

    // S2 commits new logs with S3, then creates a snapshot inside S1's
    // diverged range and compacts its log up to it.
    for (size_t ii = 0; ii < 5; ++ii) {
        s2.raftServer->append_entries
            ( { make_test_msg("new" + std::to_string(ii)) } );
    }
    for (size_t ii = 0; ii < 4; ++ii) {
        s2.fNet->execReqResp( s3_addr );
    }
    s2.fNet->makeReqFailAll( s1_addr );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    uint64_t snp_idx = s2.raftServer->create_snapshot();
    CHK_GT( snp_idx, idx_before_div + 1 );
    CHK_GT( s1_last_idx, snp_idx );
    CHK_EQ( snp_idx + 1,
            s2.getTestMgr()->get_inmem_log_store()->start_index() );

    for (size_t ii = 0; ii < 3; ++ii) {
        s2.raftServer->append_entries
            ( { make_test_msg("after" + std::to_string(ii)) } );
    }
    for (size_t ii = 0; ii < 4; ++ii) {
        s2.fNet->execReqResp( s3_addr );
    }
    s2.fNet->makeReqFailAll( s1_addr );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // S2 sends its snapshot to S1.
    size_t num_rollbacks = s1.getTestSm()->getRollbackIdxs().size();
    size_t num_events = s1.getTestSm()->getEvents().size();
    s2.fNet->makeReqFailAll( s1_addr );
    CHK_TRUE( s2.fNet->forceRecreatePeerRpc(s2.raftServer.get(), 1) );
    s2.fNet->setPeerNextLogIdx(s2.raftServer.get(), 1, snp_idx);
    s2.fTimer->invoke( timer_task_type::heartbeat_timer );
    do {
        CHK_TRUE( s2.fNet->execReqResp( s1_addr ) );
    } while (s1.raftServer->is_receiving_snapshot());
    CHK_NONNULL( s1.getTestSm()->last_snapshot().get() );
    CHK_EQ( snp_idx, s1.getTestSm()->last_snapshot()->get_last_log_idx() );

    // The whole diverged log is gone, and its logs after the snapshot are
    // rolled back in reverse order, before the snapshot is applied.
    CHK_EQ( snp_idx + 1, s1_log->start_index() );
    CHK_EQ( snp_idx + 1, s1_log->next_slot() );
    CHK_FALSE( s1.fNet->isConfigChanging(s1.raftServer.get()) );
    const std::list<uint64_t> r_idxs = s1.getTestSm()->getRollbackIdxs();
    size_t num_conf_rollbacks = conf_above_snapshot ? 1 : 0;
    CHK_EQ( num_rollbacks + (s1_last_idx - snp_idx) - num_conf_rollbacks,
            r_idxs.size() );
    auto r_itr = r_idxs.begin();
    std::advance(r_itr, num_rollbacks);
    for (uint64_t idx = s1_last_idx; idx > snp_idx; --idx) {
        if (idx == conf_idx) continue;
        CHK_EQ( idx, *r_itr );
        ++r_itr;
    }

    std::list<std::string> expected_events;
    for (uint64_t idx = s1_last_idx; idx > snp_idx; --idx) {
        expected_events.push_back
            ( (idx == conf_idx ? "rollback_config " : "rollback ") +
              std::to_string(idx) );
    }
    expected_events.push_back("apply_snapshot " + std::to_string(snp_idx));
    std::list<std::string> events = s1.getTestSm()->getEvents();
    CHK_EQ( num_events + expected_events.size(), events.size() );
    auto e_itr = events.begin();
    std::advance(e_itr, num_events);
    for (const std::string& expected: expected_events) {
        CHK_EQ( expected, *e_itr );
        ++e_itr;
    }

    // S2 replicates the rest.
    for (size_t ii = 0; ii < 4; ++ii) {
        s2.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_EQ( s2.getTestMgr()->get_inmem_log_store()->next_slot(),
            s1_log->next_slot() );
    CHK_OK( s1.getTestSm()->isSame( *s2.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s2.getTestSm() ) );
    CHK_EQ( r_idxs.size(), s1.getTestSm()->getRollbackIdxs().size() );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int snapshot_install_keeps_log_continuing_snapshot_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 100;
        if (pp->raftServer->get_id() == 1) {
            param.reserved_log_items_ = 0;
        }
        pp->raftServer->update_params(param);
    }

    CHK_Z( append_and_replicate(s1, pkgs, 0, 3) );
    ptr<inmem_log_store> s2_log = s2.getTestMgr()->get_inmem_log_store();
    uint64_t s2_commit_idx = s2.raftServer->get_committed_log_idx();

    // S3 gets 3 new logs, S2 gets those and 3 more, both before S1 commits
    // any of them.
    CHK_TRUE( s1.fNet->makePeerBusy(s1.raftServer.get(), 2) );
    for (size_t ii = 0; ii < 2; ++ii) {
        std::vector< ptr<buffer> > msgs;
        for (size_t jj = 0; jj < 3; ++jj) {
            msgs.push_back
                ( make_test_msg("new" + std::to_string(ii * 3 + jj)) );
        }
        CHK_TRUE( s1.raftServer->append_entries(msgs)->get_accepted() );
    }
    uint64_t last_idx = s1.getTestMgr()->get_inmem_log_store()->next_slot() - 1;
    s1.fNet->setPeerFree(s1.raftServer.get(), 2);
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_TRUE( s1.fNet->delieverReqTo(s2_addr) );
    CHK_EQ( last_idx + 1, s2_log->next_slot() );

    // S1 commits the first 3 with S3 and creates a snapshot there.
    CHK_TRUE( s1.fNet->execReqResp( s3_addr ) );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    uint64_t snp_idx = s1.raftServer->create_snapshot();
    CHK_EQ( last_idx - 3, snp_idx );
    CHK_GT( snp_idx, s2_commit_idx );
    CHK_EQ( s2_commit_idx, s2.raftServer->get_committed_log_idx() );
    CHK_EQ( snp_idx + 1, s1.getTestMgr()->get_inmem_log_store()->start_index() );

    // Force the snapshot on S2, whose log continues it.
    CHK_TRUE( s1.fNet->handleRespFrom(s2_addr) );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    s1.fNet->makeReqFailAll( s2_addr );
    CHK_TRUE( s1.fNet->forceRecreatePeerRpc(s1.raftServer.get(), 2) );
    s1.fNet->setPeerNextLogIdx(s1.raftServer.get(), 2, snp_idx);
    size_t num_rollbacks = s2.getTestSm()->getRollbackIdxs().size();
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    do {
        CHK_TRUE( s1.fNet->execReqResp( s2_addr ) );
    } while (s2.raftServer->is_receiving_snapshot());
    CHK_NONNULL( s2.getTestSm()->last_snapshot().get() );
    CHK_EQ( snp_idx, s2.getTestSm()->last_snapshot()->get_last_log_idx() );

    CHK_EQ( snp_idx + 1, s2_log->start_index() );
    CHK_EQ( last_idx + 1, s2_log->next_slot() );
    CHK_EQ( num_rollbacks, s2.getTestSm()->getRollbackIdxs().size() );

    for (size_t ii = 0; ii < 4; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_EQ( num_rollbacks, s2.getTestSm()->getRollbackIdxs().size() );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int snapshot_install_past_log_end_clears_config_change_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    raft_params custom_params;
    custom_params.election_timeout_lower_bound_ = 0;
    custom_params.election_timeout_upper_bound_ = 1000;
    custom_params.heart_beat_interval_ = 500;
    custom_params.snapshot_distance_ = 100;
    CHK_Z( launch_servers( pkgs, &custom_params ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        if (pp->raftServer->get_id() == 2) {
            param.reserved_log_items_ = 0;
        }
        pp->raftServer->update_params(param);
    }

    CHK_Z( append_and_replicate(s1, pkgs, 0, 3) );
    ptr<inmem_log_store> s1_log = s1.getTestMgr()->get_inmem_log_store();

    // S1 appends a config change that never leaves it.
    CHK_EQ( cmd_result_code::OK,
            s1.raftServer->flip_learner_flag(3, true)->get_result_code() );
    uint64_t s1_last_idx = s1_log->next_slot() - 1;
    CHK_TRUE( s1_log->is_conf(s1_last_idx) );
    CHK_TRUE( s1.fNet->isConfigChanging(s1.raftServer.get()) );

    // S2 becomes the leader with S3's vote.
    s2.fTimer->invoke( timer_task_type::election_timer );
    s3.fTimer->invoke( timer_task_type::election_timer );
    s2.fNet->execReqResp( s3_addr );
    s2.fNet->execReqResp( s3_addr );
    s2.fNet->execReqResp( s3_addr );
    s2.fNet->execReqResp( s3_addr );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_TRUE( s2.raftServer->is_leader() );

    s2.fNet->makeReqFailAll( s1_addr );
    s3.fNet->makeReqFailAll( s1_addr );
    s3.fNet->makeReqFailAll( s2_addr );

    // S1's requests are rejected for the old term, S1 becomes a follower.
    s1.fNet->execReqResp();
    CHK_FALSE( s1.raftServer->is_leader() );

    // S2 commits new logs with S3, then creates a snapshot past S1's last
    // log and compacts its log up to it.
    for (size_t ii = 0; ii < 5; ++ii) {
        s2.raftServer->append_entries
            ( { make_test_msg("new" + std::to_string(ii)) } );
    }
    for (size_t ii = 0; ii < 4; ++ii) {
        s2.fNet->execReqResp( s3_addr );
    }
    s2.fNet->makeReqFailAll( s1_addr );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    uint64_t snp_idx = s2.raftServer->create_snapshot();
    CHK_GT( snp_idx, s1_last_idx );
    CHK_EQ( snp_idx + 1,
            s2.getTestMgr()->get_inmem_log_store()->start_index() );

    for (size_t ii = 0; ii < 3; ++ii) {
        s2.raftServer->append_entries
            ( { make_test_msg("after" + std::to_string(ii)) } );
    }
    for (size_t ii = 0; ii < 4; ++ii) {
        s2.fNet->execReqResp( s3_addr );
    }
    s2.fNet->makeReqFailAll( s1_addr );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // S2 sends its snapshot to S1.
    size_t num_rollbacks = s1.getTestSm()->getRollbackIdxs().size();
    s2.fNet->makeReqFailAll( s1_addr );
    CHK_TRUE( s2.fNet->forceRecreatePeerRpc(s2.raftServer.get(), 1) );
    s2.fNet->setPeerNextLogIdx(s2.raftServer.get(), 1, snp_idx);
    s2.fTimer->invoke( timer_task_type::heartbeat_timer );
    do {
        CHK_TRUE( s2.fNet->execReqResp( s1_addr ) );
    } while (s1.raftServer->is_receiving_snapshot());
    CHK_NONNULL( s1.getTestSm()->last_snapshot().get() );
    CHK_EQ( snp_idx, s1.getTestSm()->last_snapshot()->get_last_log_idx() );

    // The log is compacted past the uncommitted config change, so no config
    // change is pending any more.
    CHK_EQ( snp_idx + 1, s1_log->start_index() );
    CHK_EQ( snp_idx + 1, s1_log->next_slot() );
    CHK_FALSE( s1.fNet->isConfigChanging(s1.raftServer.get()) );
    CHK_EQ( num_rollbacks, s1.getTestSm()->getRollbackIdxs().size() );

    // S2 replicates the rest.
    for (size_t ii = 0; ii < 4; ++ii) {
        s2.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_EQ( s2.getTestMgr()->get_inmem_log_store()->next_slot(),
            s1_log->next_slot() );
    CHK_OK( s1.getTestSm()->isSame( *s2.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s2.getTestSm() ) );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

// An install request carrying a whole single-object logical snapshot, or only
// its first object if `done` is false.
static ptr<req_msg> make_install_snapshot_req(ulong term,
                                              int src,
                                              int dst,
                                              ulong snp_idx,
                                              ulong snp_term,
                                              const ptr<cluster_config>& conf,
                                              bool done = true) {
    ptr<snapshot> snp = cs_new<snapshot>( snp_idx, snp_term, conf, 0,
                                          snapshot::logical_object );
    ptr<buffer> data = buffer::alloc(sizeof(ulong) * 2);
    buffer_serializer bs(data);
    bs.put_u64(1);
    bs.put_u64(snp_idx);
    snapshot_sync_req sync_req(snp, 0, data, done);
    ptr<req_msg> req = cs_new<req_msg>( term,
                                        msg_type::install_snapshot_request,
                                        src,
                                        dst,
                                        snp_term,
                                        snp_idx,
                                        snp_idx );
    req->log_entries().push_back( cs_new<log_entry>
                                  ( term,
                                    sync_req.serialize(),
                                    log_val_type::snp_sync_req ) );
    return req;
}

// The newer request is: 0 - a newer leader's transfer, 1 - the same leader's
// transfer after a reconnect, 2 - a newer leader's transfer of a snapshot
// above the older one, 3 - a newer leader's heartbeat, which saves nothing,
// 4 - as 1, applied before the older request takes `lock_` back.
int snapshot_last_object_saved_during_pause_test(size_t variant) {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    ptr<LastObjectRaceSm> s3_sm = cs_new<LastObjectRaceSm>();
    CHK_Z( launch_servers( pkgs, nullptr, false, cb_default,
                           [&](RaftPkg* pp) {
                               if (pp->myId != 3) return;
                               pp->sm = s3_sm;
                               pp->ctx->state_machine_ = s3_sm;
                           } ) );
    CHK_Z( make_group( pkgs ) );
    s3_sm->server = s3.raftServer.get();

    for (RaftPkg* pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        if (pp->myId == 3) {
            param.snapshot_distance_ = 0;
        }
        pp->raftServer->update_params(param);
    }

    // S3's commit thread holds the commit of a new log, so the last object
    // of a snapshot waits for it with `lock_` released.
    ulong k = s1.raftServer->get_last_log_idx() + 1;
    s3_sm->blockIdx = k;
    CHK_TRUE( s1.raftServer->append_entries
                  ( { make_test_msg("block") } )->get_accepted() );
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec( {&s1, &s2}, COMMIT_TIMEOUT_SEC ) );
    s3_sm->commitStarted.wait_ms(LastObjectRaceSm::WAIT_LIMIT_MS);
    CHK_EQ( k, s3.raftServer->get_target_committed_log_idx() );

    // In variants 0 and 1 the older snapshot is above the newer one, so it is
    // not covered in either relock order. In variant 2 it is covered when the
    // newer one is applied first.
    bool newer_first = variant == 4;
    bool same_term = variant == 1 || newer_first;
    bool term_only = variant == 3;
    ulong cur = s3.raftServer->get_term();
    ulong t1 = cur + 1;
    ulong t2 = same_term ? t1 : cur + 2;
    int new_src = same_term ? 1 : 2;
    ulong old_idx = variant == 2 ? k + 10 : k + 20;
    ulong new_idx = variant == 2 ? k + 20 : k + 10;
    ulong applied_idx = term_only ? old_idx : new_idx;
    ptr<cluster_config> conf = s3.raftServer->get_config();
    ptr<req_msg> old_req =
        make_install_snapshot_req(t1, 1, 3, old_idx, cur, conf);
    ptr<req_msg> new_req = term_only
        ? cs_new<req_msg>( t2, msg_type::append_entries_request, 2, 3,
                           cur, k, k )
        : make_install_snapshot_req(t2, new_src, 3, new_idx, cur, conf);
    s3_sm->saved[old_idx];
    s3_sm->saved[new_idx];

    // The newer snapshot's last object is saved while the older one waits.
    // No check before the joins: the threads must not outlive the test.
    ptr<resp_msg> old_resp;
    ptr<resp_msg> new_resp;
    std::thread old_thread([&]() { old_resp = s3.fNet->gotMsg(old_req); });
    s3_sm->saved.at(old_idx).wait_ms(LastObjectRaceSm::WAIT_LIMIT_MS);
    std::thread new_thread([&]() {
        if (!newer_first) {
            new_resp = s3.fNet->gotMsg(new_req);
            return;
        }
        // The newer install runs in the handler of a first object, which
        // holds `lock_` until the newer snapshot is applied.
        ptr<req_msg> first_obj_req = make_install_snapshot_req
                                     ( t2, new_src, 3, new_idx, cur, conf, false );
        s3_sm->inFirstObjSave = [&]() { new_resp = s3.fNet->gotMsg(new_req); };
        s3.fNet->gotMsg(first_obj_req);
    });
    if (term_only) {
        new_thread.join();
    } else {
        s3_sm->saved.at(new_idx).wait_ms(LastObjectRaceSm::WAIT_LIMIT_MS);
    }
    s3_sm->releaseCommit.invoke();
    old_thread.join();
    if (new_thread.joinable()) new_thread.join();

    _msg("saves: %s, applies: %s\n",
         s3_sm->saves.c_str(), s3_sm->applies.c_str());
    CHK_EQ( term_only ? std::to_string(old_idx)
                      : std::to_string(old_idx) + ", " + std::to_string(new_idx),
            s3_sm->saves );
    CHK_EQ( "applied " + std::to_string(applied_idx), s3_sm->applies );
    CHK_Z( s3_sm->unpausedApplies );
    CHK_NONNULL( old_resp.get() );
    CHK_FALSE( old_resp->get_accepted() );
    CHK_EQ( t2, old_resp->get_term() );
    // The decline carries the next slot after the newer snapshot.
    if (newer_first) CHK_EQ( new_idx + 1, old_resp->get_next_idx() );
    CHK_NONNULL( new_resp.get() );
    if (!term_only) CHK_TRUE( new_resp->get_accepted() );
    CHK_EQ( t2, s3.raftServer->get_term() );
    CHK_EQ( applied_idx, s3.raftServer->get_last_snapshot_idx() );
    CHK_EQ( applied_idx, s3.raftServer->get_committed_log_idx() );
    CHK_FALSE( s3.raftServer->is_state_machine_execution_paused() );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int snapshot_install_keeps_commit_pause_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    s3.raftServer->pause_state_machine_execution(COMMIT_TIMEOUT_SEC * 1000);
    CHK_TRUE( s3.raftServer->is_state_machine_execution_paused() );

    // The install pauses and resumes commits on its own.
    ulong term = s3.raftServer->get_term();
    ulong snp_idx = s3.raftServer->get_committed_log_idx() + 10;
    ptr<req_msg> req = make_install_snapshot_req
                       ( term, 1, 3, snp_idx, term, s3.raftServer->get_config() );
    ptr<resp_msg> resp = s3.fNet->gotMsg(req);
    CHK_NONNULL( resp.get() );
    CHK_TRUE( resp->get_accepted() );
    CHK_EQ( snp_idx, s3.raftServer->get_last_snapshot_idx() );
    CHK_TRUE( s3.raftServer->is_state_machine_execution_paused() );

    s3.raftServer->resume_state_machine_execution();
    CHK_FALSE( s3.raftServer->is_state_machine_execution_paused() );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int install_snapshot_to_other_server_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // S3 refuses a whole snapshot addressed to server 5.
    ulong term = s3.raftServer->get_term();
    ulong commit_idx = s3.raftServer->get_committed_log_idx();
    ulong last_snp_idx = s3.raftServer->get_last_snapshot_idx();
    ulong snp_idx = commit_idx + 10;
    CHK_GT( snp_idx, last_snp_idx );
    ptr<cluster_config> conf = s3.raftServer->get_config();
    ptr<req_msg> req = make_install_snapshot_req( term, 1, 5, snp_idx, term, conf );
    ptr<resp_msg> resp = s3.fNet->gotMsg(req);
    CHK_NONNULL( resp.get() );
    CHK_FALSE( resp->get_accepted() );
    CHK_EQ( msg_type::install_snapshot_response, resp->get_type() );
    CHK_EQ( last_snp_idx, s3.raftServer->get_last_snapshot_idx() );
    CHK_EQ( commit_idx, s3.raftServer->get_committed_log_idx() );
    CHK_FALSE( s3.getTestMgr()->read_state()->is_receiving_snapshot() );

    // In a higher term too, and S3 keeps its term.
    req = make_install_snapshot_req( term + 1, 1, 5, snp_idx, term, conf );
    resp = s3.fNet->gotMsg(req);
    CHK_NONNULL( resp.get() );
    CHK_FALSE( resp->get_accepted() );
    CHK_EQ( term, resp->get_term() );
    CHK_EQ( term, s3.raftServer->get_term() );
    CHK_EQ( term, s3.getTestMgr()->read_state()->get_term() );
    CHK_EQ( last_snp_idx, s3.raftServer->get_last_snapshot_idx() );

    // The same snapshot addressed to S3 is installed.
    req = make_install_snapshot_req( term, 1, s3.myId, snp_idx, term, conf );
    resp = s3.fNet->gotMsg(req);
    CHK_NONNULL( resp.get() );
    CHK_TRUE( resp->get_accepted() );
    CHK_EQ( snp_idx, s3.raftServer->get_last_snapshot_idx() );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int snapshot_response_from_other_server_test(bool after_other_reply) {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // S1 has a background snapshot request to S3 in flight.
    ptr<snapshot> snp = cs_new<snapshot>( s1.raftServer->get_committed_log_idx(),
                                          s1.raftServer->get_term(),
                                          s1.raftServer->get_config() );
    s1.fNet->setPeerSnapshotInSync(s1.raftServer.get(), s3.myId, snp);
    s1.fNet->beginPeerSnapshotAsyncRequest(s1.raftServer.get(), s3.myId);
    CHK_TRUE( s1.fNet->getPeerAsyncSnapshotRequestInProgress(
                  s1.raftServer.get(), s3.myId) );

    // Server 5 answers it at S3's endpoint. S1 drops the answer and ends
    // the request. With `after_other_reply`, server 5 first answers an
    // earlier request on the same client, so the snapshot answer comes
    // through a closed client.
    uint64_t client_id = s1.fNet->findClient(s3_addr)->get_id();
    std::vector<msg_type> types;
    if (after_other_reply) types.push_back(msg_type::append_entries_response);
    types.push_back(msg_type::install_snapshot_response);
    for (msg_type type: types) {
        ptr<resp_msg> resp = cs_new<resp_msg>( s1.raftServer->get_term(),
                                               type,
                                               5,
                                               s1.myId,
                                               0 );
        resp->set_peer( s1.fNet->getPeer(s1.raftServer.get(), s3.myId) );
        resp->set_rpc_client_id(client_id);
        s1.fNet->handlePeerResp(s1.raftServer.get(), resp);
    }
    CHK_FALSE( s1.fNet->getPeerAsyncSnapshotRequestInProgress(
                   s1.raftServer.get(), s3.myId) );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int queued_snapshot_request_at_other_server_reply_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        raft_params param = entry->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.use_bg_thread_for_snapshot_io_ = true;
        entry->raftServer->update_params(param);
    }

    // S3 lags behind while S1 creates a snapshot and compacts its log.
    for (size_t ii = 0; ii < 10; ++ii) {
        ptr<raft_result> ret = s1.raftServer->append_entries(
            { make_test_msg("test" + std::to_string(ii)) } );
        CHK_TRUE( ret->get_accepted() );
        s1.fNet->execReqResp(s2_addr);
        s1.fNet->execReqResp(s2_addr);
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }
    s1.fNet->makeReqFailAll(s3_addr);
    ulong s3_next_idx = s3.getTestMgr()->get_inmem_log_store()->next_slot();
    CHK_GT( s1.getTestMgr()->get_inmem_log_store()->start_index(),
            s3_next_idx );
    ptr<snapshot> snp = s1.getTestSm()->last_snapshot();
    CHK_NONNULL( snp.get() );

    // S1 connects again, and its append to S3 waits for an answer.
    raft_server* r1 = s1.raftServer.get();
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_TRUE( s1.fNet->isPeerBusy(r1, s3.myId) );

    // Meanwhile S1 queues a snapshot read for S3, which the background
    // thread cannot send while the peer is busy.
    s1.fNet->setPeerNextLogIdx(r1, s3.myId, s3_next_idx);
    CHK_NULL( s1.fNet->createAppendEntriesReq(r1, s3.myId).get() );
    CHK_TRUE( snapshot_io_mgr::instance().has_pending_request(r1, s3.myId) );

    // Server 5 answers the append at S3's endpoint, and the next heartbeat
    // connects again.
    uint64_t client_id = s1.fNet->findClient(s3_addr)->get_id();
    ptr<resp_msg> resp = cs_new<resp_msg>( s1.raftServer->get_term(),
                                           msg_type::append_entries_response,
                                           5,
                                           s1.myId,
                                           0 );
    resp->set_peer( s1.fNet->getPeer(r1, s3.myId) );
    resp->set_rpc_client_id(client_id);
    s1.fNet->handlePeerResp(r1, resp);
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_NEQ( client_id, s1.fNet->findClient(s3_addr)->get_id() );

    // The transfer completes, and every snapshot request on the wire is
    // in progress.
    auto wait_for_snapshot_io = [&]() {
        for (size_t ii = 0; ii < 1000; ++ii) {
            if (!snapshot_io_mgr::instance().has_pending_request(r1, s3.myId)) {
                return true;
            }
            TestSuite::sleep_ms(10);
        }
        return false;
    };
    for (size_t steps = 0; !s3.getTestSm()->getNumSnapshotApplies(); ++steps) {
        CHK_SM( steps, 100 );
        CHK_TRUE( wait_for_snapshot_io() );
        ptr<req_msg> req = s1.fNet->getFirstPendingReq(s3_addr);
        if (!req) {
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
            continue;
        }
        if (req->get_type() == msg_type::install_snapshot_request) {
            CHK_TRUE( s1.fNet->getPeerAsyncSnapshotRequestInProgress(
                          r1, s3.myId) );
        }
        CHK_TRUE( s1.fNet->delieverReqTo(s3_addr) );
        CHK_TRUE( s1.fNet->handleRespFrom(s3_addr) );
    }
    CHK_EQ( snp->get_last_log_idx(),
            s3.getTestSm()->last_snapshot()->get_last_log_idx() );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int deny_snapshot_from_invalid_leader_test(bool rejoin) {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    size_t num_rejections = 0;
    auto callback = [&](cb_func::Type type, cb_func::Param* param) {
        if ( type == cb_func::Type::RejectedCommittedLogRollback &&
             param->myId == 2 ) {
            num_rejections++;
        }
        return cb_default(type, param);
    };

    raft_params custom_params;
    custom_params.election_timeout_lower_bound_ = 0;
    custom_params.election_timeout_upper_bound_ = 1000;
    custom_params.heart_beat_interval_ = 500;
    custom_params.snapshot_distance_ = 100;
    CHK_Z( launch_servers( pkgs, &custom_params, false, callback ) );
    CHK_Z( make_group( pkgs ) );

    // Only S2's election timeouts are subject to the elapsed time check.
    const int S2_ELECTION_TIMEOUT_LOWER_MS = 200;
    const int SLEEP_PAST_TIMEOUT_MS = 250;
    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        if (pp->raftServer->get_id() == 2) {
            param.election_timeout_lower_bound_ = S2_ELECTION_TIMEOUT_LOWER_MS;
            param.election_timeout_upper_bound_ = S2_ELECTION_TIMEOUT_LOWER_MS * 2;
        }
        if (pp->raftServer->get_id() == 3) {
            param.reserved_log_items_ = 0;
        }
        pp->raftServer->update_params(param);
    }

    // S1 commits logs with S2 only, S3 keeps the group's config logs.
    uint64_t s3_last_idx = s3.raftServer->get_last_log_idx();
    for (size_t ii = 0; ii < 5; ++ii) {
        ptr<raft_result> ret = s1.raftServer->append_entries
            ( { make_test_msg("test" + std::to_string(ii)) } );
        CHK_TRUE( ret->get_accepted() );
    }
    uint64_t s1_last_idx = s1.raftServer->get_last_log_idx();
    for (size_t ii = 0;
         ii < 10 && s2.raftServer->get_committed_log_idx() < s1_last_idx;
         ++ii) {
        s1.fNet->execReqResp( s2_addr );
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }
    s1.fNet->makeReqFailAll( s3_addr );
    uint64_t s2_commit_idx = s2.raftServer->get_committed_log_idx();
    CHK_EQ( s3_last_idx + 5, s2_commit_idx );
    CHK_EQ( s3_last_idx, s3.raftServer->get_last_log_idx() );

    // S1 goes away, and S3 wins a new term alone, as in a force recovery.
    s1.fNet->goesOffline();
    {
        raft_params param = s3.raftServer->get_current_params();
        param.custom_commit_quorum_size_ = 1;
        param.custom_election_quorum_size_ = 1;
        s3.raftServer->update_params(param);
    }
    s3.fTimer->invoke( timer_task_type::election_timer );
    CHK_TRUE( s3.raftServer->is_leader() );

    // S3's first append would roll back S2's committed logs: S2 refuses it.
    s3.fTimer->invoke( timer_task_type::heartbeat_timer );
    s3.fNet->makeReqFailAll( s1_addr );
    s3.fNet->execReqResp( s2_addr );
    CHK_EQ( 1, num_rejections );
    CHK_EQ( s2_commit_idx, s2.raftServer->get_committed_log_idx() );

    // S2 does not take S3 as a live leader: it grants a pre-vote of S1.
    ptr<req_msg> prevote_req = cs_new<req_msg>( s2.raftServer->get_term(),
                                                msg_type::pre_vote_request,
                                                1,
                                                2,
                                                s1.raftServer->get_last_log_term(),
                                                s1_last_idx,
                                                s2_commit_idx );
    CHK_TRUE( s2.fNet->gotMsg( prevote_req )->get_accepted() );

    // S3 commits logs alone and compacts its log past what S2 needs, so its
    // next request to S2 is a snapshot above S2's commit index.
    for (size_t ii = 0; ii < 10; ++ii) {
        ptr<raft_result> ret = s3.raftServer->append_entries
            ( { make_test_msg("invalid" + std::to_string(ii)) } );
        CHK_TRUE( ret->get_accepted() );
    }
    CHK_Z( wait_for_sm_exec({&s3}, COMMIT_TIMEOUT_SEC) );
    // S2 denies the empty append that S3 sent for the first of them.
    s3.fNet->execReqResp( s2_addr );
    CHK_Z( s3.fNet->getNumPendingReqs(s2_addr) );
    uint64_t snp_idx = s3.raftServer->create_snapshot();
    CHK_GT( snp_idx, s2_commit_idx );
    CHK_EQ( snp_idx + 1, s3.getTestMgr()->get_inmem_log_store()->start_index() );

    if (rejoin) {
        // S3 removes S2 alone. S2 denies the leave request and the appends of
        // the new config, so S3 force removes it after `leave_limit_`
        // heartbeats.
        CHK_TRUE( s3.raftServer->remove_srv(2)->get_accepted() );
        for (size_t ii = 0; ii < 10 && s3.fNet->getNumPendingReqs(s2_addr); ++ii) {
            s3.fNet->execReqResp( s2_addr );
        }
        s3.fNet->makeReqFailAll( s1_addr );
        CHK_Z( wait_for_sm_exec({&s3}, COMMIT_TIMEOUT_SEC) );
        for (size_t ii = 0; ii < 20 && s3.raftServer->get_srv_config(2); ++ii) {
            s3.fTimer->invoke( timer_task_type::heartbeat_timer );
            s3.fNet->makeReqFailAll( s1_addr );
            s3.fNet->execReqResp( s2_addr );
            CHK_Z( wait_for_sm_exec({&s3}, COMMIT_TIMEOUT_SEC) );
        }
        CHK_NULL( s3.raftServer->get_srv_config(2).get() );
        TestSuite::sleep_ms( raft_server::get_raft_limits().leave_limit_ *
                             custom_params.heart_beat_interval_ + 100 );
        for (size_t ii = 0; ii < 10 && s3.raftServer->get_peer_info(2).id_ == 2; ++ii) {
            s3.fTimer->invoke( timer_task_type::heartbeat_timer );
            s3.fNet->makeReqFailAll( s1_addr );
            s3.fNet->execReqResp( s2_addr );
        }
        CHK_EQ( -1, s3.raftServer->get_peer_info(2).id_ );

        // S3 adds S2 back: S2 refuses the join of the rejected term.
        CHK_TRUE( s3.raftServer->add_srv( *(s2.getTestMgr()->get_srv_config()) )
                      ->get_accepted() );
        CHK_EQ( msg_type::join_cluster_request,
                s3.fNet->getFirstPendingReq(s2_addr)->get_type() );
        s3.fNet->execReqResp( s2_addr );
        CHK_FALSE( s2.raftServer->is_catching_up() );
        CHK_NONNULL( s2.raftServer->get_config()->get_server(2).get() );
        CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
        CHK_EQ( s2_commit_idx, s2.raftServer->get_committed_log_idx() );
        CHK_Z( s3.fNet->getNumPendingReqs(s2_addr) );
    } else {
        s3.fTimer->invoke( timer_task_type::heartbeat_timer );
        s3.fNet->makeReqFailAll( s1_addr );

        // S2 has not heard from a valid leader for longer than its election timeout.
        TestSuite::sleep_ms(SLEEP_PAST_TIMEOUT_MS);

        CHK_GT( s3.fNet->getNumPendingReqs(s2_addr), 0 );
        CHK_EQ( msg_type::install_snapshot_request,
                s3.fNet->getFirstPendingReq(s2_addr)->get_type() );

        const size_t MAX_ROUNDS = 50;
        size_t num_snp_reqs = 0;
        for ( size_t ii = 0;
              ii < MAX_ROUNDS && s3.fNet->getNumPendingReqs(s2_addr);
              ++ii ) {
            if ( s3.fNet->getFirstPendingReq(s2_addr)->get_type() ==
                     msg_type::install_snapshot_request ) {
                num_snp_reqs++;
            }
            s3.fNet->execReqResp( s2_addr );
        }

        // S2 keeps its committed logs.
        CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
        CHK_EQ( s2_commit_idx, s2.raftServer->get_committed_log_idx() );
        CHK_FALSE( s2.raftServer->is_receiving_snapshot() );

        // S3 does not resend the snapshot, and has nothing more to send now.
        CHK_EQ( 1, num_snp_reqs );
        CHK_Z( s3.fNet->getNumPendingReqs(s2_addr) );

        // The denied requests did not restart S2's election timer: it starts a pre-vote.
        s2.fTimer->invoke( timer_task_type::election_timer );
        CHK_GT( s2.fNet->getNumPendingReqs(s3_addr), 0 );
        CHK_EQ( msg_type::pre_vote_request,
                s2.fNet->getFirstPendingReq(s3_addr)->get_type() );
    }

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int append_rejection_unmarked_ahead_next_index_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );
    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 100;
        pp->raftServer->update_params(param);
    }
    CHK_Z( append_and_replicate(s1, pkgs, 0, 3) );

    ulong prev_next_log = 2;
    s1.fNet->setPeerNextLogIdx(s1.raftServer.get(), 3, prev_next_log);
    s1.fNet->setPeerNextLogIdxFloor(s1.raftServer.get(), 3, 0);
    CHK_EQ( 0, s1.fNet->getPeerBackwardLogProbeCount(
                 s1.raftServer.get(), 3) );

    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    CHK_TRUE( s1.fNet->delieverReqTo("S3") );
    ptr<resp_msg> denial = cs_new<resp_msg>(
        s1.raftServer->get_term(),
        msg_type::append_entries_response,
        3,
        1,
        s1.raftServer->get_last_log_idx() + 10,
        false );
    CHK_TRUE( s1.fNet->replaceLastPendingResp("S3", denial) );
    CHK_TRUE( s1.fNet->handleRespFrom("S3") );

    CHK_EQ( prev_next_log - 1,
            s1.fNet->getPeerNextLogIdx(s1.raftServer.get(), 3) );
    CHK_EQ( 0, s1.fNet->getPeerNextLogIdxFloor(s1.raftServer.get(), 3) );
    CHK_EQ( 1, s1.fNet->getPeerBackwardLogProbeCount(
                 s1.raftServer.get(), 3) );

    s1.fNet->makeReqFailAll("S2");
    s1.fNet->makeReqFailAll("S3");

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int append_rejection_backward_probe_throttle_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );
    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 100;
        param.max_append_size_ = 10;
        pp->raftServer->update_params(param);
    }
    CHK_Z( append_and_replicate(s1, pkgs, 0, 20) );
    CHK_NULL( s1.fNet->getLastSnapshot(s1.raftServer.get()).get() );

    ulong s3_next_log = 15;
    s1.fNet->setPeerNextLogIdx(s1.raftServer.get(), 3, s3_next_log);
    s1.fNet->setPeerNextLogIdxFloor(s1.raftServer.get(), 3, 0);
    CHK_EQ( 0, s1.fNet->getPeerBackwardLogProbeCount(
                 s1.raftServer.get(), 2) );
    CHK_EQ( 0, s1.fNet->getPeerBackwardLogProbeCount(
                 s1.raftServer.get(), 3) );

    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    for (int32 ii = 1; ii <= 5; ++ii) {
        ptr<req_msg> req = s1.fNet->getFirstPendingReq("S3");
        CHK_NONNULL( req.get() );
        CHK_EQ( (int)msg_type::append_entries_request, (int)req->get_type() );
        CHK_GT( req->log_entries().size(), 1 );

        CHK_TRUE( s1.fNet->delieverReqTo("S3") );
        ptr<resp_msg> denial = cs_new<resp_msg>(
            s1.raftServer->get_term(),
            msg_type::append_entries_response,
            3,
            1,
            s1.raftServer->get_last_log_idx() + 10,
            false );
        CHK_TRUE( s1.fNet->replaceLastPendingResp("S3", denial) );
        CHK_TRUE( s1.fNet->handleRespFrom("S3") );

        --s3_next_log;
        CHK_EQ( s3_next_log,
                s1.fNet->getPeerNextLogIdx(s1.raftServer.get(), 3) );
        CHK_EQ( ii, s1.fNet->getPeerBackwardLogProbeCount(
                     s1.raftServer.get(), 3) );
        CHK_EQ( 0, s1.fNet->getPeerBackwardLogProbeCount(
                     s1.raftServer.get(), 2) );
    }

    ptr<req_msg> throttled_req = s1.fNet->getFirstPendingReq("S3");
    CHK_NONNULL( throttled_req.get() );
    CHK_EQ( (int)msg_type::append_entries_request,
            (int)throttled_req->get_type() );
    CHK_EQ( 1, throttled_req->log_entries().size() );
    CHK_EQ( 5, s1.fNet->getPeerBackwardLogProbeCount(
                 s1.raftServer.get(), 3) );
    CHK_EQ( 10, s1.raftServer->get_current_params().max_append_size_ );

    for (int ii = 0; ii < 10 && s1.fNet->getNumPendingReqs("S2"); ++ii) {
        CHK_TRUE( s1.fNet->execReqResp("S2") );
    }
    s1.fNet->setPeerNextLogIdx(s1.raftServer.get(), 2, 10);
    s1.fNet->setPeerNextLogIdxFloor(s1.raftServer.get(), 2, 0);
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    CHK_EQ( 1, s1.fNet->getNumPendingReqs("S3") );
    ptr<req_msg> s2_req = s1.fNet->getFirstPendingReq("S2");
    CHK_NONNULL( s2_req.get() );
    CHK_EQ( (int)msg_type::append_entries_request, (int)s2_req->get_type() );
    CHK_GT( s2_req->log_entries().size(), 1 );
    CHK_EQ( 0, s1.fNet->getPeerBackwardLogProbeCount(
                 s1.raftServer.get(), 2) );

    CHK_TRUE( s1.fNet->delieverReqTo("S3") );
    CHK_TRUE( s1.fNet->handleRespFrom("S3") );
    CHK_EQ( 0, s1.fNet->getPeerBackwardLogProbeCount(
                 s1.raftServer.get(), 3) );

    for (int ii = 0; ii < 10 && s1.fNet->getNumPendingReqs("S3"); ++ii) {
        CHK_TRUE( s1.fNet->execReqResp("S3") );
    }
    s1.fNet->setPeerNextLogIdx(s1.raftServer.get(), 3, 10);
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    ptr<req_msg> unthrottled_req = s1.fNet->getFirstPendingReq("S3");
    CHK_NONNULL( unthrottled_req.get() );
    CHK_EQ( (int)msg_type::append_entries_request,
            (int)unthrottled_req->get_type() );
    CHK_GT( unthrottled_req->log_entries().size(), 1 );

    s1.fNet->makeReqFailAll("S2");
    s1.fNet->makeReqFailAll("S3");

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int append_rejection_backward_probe_throttle_disabled_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );
    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 100;
        param.max_append_size_ = 10;
        param.with_append_entries_backward_probe_throttle_threshold(0);
        pp->raftServer->update_params(param);
    }
    CHK_Z( append_and_replicate(s1, pkgs, 0, 20) );

    ulong s3_next_log = 15;
    s1.fNet->setPeerNextLogIdx(s1.raftServer.get(), 3, s3_next_log);
    s1.fNet->setPeerNextLogIdxFloor(s1.raftServer.get(), 3, 0);
    CHK_EQ( 0, s1.fNet->getPeerBackwardLogProbeCount(
                 s1.raftServer.get(), 3) );
    CHK_EQ( 0, s1.raftServer->get_current_params()
                 .append_entries_backward_probe_throttle_threshold_ );

    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    for (int32 ii = 1; ii <= 5; ++ii) {
        ptr<req_msg> req = s1.fNet->getFirstPendingReq("S3");
        CHK_NONNULL( req.get() );
        CHK_EQ( (int)msg_type::append_entries_request, (int)req->get_type() );
        CHK_GT( req->log_entries().size(), 1 );

        CHK_TRUE( s1.fNet->delieverReqTo("S3") );
        ptr<resp_msg> denial = cs_new<resp_msg>(
            s1.raftServer->get_term(),
            msg_type::append_entries_response,
            3,
            1,
            s1.raftServer->get_last_log_idx() + 10,
            false );
        CHK_TRUE( s1.fNet->replaceLastPendingResp("S3", denial) );
        CHK_TRUE( s1.fNet->handleRespFrom("S3") );

        --s3_next_log;
        CHK_EQ( s3_next_log,
                s1.fNet->getPeerNextLogIdx(s1.raftServer.get(), 3) );
        CHK_EQ( ii, s1.fNet->getPeerBackwardLogProbeCount(
                     s1.raftServer.get(), 3) );
    }

    ptr<req_msg> unthrottled_req = s1.fNet->getFirstPendingReq("S3");
    CHK_NONNULL( unthrottled_req.get() );
    CHK_EQ( (int)msg_type::append_entries_request,
            (int)unthrottled_req->get_type() );
    CHK_GT( unthrottled_req->log_entries().size(), 1 );
    CHK_EQ( 5, s1.fNet->getPeerBackwardLogProbeCount(
                 s1.raftServer.get(), 3) );
    CHK_EQ( 10, s1.raftServer->get_current_params().max_append_size_ );

    s1.fNet->makeReqFailAll("S2");
    s1.fNet->makeReqFailAll("S3");

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int append_rejection_stale_term_probe_reset_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );
    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 100;
        pp->raftServer->update_params(param);
    }
    CHK_Z( append_and_replicate(s1, pkgs, 0, 3) );
    CHK_GT( s1.raftServer->get_term(), 0 );

    s1.fNet->setPeerNextLogIdx(s1.raftServer.get(), 3, 2);
    s1.fNet->setPeerNextLogIdxFloor(s1.raftServer.get(), 3, 0);
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    CHK_TRUE( s1.fNet->delieverReqTo("S3") );
    ptr<resp_msg> current_term_denial = cs_new<resp_msg>(
        s1.raftServer->get_term(),
        msg_type::append_entries_response,
        3,
        1,
        s1.raftServer->get_last_log_idx() + 10,
        false );
    CHK_TRUE( s1.fNet->replaceLastPendingResp("S3", current_term_denial) );
    CHK_TRUE( s1.fNet->handleRespFrom("S3") );
    CHK_EQ( 1, s1.fNet->getPeerNextLogIdx(s1.raftServer.get(), 3) );
    CHK_EQ( 1, s1.fNet->getPeerBackwardLogProbeCount(
                 s1.raftServer.get(), 3) );

    CHK_TRUE( s1.fNet->delieverReqTo("S3") );
    ptr<resp_msg> stale_term_denial = cs_new<resp_msg>(
        s1.raftServer->get_term() - 1,
        msg_type::append_entries_response,
        3,
        1,
        s1.raftServer->get_last_log_idx() + 10,
        false );
    CHK_TRUE( s1.fNet->replaceLastPendingResp("S3", stale_term_denial) );
    CHK_TRUE( s1.fNet->handleRespFrom("S3") );
    CHK_EQ( 0, s1.fNet->getPeerBackwardLogProbeCount(
                 s1.raftServer.get(), 3) );

    s1.fNet->makeReqFailAll("S2");
    s1.fNet->makeReqFailAll("S3");

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int append_rejection_invalid_compacted_boundary_marker_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );
    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 100;
        pp->raftServer->update_params(param);
    }
    CHK_Z( append_and_replicate(s1, pkgs, 0, 3) );

    ulong prev_next_log = 2;
    ulong floor = 0;
    ulong matched_before = 1;
    s1.fNet->setPeerBackwardLogProbeCount(s1.raftServer.get(), 3, 1);
    s1.fNet->setPeerNextLogIdx(s1.raftServer.get(), 3, prev_next_log);
    s1.fNet->setPeerNextLogIdxFloor(s1.raftServer.get(), 3, floor);
    s1.fNet->setPeerMatchedIdx(s1.raftServer.get(), 3, matched_before);

    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    CHK_TRUE( s1.fNet->delieverReqTo("S3") );
    ptr<resp_msg> denial = cs_new<resp_msg>(
        s1.raftServer->get_term(),
        msg_type::append_entries_response,
        3,
        1,
        s1.raftServer->get_last_log_idx() + 10,
        false );
    denial->set_ctx(make_resp_appendix_ctx(3));
    CHK_TRUE( s1.fNet->replaceLastPendingResp("S3", denial) );
    CHK_TRUE( s1.fNet->handleRespFrom("S3") );

    CHK_EQ( prev_next_log,
            s1.fNet->getPeerNextLogIdx(s1.raftServer.get(), 3) );
    CHK_EQ( floor,
            s1.fNet->getPeerNextLogIdxFloor(s1.raftServer.get(), 3) );
    CHK_EQ( matched_before,
            s1.fNet->getPeerMatchedIdx(s1.raftServer.get(), 3) );
    CHK_EQ( 0, s1.fNet->getPeerBackwardLogProbeCount(
                 s1.raftServer.get(), 3) );

    s1.fNet->makeReqFailAll("S2");
    s1.fNet->makeReqFailAll("S3");

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int append_rejection_stale_compacted_boundary_marker_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );
    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 100;
        pp->raftServer->update_params(param);
    }
    CHK_Z( append_and_replicate(s1, pkgs, 0, 3) );

    ulong confirmed_idx = 3;
    ulong prev_next_log = confirmed_idx + 2;
    ulong floor = 0;
    s1.fNet->setPeerBackwardLogProbeCount(s1.raftServer.get(), 3, 1);
    s1.fNet->setPeerNextLogIdx(s1.raftServer.get(), 3, prev_next_log);
    s1.fNet->setPeerNextLogIdxFloor(s1.raftServer.get(), 3, floor);
    s1.fNet->setPeerMatchedIdx(s1.raftServer.get(), 3, confirmed_idx);
    s1.fNet->setPeerLastAcceptedLogIdx(
        s1.raftServer.get(), 3, confirmed_idx);

    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    CHK_TRUE( s1.fNet->delieverReqTo("S3") );
    ptr<resp_msg> denial = cs_new<resp_msg>(
        s1.raftServer->get_term(),
        msg_type::append_entries_response,
        3,
        1,
        confirmed_idx,
        false );
    denial->set_ctx(make_resp_appendix_ctx(3));
    CHK_TRUE( s1.fNet->replaceLastPendingResp("S3", denial) );
    CHK_TRUE( s1.fNet->handleRespFrom("S3") );

    CHK_EQ( prev_next_log,
            s1.fNet->getPeerNextLogIdx(s1.raftServer.get(), 3) );
    CHK_EQ( floor,
            s1.fNet->getPeerNextLogIdxFloor(s1.raftServer.get(), 3) );
    CHK_EQ( confirmed_idx,
            s1.fNet->getPeerMatchedIdx(s1.raftServer.get(), 3) );
    CHK_EQ( confirmed_idx,
            s1.fNet->getPeerLastAcceptedLogIdx(s1.raftServer.get(), 3) );
    CHK_EQ( 0, s1.fNet->getPeerBackwardLogProbeCount(
                 s1.raftServer.get(), 3) );

    s1.fNet->makeReqFailAll("S2");
    s1.fNet->makeReqFailAll("S3");

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int append_rejection_do_not_rewind_ahead_next_index_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );
    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 100;
        pp->raftServer->update_params(param);
    }
    CHK_Z( append_and_replicate(s1, pkgs, 0, 3) );

    ulong prev_next_log = 2;
    ulong floor = 0;
    s1.fNet->setPeerNextLogIdx(s1.raftServer.get(), 3, prev_next_log);
    s1.fNet->setPeerNextLogIdxFloor(s1.raftServer.get(), 3, floor);
    CHK_EQ( 0, s1.fNet->getPeerBackwardLogProbeCount(
                 s1.raftServer.get(), 3) );

    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    CHK_TRUE( s1.fNet->delieverReqTo("S3") );
    s1.fNet->setPeerBackwardLogProbeCount(s1.raftServer.get(), 3, 5);
    CHK_EQ( 5, s1.fNet->getPeerBackwardLogProbeCount(
                 s1.raftServer.get(), 3) );
    ptr<resp_msg> denial = cs_new<resp_msg>(
        s1.raftServer->get_term(),
        msg_type::append_entries_response,
        3,
        1,
        s1.raftServer->get_last_log_idx() + 10,
        false );
    denial->set_ctx(make_resp_appendix_ctx(1));
    CHK_TRUE( s1.fNet->replaceLastPendingResp("S3", denial) );
    CHK_TRUE( s1.fNet->handleRespFrom("S3") );

    CHK_EQ( prev_next_log,
            s1.fNet->getPeerNextLogIdx(s1.raftServer.get(), 3) );
    CHK_EQ( floor,
            s1.fNet->getPeerNextLogIdxFloor(s1.raftServer.get(), 3) );
    CHK_EQ( 0, s1.fNet->getPeerBackwardLogProbeCount(
                 s1.raftServer.get(), 3) );

    ptr<req_msg> next_req = s1.fNet->getFirstPendingReq("S3");
    CHK_NONNULL( next_req.get() );
    CHK_EQ( (int)msg_type::append_entries_request, (int)next_req->get_type() );
    CHK_GT( next_req->log_entries().size(), 1 );

    s1.fNet->makeReqFailAll("S2");
    s1.fNet->makeReqFailAll("S3");

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int append_rejection_unknown_extra_order_probe_reset_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );
    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 100;
        param.max_append_size_ = 10;
        pp->raftServer->update_params(param);
    }
    CHK_Z( append_and_replicate(s1, pkgs, 0, 3) );

    ulong prev_next_log = 2;
    s1.fNet->setPeerNextLogIdx(s1.raftServer.get(), 3, prev_next_log);
    s1.fNet->setPeerNextLogIdxFloor(s1.raftServer.get(), 3, 0);

    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    CHK_TRUE( s1.fNet->delieverReqTo("S3") );
    s1.fNet->setPeerBackwardLogProbeCount(s1.raftServer.get(), 3, 5);
    ptr<resp_msg> denial = cs_new<resp_msg>(
        s1.raftServer->get_term(),
        msg_type::append_entries_response,
        3,
        1,
        s1.raftServer->get_last_log_idx() + 10,
        false );
    denial->set_ctx(make_resp_appendix_ctx(255));
    CHK_TRUE( s1.fNet->replaceLastPendingResp("S3", denial) );
    CHK_TRUE( s1.fNet->handleRespFrom("S3") );

    CHK_EQ( prev_next_log - 1,
            s1.fNet->getPeerNextLogIdx(s1.raftServer.get(), 3) );
    CHK_EQ( 0, s1.fNet->getPeerBackwardLogProbeCount(
                 s1.raftServer.get(), 3) );

    ptr<req_msg> next_req = s1.fNet->getFirstPendingReq("S3");
    CHK_NONNULL( next_req.get() );
    CHK_EQ( (int)msg_type::append_entries_request, (int)next_req->get_type() );
    CHK_GT( next_req->log_entries().size(), 1 );

    s1.fNet->makeReqFailAll("S2");
    s1.fNet->makeReqFailAll("S3");

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int append_rejection_short_appendix_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );
    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 100;
        param.max_append_size_ = 10;
        pp->raftServer->update_params(param);
    }
    CHK_Z( append_and_replicate(s1, pkgs, 0, 3) );

    ulong prev_next_log = 2;
    s1.fNet->setPeerNextLogIdx(s1.raftServer.get(), 3, prev_next_log);
    s1.fNet->setPeerNextLogIdxFloor(s1.raftServer.get(), 3, 0);

    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    CHK_TRUE( s1.fNet->delieverReqTo("S3") );
    s1.fNet->setPeerBackwardLogProbeCount(s1.raftServer.get(), 3, 5);
    ptr<resp_msg> denial = cs_new<resp_msg>(
        s1.raftServer->get_term(),
        msg_type::append_entries_response,
        3,
        1,
        s1.raftServer->get_last_log_idx() + 10,
        false );
    // Only the version byte, no order byte.
    ptr<buffer> ctx = buffer::alloc(1);
    buffer_serializer bs(*ctx);
    bs.put_u8(0);
    denial->set_ctx(ctx);
    CHK_TRUE( s1.fNet->replaceLastPendingResp("S3", denial) );
    CHK_TRUE( s1.fNet->handleRespFrom("S3") );

    // Handled as a rejection without an appendix.
    CHK_EQ( prev_next_log - 1,
            s1.fNet->getPeerNextLogIdx(s1.raftServer.get(), 3) );
    CHK_EQ( 6, s1.fNet->getPeerBackwardLogProbeCount(
                 s1.raftServer.get(), 3) );

    ptr<req_msg> next_req = s1.fNet->getFirstPendingReq("S3");
    CHK_NONNULL( next_req.get() );
    CHK_EQ( (int)msg_type::append_entries_request, (int)next_req->get_type() );

    s1.fNet->makeReqFailAll("S2");
    s1.fNet->makeReqFailAll("S3");

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

// Regression test for stale-RPC-after-snapshot backward probing bug.
//
// Production scenario: after snapshot sync completes, a force-reconnect
// resets next_log_idx to 0. The stale install_snapshot_response arrives
// and correctly sets next_log_idx = S+1. Then a stale append_entries
// denial arrives with NextIndex = S+1 (== next_log_idx). The strict `>`
// in the fast-move check fails, and the decrement path walks backward
// through the entire log (~15 minutes in production).
//
// This test verifies that next_log_idx_floor_, set during snapshot
// completion, prevents the backward spiral.
int snapshot_rewind_floor_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 5;
        pp->raftServer->update_params(param);
    }

    // Append 5 entries, replicate to S2 only (S3 lags behind).
    for (size_t ii = 0; ii < 5; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        exec_args.setMsg(msg);
        exec_args.eaExecuter.invoke();
        TestSuite::sleep_ms(EXECUTOR_WAIT_MS);
        CHK_NULL( exec_args.getMsg().get() );

        s1.fNet->execReqResp("S2");
        s1.fNet->execReqResp("S2");
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }

    // S3 is lagging behind. Make requests to S3 fail to force snapshot path.
    s1.fNet->makeReqFail("S3");

    // Trigger heartbeat to S3 — initiates snapshot transmission.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->execReqResp();

    // Send the entire snapshot.
    do {
        s1.fNet->execReqResp();
    } while (s3.raftServer->is_receiving_snapshot());

    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // All servers should be in sync.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    // --- Verify floor was set after snapshot sync ---
    ulong floor = s1.fNet->getPeerNextLogIdxFloor(s1.raftServer.get(), 3);
    ulong next_idx = s1.fNet->getPeerNextLogIdx(s1.raftServer.get(), 3);
    CHK_GT( floor, 0 );
    CHK_SMEQ( floor, next_idx );

    // Record the snapshot boundary.
    ulong snapshot_floor = floor;
    ulong current_term = s1.raftServer->get_term();

    // --- Phase 1: Test decrement-path clamping (exact production scenario) ---
    // Set up the post-race state: next_log_idx == floor == snapshot boundary.
    // A denial with NextIndex == next_log_idx makes the strict `>` check fail,
    // falling to the decrement path. The floor must prevent the decrement.
    s1.fNet->setPeerNextLogIdx(s1.raftServer.get(), 3, snapshot_floor);
    s1.fNet->setPeerMatchedIdx(s1.raftServer.get(), 3, 0);
    s1.fNet->setPeerNextLogIdxFloor(s1.raftServer.get(), 3, snapshot_floor);
    s1.fNet->setPeerBackwardLogProbeCount(s1.raftServer.get(), 3, 1);

    // Trigger heartbeat → creates append_entries request to S3.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    // Deliver request to S3, getting a real response into the pending queue.
    s1.fNet->delieverReqTo("S3");
    // Replace the real (accepted) response with a crafted denial.
    // NextIndex = snapshot_floor: same as next_log_idx, so `>` fails.
    {
        ptr<resp_msg> denial = cs_new<resp_msg>(
            current_term,
            msg_type::append_entries_response,
            3,   // src = S3
            1,   // dst = S1
            snapshot_floor,  // next_idx == next_log_idx
            false);          // accepted = false
        s1.fNet->replaceLastPendingResp("S3", denial);
    }
    // Deliver the crafted denial to S1's response handler.
    s1.fNet->handleRespFrom("S3");

    // Verify: next_log_idx must NOT have decremented below the floor.
    ulong after_phase1 =
        s1.fNet->getPeerNextLogIdx(s1.raftServer.get(), 3);
    CHK_GTEQ( after_phase1, snapshot_floor );
    CHK_EQ( 0, s1.fNet->getPeerBackwardLogProbeCount(
                 s1.raftServer.get(), 3) );

    // --- Phase 2: Test fast-move clamping ---
    // Set next_log_idx above the floor. A denial with NextIndex below the
    // floor triggers the fast-move path, but the floor must clamp it.
    s1.fNet->setPeerNextLogIdx(
        s1.raftServer.get(), 3, snapshot_floor + 5);
    s1.fNet->setPeerBackwardLogProbeCount(s1.raftServer.get(), 3, 1);

    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->delieverReqTo("S3");
    {
        // NextIndex = 1: far below the floor, fast-move would jump there.
        ptr<resp_msg> denial = cs_new<resp_msg>(
            current_term,
            msg_type::append_entries_response,
            3,   // src = S3
            1,   // dst = S1
            1,   // next_idx far below floor
            false);
        s1.fNet->replaceLastPendingResp("S3", denial);
    }
    s1.fNet->handleRespFrom("S3");

    // Verify: fast-move was clamped to the floor, not to 1.
    ulong after_phase2 =
        s1.fNet->getPeerNextLogIdx(s1.raftServer.get(), 3);
    CHK_GTEQ( after_phase2, snapshot_floor );
    CHK_EQ( 0, s1.fNet->getPeerBackwardLogProbeCount(
                 s1.raftServer.get(), 3) );

    // --- Phase 3: Verify recovery after floor is exercised ---
    // Restore proper state and confirm normal replication still works.
    s1.fNet->setPeerNextLogIdx(s1.raftServer.get(), 3, snapshot_floor);
    s1.fNet->setPeerMatchedIdx(
        s1.raftServer.get(), 3, snapshot_floor - 1);
    for (int ii = 0; ii < 5; ++ii) {
        s1.fTimer->invoke(timer_task_type::heartbeat_timer);
        s1.fNet->execReqResp();
        s1.fNet->execReqResp();
    }

    ulong final_next_idx =
        s1.fNet->getPeerNextLogIdx(s1.raftServer.get(), 3);
    CHK_GTEQ( final_next_idx, snapshot_floor );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    f_base->destroy();

    return 0;
}

int snapshot_user_ctx_deferred_free_test()
{
    BlockingUserCtxSm sm;
    ptr<cluster_config> config = cs_new<cluster_config>();
    ptr<snapshot> snp = cs_new<snapshot>(10, 3, config, 0, snapshot::logical_object);
    ptr<snapshot_sync_ctx> sync_ctx = cs_new<snapshot_sync_ctx>(snp, 2, 1000000);
    std::atomic<int> reader_result{0};

    std::thread reader([&sm, &sync_ctx, &snp, &reader_result]()
    {
        try
        {
            ptr<buffer> data;
            bool is_last_obj = false;
            snapshot_sync_ctx::user_snp_ctx_io_guard guard(*sync_ctx, sm);
            if (!guard)
            {
                reader_result = 1;
                return;
            }

            int rc = sm.read_logical_snp_obj(*snp, guard.get(), 0, data, is_last_obj);
            bool closed = guard.finish();
            if (rc != 0 || !closed)
            {
                reader_result = 2;
            }
        }
        catch (...)
        {
            reader_result = 3;
        }
    });

    sm.read_started.wait();
    sync_ctx->close_user_snp_ctx(sm);
    CHK_EQ((size_t)0, sm.free_count.load());
    sm.release_read.invoke();
    reader.join();

    CHK_Z(reader_result.load());
    CHK_EQ((size_t)1, sm.free_count.load());
    CHK_Z(sm.getNumOpenedUserCtxs());

    snapshot_sync_ctx::user_snp_ctx_io_guard closed_guard(*sync_ctx, sm);
    CHK_FALSE(closed_guard);

    ptr<snapshot_sync_ctx> closed_before_read_ctx =
        cs_new<snapshot_sync_ctx>(snp, 2, 1000000);
    closed_before_read_ctx->close_user_snp_ctx(sm);
    snapshot_sync_ctx::user_snp_ctx_io_guard closed_before_read_guard(
        *closed_before_read_ctx, sm);
    CHK_FALSE(closed_before_read_guard);
    CHK_EQ((size_t)1, sm.free_count.load());

    return 0;
}

// Late snapshot-install acknowledgement tests.

// Build a terminal context; `total_len` supports malformed and future formats.
static ptr<buffer> make_snp_install_done_ctx(uint8_t tag,
                                             uint64_t snp_idx,
                                             size_t total_len) {
    ptr<buffer> ctx = buffer::alloc(total_len);
    buffer_serializer bs(*ctx);
    bs.put_u8(tag);
    if (total_len >= sizeof(uint8_t) + sizeof(uint64_t)) {
        bs.put_u64(snp_idx);
    }
    while (bs.pos() < total_len) {
        bs.put_u8(0);
    }
    ctx->pos(0);
    return ctx;
}

// Queue a real response to replace with a crafted response.
static int arm_pending_resp(RaftPkg& leader, const std::string& peer_endpoint) {
    leader.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_TRUE( leader.fNet->delieverReqTo(peer_endpoint) );
    return 0;
}

// Reset the peer so a heartbeat produces an ordinary request.
static void reset_peer_for_arming(RaftPkg& leader,
                                  int32 peer_id,
                                  ulong safe_next_log_idx) {
    leader.fNet->setPeerSnapshotInSync(leader.raftServer.get(), peer_id, nullptr);
    leader.fNet->setPeerNextLogIdx(
        leader.raftServer.get(), peer_id, safe_next_log_idx);
    leader.fNet->setPeerMatchedIdx(
        leader.raftServer.get(), peer_id, safe_next_log_idx - 1);
    leader.fNet->setPeerNextLogIdxFloor(leader.raftServer.get(), peer_id, 0);
}

static void set_peer_cursor(RaftPkg& leader,
                            int32 peer_id,
                            ulong next_log_idx,
                            ulong matched_idx,
                            ulong floor_idx) {
    leader.fNet->setPeerNextLogIdx(leader.raftServer.get(), peer_id, next_log_idx);
    leader.fNet->setPeerMatchedIdx(leader.raftServer.get(), peer_id, matched_idx);
    leader.fNet->setPeerNextLogIdxFloor(leader.raftServer.get(), peer_id, floor_idx);
}

// Verify that a refused acknowledgement does not change peer progress.
static int check_peer_cursor(RaftPkg& leader,
                             int32 peer_id,
                             ulong next_log_idx,
                             ulong matched_idx,
                             ulong floor_idx) {
    CHK_EQ( next_log_idx,
            leader.fNet->getPeerNextLogIdx(leader.raftServer.get(), peer_id) );
    CHK_EQ( matched_idx,
            leader.fNet->getPeerMatchedIdx(leader.raftServer.get(), peer_id) );
    CHK_EQ( floor_idx,
            leader.fNet->getPeerNextLogIdxFloor(leader.raftServer.get(), peer_id) );
    return 0;
}

static int deliver_install_snapshot_resp(RaftPkg& leader,
                                         const std::string& peer_endpoint,
                                         int32 peer_id,
                                         ulong term,
                                         bool accepted,
                                         ulong next_idx,
                                         ptr<buffer> ctx) {
    ptr<resp_msg> resp = cs_new<resp_msg>( term,
                                           msg_type::install_snapshot_response,
                                           peer_id,
                                           1,   // S1, the leader.
                                           next_idx,
                                           accepted );
    if (ctx) resp->set_ctx(ctx);
    CHK_TRUE( leader.fNet->replaceLastPendingResp(peer_endpoint, resp) );
    CHK_TRUE( leader.fNet->handleRespFrom(peer_endpoint) );
    return 0;
}

// Three-node fixture with a leader snapshot.
struct LateAckFixture {
    ptr<FakeNetworkBase> f_base;
    ptr<RaftPkg> s1;
    ptr<RaftPkg> s2;
    ptr<RaftPkg> s3;
    std::vector<RaftPkg*> pkgs;
    ptr<snapshot> leader_snp;
    ulong precommit_idx = 0;
    ulong term = 0;
    // A cursor that permits ordinary replication.
    ulong safe_next_log_idx = 0;
};

static int setup_late_ack_fixture(LateAckFixture& fx,
                                 bool use_bg_thread_for_snapshot_io) {
    reset_log_files();
    fx.f_base = cs_new<FakeNetworkBase>();

    fx.s1 = cs_new<RaftPkg>(fx.f_base, 1, std::string("S1"));
    fx.s2 = cs_new<RaftPkg>(fx.f_base, 2, std::string("S2"));
    fx.s3 = cs_new<RaftPkg>(fx.f_base, 3, std::string("S3"));
    fx.pkgs = {fx.s1.get(), fx.s2.get(), fx.s3.get()};

    CHK_Z( launch_servers( fx.pkgs ) );
    CHK_Z( make_group( fx.pkgs ) );

    for (auto& entry: fx.pkgs) {
        raft_params param = entry->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 5;
        param.use_bg_thread_for_snapshot_io_ = use_bg_thread_for_snapshot_io;
        entry->raftServer->update_params(param);
    }

    CHK_Z( append_and_replicate(*fx.s1, fx.pkgs, 0, 20) );

    fx.leader_snp = fx.s1->fNet->getLastSnapshot(fx.s1->raftServer.get());
    CHK_NONNULL( fx.leader_snp.get() );
    fx.precommit_idx = fx.s1->fNet->getPrecommitIndex(fx.s1->raftServer.get());
    fx.term = fx.s1->raftServer->get_term();
    fx.safe_next_log_idx = fx.precommit_idx;
    CHK_GT( fx.safe_next_log_idx, fx.leader_snp->get_last_log_idx() );

    return 0;
}

static void shutdown_late_ack_fixture(LateAckFixture& fx) {
    fx.s1->raftServer->shutdown();
    fx.s2->raftServer->shutdown();
    fx.s3->raftServer->shutdown();
    fx.f_base->destroy();
}

// Expire the context through the production timeout check.
static int expire_snapshot_sync_ctx(RaftPkg& leader,
                                    int32 peer_id,
                                    ptr<snapshot> snp) {
    leader.fNet->setPeerSnapshotInSync(
        leader.raftServer.get(), peer_id, snp, /*timeout_ms=*/0);
    CHK_TRUE( leader.fNet->hasPeerSnapshotSyncCtx(
                  leader.raftServer.get(), peer_id) );
    CHK_TRUE( leader.fNet->checkPeerSnapshotTimeout(
                  leader.raftServer.get(), peer_id) );
    CHK_FALSE( leader.fNet->hasPeerSnapshotSyncCtx(
                   leader.raftServer.get(), peer_id) );
    return 0;
}

static ptr<resp_msg> make_install_snapshot_resp(int32 peer_id,
                                                ulong term,
                                                ptr<buffer> ctx) {
    ptr<resp_msg> resp = cs_new<resp_msg>( term,
                                           msg_type::install_snapshot_response,
                                           peer_id,
                                           1,   // S1, the leader.
                                           1,
                                           true );
    resp->set_ctx(ctx);
    return resp;
}

// A joining server has its own response handler. It must recover when the
// final snapshot acknowledgement arrives after its context has timed out.
int late_snapshot_install_ack_new_member_test() {
    LateAckFixture fx;
    CHK_Z( setup_late_ack_fixture(fx, /*use_bg_thread_for_snapshot_io=*/false) );
    RaftPkg& s1 = *fx.s1;

    RaftPkg s4(fx.f_base, 4, std::string("S4"));
    CHK_Z( launch_servers( {&s4} ) );
    s1.raftServer->add_srv( *(s4.getTestMgr()->get_srv_config()) );

    ulong snp_idx = fx.leader_snp->get_last_log_idx();
    s1.fNet->setServerToJoinSnapshotInSync(
        s1.raftServer.get(), fx.leader_snp, /*timeout_ms=*/0);
    CHK_TRUE( s1.fNet->hasServerToJoinSnapshotSyncCtx(s1.raftServer.get()) );
    CHK_TRUE( s1.fNet->checkServerToJoinSnapshotTimeout(s1.raftServer.get()) );
    CHK_FALSE( s1.fNet->hasServerToJoinSnapshotSyncCtx(s1.raftServer.get()) );

    ptr<resp_msg> resp = make_install_snapshot_resp(
        4, fx.term, make_snp_install_done_ctx(1, snp_idx, 9));
    s1.fNet->handleInstallSnapshotRespNewMember(s1.raftServer.get(), *resp);

    CHK_EQ( snp_idx + 1,
            s1.fNet->getServerToJoinNextLogIdx(s1.raftServer.get()) );
    CHK_EQ( snp_idx,
            s1.fNet->getServerToJoinMatchedIdx(s1.raftServer.get()) );
    CHK_EQ( snp_idx + 1,
            s1.fNet->getServerToJoinNextLogIdxFloor(s1.raftServer.get()) );

    s4.raftServer->shutdown();
    shutdown_late_ack_fixture(fx);
    return 0;
}

// A late acknowledgement for an older snapshot must not complete the newer
// snapshot currently being transferred to the joining server.
int late_snapshot_install_ack_new_member_wrong_snapshot_test() {
    LateAckFixture fx;
    CHK_Z( setup_late_ack_fixture(fx, /*use_bg_thread_for_snapshot_io=*/false) );
    RaftPkg& s1 = *fx.s1;

    RaftPkg s4(fx.f_base, 4, std::string("S4"));
    CHK_Z( launch_servers( {&s4} ) );
    s1.raftServer->add_srv( *(s4.getTestMgr()->get_srv_config()) );

    ulong idx_i = fx.leader_snp->get_last_log_idx();
    ptr<snapshot> snp_j = cs_new<snapshot>(
        idx_i + 1,
        fx.leader_snp->get_last_log_term(),
        fx.leader_snp->get_last_config(),
        0,
        snapshot::logical_object );
    s1.fNet->setServerToJoinSnapshotInSync(s1.raftServer.get(), snp_j);

    ptr<resp_msg> resp = make_install_snapshot_resp(
        4, fx.term, make_snp_install_done_ctx(1, idx_i, 9));
    s1.fNet->handleInstallSnapshotRespNewMember(s1.raftServer.get(), *resp);

    CHK_TRUE( s1.fNet->hasServerToJoinSnapshotSyncCtx(s1.raftServer.get()) );
    CHK_EQ( snp_j->get_last_log_idx(),
            s1.fNet->getServerToJoinSnapshotSyncCtxLastLogIdx(s1.raftServer.get()) );
    CHK_EQ( idx_i,
            s1.fNet->getServerToJoinMatchedIdx(s1.raftServer.get()) );

    s4.raftServer->shutdown();
    shutdown_late_ack_fixture(fx);
    return 0;
}

// Case 1: accept a late acknowledgement after context expiry.
int late_snapshot_install_ack_accepted_test() {
    LateAckFixture fx;
    CHK_Z( setup_late_ack_fixture(fx, /*use_bg_thread_for_snapshot_io=*/false) );
    RaftPkg& s1 = *fx.s1;

    ulong snp_idx = fx.leader_snp->get_last_log_idx();

    reset_peer_for_arming(s1, 3, fx.safe_next_log_idx);
    CHK_Z( arm_pending_resp(s1, "S3") );

    // Simulate an applying peer with an active backward probe.
    set_peer_cursor(s1, 3, 1, 0, 0);
    s1.fNet->setPeerBackwardLogProbeCount(s1.raftServer.get(), 3, 3);

    CHK_Z( expire_snapshot_sync_ctx(s1, 3, fx.leader_snp) );

    CHK_Z( deliver_install_snapshot_resp(
               s1, "S3", 3, fx.term, true, 1,
               make_snp_install_done_ctx(1, snp_idx, 9)) );

    CHK_EQ( snp_idx + 1, s1.fNet->getPeerNextLogIdx(s1.raftServer.get(), 3) );
    CHK_EQ( snp_idx, s1.fNet->getPeerMatchedIdx(s1.raftServer.get(), 3) );
    CHK_EQ( snp_idx + 1,
            s1.fNet->getPeerNextLogIdxFloor(s1.raftServer.get(), 3) );
    // The floor and reset probe counter prevent a backward walk.
    CHK_EQ( 0, s1.fNet->getPeerBackwardLogProbeCount(s1.raftServer.get(), 3) );

    print_stats(fx.pkgs);
    shutdown_late_ack_fixture(fx);
    return 0;
}

// Case 2: an old acknowledgement cannot move a peer backwards.
int late_snapshot_install_ack_monotonic_test() {
    LateAckFixture fx;
    CHK_Z( setup_late_ack_fixture(fx, /*use_bg_thread_for_snapshot_io=*/false) );
    RaftPkg& s1 = *fx.s1;

    reset_peer_for_arming(s1, 3, fx.safe_next_log_idx);
    CHK_Z( arm_pending_resp(s1, "S3") );

    // A valid but stale snapshot index.
    ulong stale_idx = 3;
    CHK_GT( fx.leader_snp->get_last_log_idx(), stale_idx );

    ulong next_log_idx = fx.safe_next_log_idx;
    ulong matched_idx = next_log_idx - 1;
    ulong floor_idx = next_log_idx - 2;
    set_peer_cursor(s1, 3, next_log_idx, matched_idx, floor_idx);

    CHK_Z( expire_snapshot_sync_ctx(s1, 3, fx.leader_snp) );

    CHK_Z( deliver_install_snapshot_resp(
               s1, "S3", 3, fx.term, true, 1,
               make_snp_install_done_ctx(1, stale_idx, 9)) );

    CHK_Z( check_peer_cursor(s1, 3, next_log_idx, matched_idx, floor_idx) );

    print_stats(fx.pkgs);
    shutdown_late_ack_fixture(fx);
    return 0;
}

// Case 2b: a late acknowledgement clears the sync-needed flag.
int late_snapshot_install_ack_no_reinstall_test() {
    LateAckFixture fx;
    CHK_Z( setup_late_ack_fixture(fx, /*use_bg_thread_for_snapshot_io=*/false) );
    RaftPkg& s1 = *fx.s1;

    ulong snp_idx = fx.leader_snp->get_last_log_idx();

    // Arm before setting the sync-needed flag.
    reset_peer_for_arming(s1, 3, fx.safe_next_log_idx);
    CHK_Z( arm_pending_resp(s1, "S3") );

    set_peer_cursor(s1, 3, 1, 0, 0);
    s1.fNet->setPeerSnapshotSyncNeeded(s1.raftServer.get(), 3, true);

    // The leader creates a newer snapshot while the follower applies the old one.
    ptr<snapshot> newer_snp =
        cs_new<snapshot>( snp_idx + 100,
                          fx.leader_snp->get_last_log_term(),
                          fx.leader_snp->get_last_config(),
                          0,
                          snapshot::logical_object );
    s1.fNet->setLastSnapshot(s1.raftServer.get(), newer_snp);

    CHK_Z( expire_snapshot_sync_ctx(s1, 3, fx.leader_snp) );

    CHK_Z( deliver_install_snapshot_resp(
               s1, "S3", 3, fx.term, true, 1,
               make_snp_install_done_ctx(1, snp_idx, 9)) );

    CHK_FALSE( s1.fNet->getPeerSnapshotSyncNeeded(s1.raftServer.get(), 3) );

    // The next request is ordinary replication, not a reinstall.
    ptr<req_msg> req = s1.fNet->createAppendEntriesReq(s1.raftServer.get(), 3);
    CHK_NONNULL( req.get() );
    CHK_EQ( msg_type::append_entries_request, req->get_type() );

    print_stats(fx.pkgs);
    shutdown_late_ack_fixture(fx);
    return 0;
}

// Case 3: invalid acknowledgements do not change peer progress.
int late_snapshot_install_ack_validation_test() {
    LateAckFixture fx;
    CHK_Z( setup_late_ack_fixture(fx, /*use_bg_thread_for_snapshot_io=*/false) );
    RaftPkg& s1 = *fx.s1;

    struct BadAck {
        const char* what;
        ulong term_offset;   // Offset from the current term.
        ulong idx;
    };
    std::vector<BadAck> bad_acks = {
        // Beyond the leader's log.
        { "idx beyond precommit index", 0, fx.precommit_idx + 1 },
        // From an earlier term.
        { "stale term", 1, fx.leader_snp->get_last_log_idx() },
        // Not a valid snapshot boundary.
        { "zero idx", 0, 0 },
        // `idx + 1` would wrap.
        { "max idx", 0, std::numeric_limits<ulong>::max() },
    };

    ulong next_log_idx = fx.safe_next_log_idx;
    ulong matched_idx = next_log_idx - 1;
    ulong floor_idx = next_log_idx - 2;

    for (auto& bad_ack: bad_acks) {
        _msg("  case: %s\n", bad_ack.what);

        reset_peer_for_arming(s1, 3, fx.safe_next_log_idx);
        CHK_Z( arm_pending_resp(s1, "S3") );

        set_peer_cursor(s1, 3, next_log_idx, matched_idx, floor_idx);
        CHK_Z( expire_snapshot_sync_ctx(s1, 3, fx.leader_snp) );
        CHK_Z( deliver_install_snapshot_resp(
                   s1, "S3", 3, fx.term - bad_ack.term_offset, true, 1,
                   make_snp_install_done_ctx(1, bad_ack.idx, 9)) );

        CHK_Z( check_peer_cursor(s1, 3, next_log_idx, matched_idx, floor_idx) );
    }

    // A declined response preserves existing cursor handling.
    _msg("  case: declined response with an extended payload\n");
    reset_peer_for_arming(s1, 3, fx.safe_next_log_idx);
    CHK_Z( arm_pending_resp(s1, "S3") );
    set_peer_cursor(s1, 3, next_log_idx, matched_idx, floor_idx);
    CHK_Z( deliver_install_snapshot_resp(
               s1, "S3", 3, fx.term, false, next_log_idx + 1,
               make_snp_install_done_ctx(
                   1, fx.leader_snp->get_last_log_idx(), 9)) );

    CHK_EQ( next_log_idx + 1,
            s1.fNet->getPeerNextLogIdx(s1.raftServer.get(), 3) );
    CHK_EQ( 0, s1.fNet->getPeerNextLogIdxFloor(s1.raftServer.get(), 3) );

    print_stats(fx.pkgs);
    shutdown_late_ack_fixture(fx);
    return 0;
}

// S3 leads term `t2` and sends S1 a snapshot that S1's commit index covers, while
// S1 holds 101 entries of an earlier term past the end of S3's log.
static int setup_snapshot_req_to_longer_follower(RaftPkg& s1, RaftPkg& s2, RaftPkg& s3,
                                                 uint64_t& b, uint64_t& t2) {
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};
    const std::string& s1_addr = s1.myEndpoint;
    const std::string& s2_addr = s2.myEndpoint;
    const std::string& s3_addr = s3.myEndpoint;

    raft_params custom_params;
    custom_params.election_timeout_lower_bound_ = 0;
    custom_params.election_timeout_upper_bound_ = 10000;
    custom_params.heart_beat_interval_ = 5000;
    custom_params.client_req_timeout_ = 1000000;
    custom_params.snapshot_distance_ = 5;
    custom_params.reserved_log_items_ = 0;
    CHK_Z( launch_servers( pkgs, &custom_params ) );
    CHK_Z( make_group( pkgs ) );

    for (RaftPkg* pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.leadership_expiry_ = -1;
        pp->raftServer->update_params(param);
    }

    // Committed base, on every server.
    for (size_t ii = 0; ii < 10; ++ii) {
        s1.raftServer->append_entries( { make_test_msg("base" + std::to_string(ii)) } );
    }
    b = s1.raftServer->get_last_log_idx();
    for (size_t ii = 0; ii < 10; ++ii) {
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
        if ( s2.raftServer->get_committed_log_idx() == b &&
             s3.raftServer->get_committed_log_idx() == b ) break;
    }
    uint64_t t1 = s1.raftServer->get_term();
    ptr<snapshot> s3_snp = s3.fNet->getLastSnapshot(s3.raftServer.get());
    _msg("base: last idx %zu, term %zu, S3 snapshot idx %zu\n",
         (size_t)b, (size_t)t1, s3_snp ? (size_t)s3_snp->get_last_log_idx() : 0);
    CHK_EQ( b, s1.raftServer->get_committed_log_idx() );
    CHK_EQ( b, s2.raftServer->get_committed_log_idx() );
    CHK_EQ( b, s3.raftServer->get_committed_log_idx() );
    CHK_NONNULL( s3_snp.get() );
    CHK_SMEQ( s3_snp->get_last_log_idx(), b );

    // S1 appends more than one batch in term `t1`, replicated to nobody.
    const size_t NUM_OLD = 101;
    for (size_t ii = 0; ii < NUM_OLD; ++ii) {
        s1.raftServer->append_entries( { make_test_msg("old" + std::to_string(ii)) } );
    }
    s1.fNet->makeReqFailAll(s2_addr);
    s1.fNet->makeReqFailAll(s3_addr);
    _msg("S1 last idx %zu, S2 %zu, S3 %zu\n",
         (size_t)s1.raftServer->get_last_log_idx(),
         (size_t)s2.raftServer->get_last_log_idx(),
         (size_t)s3.raftServer->get_last_log_idx());
    CHK_EQ( b + NUM_OLD, s1.raftServer->get_last_log_idx() );
    CHK_EQ( b, s2.raftServer->get_last_log_idx() );
    CHK_EQ( b, s3.raftServer->get_last_log_idx() );

    // Term `t2`: S3 is elected with S2's vote, and its first entry stays on S3.
    s2.fTimer->invoke( timer_task_type::election_timer );
    s2.fNet->makeReqFailAll(s1_addr);
    s2.fNet->makeReqFailAll(s3_addr);
    s3.fTimer->invoke( timer_task_type::election_timer );
    // Pre-vote, S1 then S2.
    s3.fNet->execReqResp(s1_addr);
    s3.fNet->execReqResp(s2_addr);
    // Vote: S1 denies (its log is longer) but moves to `t2`, S2 grants.
    s3.fNet->execReqResp(s1_addr);
    s3.fNet->execReqResp(s2_addr);
    CHK_TRUE( s3.raftServer->is_leader() );
    s3.fNet->makeReqFailAll(s1_addr);
    s3.fNet->makeReqFailAll(s2_addr);

    t2 = s3.raftServer->get_term();
    _msg("T2 %zu, S3 last idx %zu, S3 commit %zu, S1 last idx %zu, S1 term %zu, "
         "S1 commit %zu, S2 last idx %zu\n",
         (size_t)t2,
         (size_t)s3.raftServer->get_last_log_idx(),
         (size_t)s3.raftServer->get_target_committed_log_idx(),
         (size_t)s1.raftServer->get_last_log_idx(),
         (size_t)s1.raftServer->get_term(),
         (size_t)s1.raftServer->get_target_committed_log_idx(),
         (size_t)s2.raftServer->get_last_log_idx());
    CHK_GT( t2, t1 );
    CHK_EQ( b + 1, s3.raftServer->get_last_log_idx() );
    CHK_EQ( b, s3.raftServer->get_target_committed_log_idx() );
    CHK_FALSE( s1.raftServer->is_leader() );
    CHK_EQ( t2, s1.raftServer->get_term() );
    CHK_EQ( b + NUM_OLD, s1.raftServer->get_last_log_idx() );
    CHK_EQ( b, s1.raftServer->get_target_committed_log_idx() );
    CHK_EQ( b, s2.raftServer->get_last_log_idx() );

    // S3 decides that S1 needs a snapshot, set directly as the late-ack tests do.
    CHK_TRUE( s3.fNet->forceRecreatePeerRpc(s3.raftServer.get(), 1) );
    set_peer_cursor(s3, 1, 1, 0, 0);
    s3.fNet->setPeerSnapshotSyncNeeded(s3.raftServer.get(), 1, true);
    s3.fTimer->invoke( timer_task_type::heartbeat_timer );
    s3.fNet->makeReqFailAll(s2_addr);

    ptr<req_msg> snp_req = s3.fNet->getFirstPendingReq(s1_addr);
    CHK_NONNULL( snp_req.get() );
    _msg("request to S1: type %s, term %zu, snapshot idx %zu\n",
         msg_type_to_string(snp_req->get_type()).c_str(),
         (size_t)snp_req->get_term(),
         (size_t)snp_req->get_last_log_idx());
    CHK_TRUE( snp_req->get_type() == msg_type::install_snapshot_request );
    CHK_EQ( t2, snp_req->get_term() );
    CHK_EQ( s3_snp->get_last_log_idx(), snp_req->get_last_log_idx() );
    return 0;
}

// S3 replicates its log to S1, which drops its own tail.
static int catch_up_with_leader(RaftPkg& s3, RaftPkg& s1, RaftPkg* s2) {
    const std::string& s1_addr = s1.myEndpoint;
    auto caught_up = [&]() {
        return s1.raftServer->get_last_log_idx() == s3.raftServer->get_last_log_idx() &&
               s1.raftServer->get_last_log_term() == s3.raftServer->get_last_log_term() &&
               s1.raftServer->get_target_committed_log_idx() ==
                   s3.raftServer->get_target_committed_log_idx() &&
               s3.raftServer->get_target_committed_log_idx() ==
                   s3.raftServer->get_last_log_idx();
    };
    size_t rounds = 0;
    for (; rounds < 30 && !caught_up(); ++rounds) {
        if (!s3.fNet->getNumPendingReqs(s1_addr)) {
            s3.fTimer->invoke( timer_task_type::heartbeat_timer );
        }
        s3.fNet->execReqResp(s1_addr);
        if (s2) s3.fNet->execReqResp(s2->myEndpoint);
    }
    _msg("after %zu rounds: S1 last idx %zu term %zu commit %zu, "
         "S3 last idx %zu term %zu commit %zu\n",
         rounds,
         (size_t)s1.raftServer->get_last_log_idx(),
         (size_t)s1.raftServer->get_last_log_term(),
         (size_t)s1.raftServer->get_target_committed_log_idx(),
         (size_t)s3.raftServer->get_last_log_idx(),
         (size_t)s3.raftServer->get_last_log_term(),
         (size_t)s3.raftServer->get_target_committed_log_idx());
    CHK_EQ( s3.raftServer->get_last_log_idx(), s1.raftServer->get_last_log_idx() );
    CHK_EQ( s3.raftServer->get_last_log_term(), s1.raftServer->get_last_log_term() );
    CHK_EQ( s3.raftServer->get_target_committed_log_idx(),
            s1.raftServer->get_target_committed_log_idx() );
    CHK_EQ( s3.raftServer->get_last_log_idx(),
            s3.raftServer->get_target_committed_log_idx() );
    CHK_Z( wait_for_sm_exec({&s1, &s3}, COMMIT_TIMEOUT_SEC) );
    CHK_OK( s1.getTestSm()->isSame( *s3.getTestSm() ) );
    return 0;
}

static void fail_all_reqs(const std::vector<RaftPkg*>& pkgs) {
    for (RaftPkg* src: pkgs) {
        for (RaftPkg* dst: pkgs) {
            if (src != dst) src->fNet->makeReqFailAll(dst->myEndpoint);
        }
    }
}

// A follower answers a snapshot its commit index covers without accepting it.
int declined_snapshot_next_idx_past_leader_log_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};
    const std::string& s1_addr = s1.myEndpoint;

    uint64_t b = 0, t2 = 0;
    CHK_Z( setup_snapshot_req_to_longer_follower(s1, s2, s3, b, t2) );

    CHK_TRUE( s3.fNet->delieverReqTo(s1_addr) );
    _msg("pending responses from S1 %zu, S1 last idx %zu\n",
         s3.fNet->getNumPendingResps(s1_addr),
         (size_t)s1.raftServer->get_last_log_idx());
    CHK_EQ( 1, s3.fNet->getNumPendingResps(s1_addr) );
    CHK_EQ( b + 101, s1.raftServer->get_last_log_idx() );

    CHK_TRUE( s3.fNet->handleRespFrom(s1_addr) );
    _msg("after the decline: next S1 %zu, matched S1 %zu, S3 last idx %zu\n",
         (size_t)s3.fNet->getPeerNextLogIdx(s3.raftServer.get(), 1),
         (size_t)s3.fNet->getPeerMatchedIdx(s3.raftServer.get(), 1),
         (size_t)s3.raftServer->get_last_log_idx());
    CHK_SMEQ( s3.fNet->getPeerNextLogIdx(s3.raftServer.get(), 1),
              s3.raftServer->get_last_log_idx() + 1 );

    CHK_Z( catch_up_with_leader(s3, s1, nullptr) );

    print_stats(pkgs);
    fail_all_reqs(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    f_base->destroy();
    return 0;
}

// A decline of an earlier term's snapshot request arrives after its sender is
// re-elected on the same connection.
int stale_declined_snapshot_after_reelection_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};
    const std::string& s1_addr = s1.myEndpoint;
    const std::string& s2_addr = s2.myEndpoint;
    const std::string& s3_addr = s3.myEndpoint;

    uint64_t b = 0, t2 = 0;
    CHK_Z( setup_snapshot_req_to_longer_follower(s1, s2, s3, b, t2) );

    // Term `t3`: S1 is elected with S2's vote; S3 does not hear of it.
    s1.fTimer->invoke( timer_task_type::election_timer );
    s1.fNet->makeReqFailAll(s3_addr);
    // Pre-vote and vote, S2 only.
    s1.fNet->execReqResp(s2_addr);
    s1.fNet->execReqResp(s2_addr);
    CHK_TRUE( s1.raftServer->is_leader() );
    s1.fNet->makeReqFailAll(s2_addr);
    s1.fNet->makeReqFailAll(s3_addr);

    uint64_t t3 = s1.raftServer->get_term();
    _msg("T3 %zu, S1 last idx %zu, S2 term %zu, S2 last idx %zu, "
         "S3 term %zu, S3 leader %d\n",
         (size_t)t3,
         (size_t)s1.raftServer->get_last_log_idx(),
         (size_t)s2.raftServer->get_term(),
         (size_t)s2.raftServer->get_last_log_idx(),
         (size_t)s3.raftServer->get_term(),
         (int)s3.raftServer->is_leader());
    CHK_GT( t3, t2 );
    CHK_EQ( b + 102, s1.raftServer->get_last_log_idx() );
    CHK_EQ( t3, s2.raftServer->get_term() );
    CHK_EQ( b, s2.raftServer->get_last_log_idx() );
    CHK_TRUE( s3.raftServer->is_leader() );
    CHK_EQ( t2, s3.raftServer->get_term() );

    // S1 declines the `t2` request with its own term.
    CHK_TRUE( s3.fNet->delieverReqTo(s1_addr) );
    CHK_EQ( 1, s3.fNet->getNumPendingResps(s1_addr) );
    CHK_TRUE( s1.raftServer->is_leader() );

    // Term `t4`: S3 resigns and is re-elected with S2's vote. S3's peer S1 is
    // busy with the held decline, so S3 sends S1 nothing.
    s3.raftServer->yield_leadership(true);
    s3.fTimer->invoke( timer_task_type::election_timer );
    // Pre-vote granted, vote denied: S2 voted for S1 in `t3`.
    s3.fNet->execReqResp(s2_addr);
    s3.fNet->execReqResp(s2_addr);
    s3.fTimer->invoke( timer_task_type::election_timer );
    // Pre-vote and vote granted.
    s3.fNet->execReqResp(s2_addr);
    s3.fNet->execReqResp(s2_addr);

    uint64_t t4 = s3.raftServer->get_term();
    _msg("T4 %zu, S3 leader %d, S3 last idx %zu, pending responses from S1 %zu, "
         "S3's peer S1 busy %d\n",
         (size_t)t4,
         (int)s3.raftServer->is_leader(),
         (size_t)s3.raftServer->get_last_log_idx(),
         s3.fNet->getNumPendingResps(s1_addr),
         (int)s3.fNet->isPeerBusy(s3.raftServer.get(), 1));
    CHK_TRUE( s3.raftServer->is_leader() );
    CHK_GT( t4, t3 );
    CHK_EQ( b + 2, s3.raftServer->get_last_log_idx() );
    CHK_EQ( 1, s3.fNet->getNumPendingResps(s1_addr) );
    CHK_TRUE( s3.fNet->isPeerBusy(s3.raftServer.get(), 1) );

    CHK_TRUE( s3.fNet->handleRespFrom(s1_addr) );
    _msg("after the decline: next S1 %zu, matched S1 %zu, S3 last idx %zu\n",
         (size_t)s3.fNet->getPeerNextLogIdx(s3.raftServer.get(), 1),
         (size_t)s3.fNet->getPeerMatchedIdx(s3.raftServer.get(), 1),
         (size_t)s3.raftServer->get_last_log_idx());
    CHK_SMEQ( s3.fNet->getPeerNextLogIdx(s3.raftServer.get(), 1),
              s3.raftServer->get_last_log_idx() + 1 );

    CHK_Z( catch_up_with_leader(s3, s1, &s2) );

    print_stats(pkgs);
    fail_all_reqs(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    f_base->destroy();
    return 0;
}

// A joining server answers a snapshot its commit index covers with the marker,
// without accepting it.
int declined_snapshot_next_idx_past_leader_log_new_member_test() {
    LateAckFixture fx;
    CHK_Z( setup_late_ack_fixture(fx, /*use_bg_thread_for_snapshot_io=*/false) );
    RaftPkg& s1 = *fx.s1;

    RaftPkg s4(fx.f_base, 4, std::string("S4"));
    CHK_Z( launch_servers( {&s4} ) );
    s1.raftServer->add_srv( *(s4.getTestMgr()->get_srv_config()) );
    s1.fNet->setServerToJoinSnapshotInSync(s1.raftServer.get(), fx.leader_snp);
    CHK_TRUE( s1.fNet->hasServerToJoinSnapshotSyncCtx(s1.raftServer.get()) );

    // S4's next slot is 100 entries past the end of S1's log.
    ulong pc_before = s1.fNet->getPrecommitIndex(s1.raftServer.get());
    ulong snp_idx = fx.leader_snp->get_last_log_idx();
    // A sync from the snapshot boundary is done.
    raft_params p1 = s1.raftServer->get_current_params();
    p1.log_sync_stop_gap_ = (int32)(pc_before - snp_idx);
    s1.raftServer->update_params(p1);
    ptr<resp_msg> resp = cs_new<resp_msg>( fx.term,
                                           msg_type::install_snapshot_response,
                                           4,
                                           1,   // S1, the leader.
                                           pc_before + 101,
                                           false );
    resp->set_ctx( make_snp_install_done_ctx(0, 0, 1) );
    s1.fNet->handleInstallSnapshotRespNewMember(s1.raftServer.get(), *resp);

    ulong joiner_next = s1.fNet->getServerToJoinNextLogIdx(s1.raftServer.get());
    _msg("precommit before %zu, after %zu, snapshot %zu, joiner next %zu\n",
         (size_t)pc_before,
         (size_t)s1.fNet->getPrecommitIndex(s1.raftServer.get()),
         (size_t)snp_idx,
         (size_t)joiner_next);
    CHK_FALSE( s1.fNet->hasServerToJoinSnapshotSyncCtx(s1.raftServer.get()) );
    CHK_EQ( snp_idx + 1, joiner_next );
    CHK_EQ( snp_idx, s1.fNet->getServerToJoinMatchedIdx(s1.raftServer.get()) );

    // The join config commits, and S1's new peer S4 takes the joiner's index.
    s1.fNet->execReqResp(fx.s2->myEndpoint);
    s1.fNet->execReqResp(fx.s3->myEndpoint);
    CHK_Z( wait_for_sm_exec(fx.pkgs, COMMIT_TIMEOUT_SEC) );
    ulong peer_next = s1.fNet->getPeerNextLogIdx(s1.raftServer.get(), 4);
    _msg("after the join commit: commit %zu, next S4 %zu, S1 last idx %zu\n",
         (size_t)s1.raftServer->get_committed_log_idx(),
         (size_t)peer_next,
         (size_t)s1.raftServer->get_last_log_idx());
    CHK_NULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    CHK_EQ( pc_before + 1, s1.raftServer->get_committed_log_idx() );
    CHK_EQ( snp_idx + 1, peer_next );

    // The first heartbeat to S4 starts there.
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    ptr<req_msg> req = s1.fNet->getFirstPendingReq(s4.myEndpoint);
    CHK_NONNULL( req.get() );
    CHK_TRUE( req->get_type() == msg_type::append_entries_request );
    CHK_EQ( snp_idx, req->get_last_log_idx() );

    s4.raftServer->shutdown();
    shutdown_late_ack_fixture(fx);
    return 0;
}

// A follower answers a custom notification with its next slot, here 100 entries
// past the end of the leader's log.
int custom_notification_resp_next_idx_past_leader_log_test() {
    LateAckFixture fx;
    CHK_Z( setup_late_ack_fixture(fx, /*use_bg_thread_for_snapshot_io=*/false) );
    RaftPkg& s1 = *fx.s1;

    reset_peer_for_arming(s1, 3, fx.safe_next_log_idx);
    CHK_Z( arm_pending_resp(s1, "S3") );

    ulong pc = s1.fNet->getPrecommitIndex(s1.raftServer.get());
    ptr<resp_msg> resp = cs_new<resp_msg>( fx.term,
                                           msg_type::custom_notification_response,
                                           3,
                                           1,   // S1, the leader.
                                           pc + 101,
                                           true );
    CHK_TRUE( s1.fNet->replaceLastPendingResp("S3", resp) );
    CHK_TRUE( s1.fNet->handleRespFrom("S3") );

    ulong next = s1.fNet->getPeerNextLogIdx(s1.raftServer.get(), 3);
    _msg("precommit %zu, next S3 %zu\n", (size_t)pc, (size_t)next);
    CHK_EQ( pc + 1, next );

    // The next heartbeat to S3 starts there.
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    ptr<req_msg> req = s1.fNet->getFirstPendingReq("S3");
    CHK_NONNULL( req.get() );
    CHK_TRUE( req->get_type() == msg_type::append_entries_request );
    CHK_EQ( pc, req->get_last_log_idx() );

    shutdown_late_ack_fixture(fx);
    return 0;
}

// Case 4: an old acknowledgement must not complete a newer install.
int late_snapshot_install_ack_wrong_snapshot_test() {
    LateAckFixture fx;
    CHK_Z( setup_late_ack_fixture(fx, /*use_bg_thread_for_snapshot_io=*/true) );
    RaftPkg& s1 = *fx.s1;

    ulong idx_i = 3;
    ulong idx_j = fx.leader_snp->get_last_log_idx();
    CHK_GT( idx_j, idx_i );

    reset_peer_for_arming(s1, 3, fx.safe_next_log_idx);
    CHK_Z( arm_pending_resp(s1, "S3") );

    set_peer_cursor(s1, 3, 1, 0, 0);

    // The timed-out install of I is replaced by an in-progress install of J.
    ptr<snapshot> snp_i =
        cs_new<snapshot>( idx_i,
                          fx.leader_snp->get_last_log_term(),
                          fx.leader_snp->get_last_config(),
                          0,
                          snapshot::logical_object );
    CHK_Z( expire_snapshot_sync_ctx(s1, 3, snp_i) );

    s1.fNet->setPeerSnapshotInSync(s1.raftServer.get(), 3, fx.leader_snp);
    s1.fNet->beginPeerSnapshotAsyncRequest(s1.raftServer.get(), 3);
    CHK_TRUE( s1.fNet->hasPeerSnapshotSyncCtx(s1.raftServer.get(), 3) );

    CHK_Z( deliver_install_snapshot_resp(
               s1, "S3", 3, fx.term, true, 1,
               make_snp_install_done_ctx(1, idx_i, 9)) );

    // J remains live and uncredited.
    CHK_EQ( idx_i, s1.fNet->getPeerMatchedIdx(s1.raftServer.get(), 3) );
    CHK_TRUE( s1.fNet->hasPeerSnapshotSyncCtx(s1.raftServer.get(), 3) );
    CHK_EQ( idx_j,
            s1.fNet->getPeerSnapshotSyncCtxLastLogIdx(s1.raftServer.get(), 3) );
    // Credit the installed snapshot, I.
    CHK_EQ( idx_i + 1, s1.fNet->getPeerNextLogIdx(s1.raftServer.get(), 3) );
    CHK_EQ( idx_i + 1,
            s1.fNet->getPeerNextLogIdxFloor(s1.raftServer.get(), 3) );

    print_stats(fx.pkgs);
    shutdown_late_ack_fixture(fx);
    return 0;
}

// Case 5: retain legacy marker behavior.
int late_snapshot_install_ack_legacy_marker_test() {
    LateAckFixture fx;
    CHK_Z( setup_late_ack_fixture(fx, /*use_bg_thread_for_snapshot_io=*/false) );
    RaftPkg& s1 = *fx.s1;

    ulong next_log_idx = fx.safe_next_log_idx;
    ulong matched_idx = next_log_idx - 1;
    ulong floor_idx = next_log_idx - 2;

    // An expired context leaves a legacy marker uninterpretable.
    reset_peer_for_arming(s1, 3, fx.safe_next_log_idx);
    CHK_Z( arm_pending_resp(s1, "S3") );
    set_peer_cursor(s1, 3, next_log_idx, matched_idx, floor_idx);
    CHK_Z( expire_snapshot_sync_ctx(s1, 3, fx.leader_snp) );
    CHK_Z( deliver_install_snapshot_resp(
               s1, "S3", 3, fx.term, true, 1,
               make_snp_install_done_ctx(0, 0, 1)) );

    CHK_Z( check_peer_cursor(s1, 3, next_log_idx, matched_idx, floor_idx) );

    // A live context still completes from a legacy marker.
    ulong snp_idx = fx.leader_snp->get_last_log_idx();
    reset_peer_for_arming(s1, 3, fx.safe_next_log_idx);
    CHK_Z( arm_pending_resp(s1, "S3") );
    set_peer_cursor(s1, 3, next_log_idx, matched_idx, floor_idx);
    s1.fNet->setPeerSnapshotInSync(s1.raftServer.get(), 3, fx.leader_snp);
    CHK_Z( deliver_install_snapshot_resp(
               s1, "S3", 3, fx.term, true, 1,
               make_snp_install_done_ctx(0, 0, 1)) );

    CHK_EQ( snp_idx, s1.fNet->getPeerMatchedIdx(s1.raftServer.get(), 3) );
    CHK_EQ( snp_idx + 1, s1.fNet->getPeerNextLogIdx(s1.raftServer.get(), 3) );
    CHK_FALSE( s1.fNet->hasPeerSnapshotSyncCtx(s1.raftServer.get(), 3) );

    print_stats(fx.pkgs);
    shutdown_late_ack_fixture(fx);
    return 0;
}

// Case 6: malformed payloads cannot complete an install.
int late_snapshot_install_ack_malformed_test() {
    LateAckFixture fx;
    CHK_Z( setup_late_ack_fixture(fx, /*use_bg_thread_for_snapshot_io=*/false) );
    RaftPkg& s1 = *fx.s1;

    ulong idx_j = fx.leader_snp->get_last_log_idx();
    ulong next_log_idx = fx.safe_next_log_idx;
    ulong matched_idx = next_log_idx - 1;
    ulong floor_idx = next_log_idx - 2;

    struct Malformed {
        const char* what;
        uint8_t tag;
        size_t len;
    };
    std::vector<Malformed> cases = {
        // Legacy tag with an index-sized payload.
        { "legacy tag with an index-sized payload", 0, 9 },
        // Truncated index payload.
        { "index tag with a truncated payload", 1, 5 },
    };

    for (auto& bad: cases) {
        for (int with_live_ctx = 0; with_live_ctx <= 1; ++with_live_ctx) {
            _msg("  case: %s, live context: %s\n",
                 bad.what, with_live_ctx ? "yes" : "no");

            reset_peer_for_arming(s1, 3, fx.safe_next_log_idx);
            CHK_Z( arm_pending_resp(s1, "S3") );

            set_peer_cursor(s1, 3, next_log_idx, matched_idx, floor_idx);
            CHK_Z( expire_snapshot_sync_ctx(s1, 3, fx.leader_snp) );
            if (with_live_ctx) {
                s1.fNet->setPeerSnapshotInSync(
                    s1.raftServer.get(), 3, fx.leader_snp);
            }

            CHK_Z( deliver_install_snapshot_resp(
                       s1, "S3", 3, fx.term, true, 1,
                       make_snp_install_done_ctx(bad.tag, idx_j, bad.len)) );

            CHK_Z( check_peer_cursor(
                       s1, 3, next_log_idx, matched_idx, floor_idx) );

            if (with_live_ctx) {
                // The live transfer survives.
                CHK_TRUE( s1.fNet->hasPeerSnapshotSyncCtx(
                              s1.raftServer.get(), 3) );
                CHK_EQ( idx_j,
                        s1.fNet->getPeerSnapshotSyncCtxLastLogIdx(
                            s1.raftServer.get(), 3) );
            }
        }
    }

    print_stats(fx.pkgs);
    shutdown_late_ack_fixture(fx);
    return 0;
}

// Case 7: unknown nonzero tags retain the fixed index prefix.
int late_snapshot_install_ack_future_format_test() {
    LateAckFixture fx;
    CHK_Z( setup_late_ack_fixture(fx, /*use_bg_thread_for_snapshot_io=*/false) );
    RaftPkg& s1 = *fx.s1;

    ulong snp_idx = fx.leader_snp->get_last_log_idx();

    for (size_t len: {size_t(9), size_t(17)}) {
        _msg("  case: unknown tag 2, payload length %zu\n", len);

        reset_peer_for_arming(s1, 3, fx.safe_next_log_idx);
        CHK_Z( arm_pending_resp(s1, "S3") );

        set_peer_cursor(s1, 3, 1, 0, 0);
        CHK_Z( expire_snapshot_sync_ctx(s1, 3, fx.leader_snp) );
        CHK_Z( deliver_install_snapshot_resp(
                   s1, "S3", 3, fx.term, true, 1,
                   make_snp_install_done_ctx(2, snp_idx, len)) );

        CHK_EQ( snp_idx + 1,
                s1.fNet->getPeerNextLogIdx(s1.raftServer.get(), 3) );
        CHK_EQ( snp_idx, s1.fNet->getPeerMatchedIdx(s1.raftServer.get(), 3) );
        CHK_EQ( snp_idx + 1,
                s1.fNet->getPeerNextLogIdxFloor(s1.raftServer.get(), 3) );
    }

    print_stats(fx.pkgs);
    shutdown_late_ack_fixture(fx);
    return 0;
}

// The index of the newest config entry at or below `idx` in `ls`.
static ulong newest_conf_at_or_below(ptr<log_store> ls, ulong idx) {
    for (ulong ii = idx; ii >= ls->start_index() && ii > 0; --ii) {
        if (ls->is_conf(ii)) return ii;
    }
    return 0;
}

int snapshot_config_ignores_misplaced_config_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";
    std::string s4_addr = "S4";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    RaftPkg s4(f_base, 4, s4_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3, &s4};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( {&s1, &s2} ) );

    for (auto& pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 0;
        param.reserved_log_items_ = 1000;
        pp->raftServer->update_params(param);
    }

    auto commit_all = [&](const std::vector<RaftPkg*>& members) {
        for (size_t round = 0; round < 3; ++round) {
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
            for (size_t ii = 0; ii < 6; ++ii) {
                s1.fNet->execReqResp();
            }
            CHK_Z( wait_for_sm_exec(members, COMMIT_TIMEOUT_SEC) );
        }
        return 0;
    };
    auto append_msg = [&](const std::string& test_msg) {
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        return s1.raftServer->append_entries( {msg} )->get_accepted();
    };

    for (size_t ii = 0; ii < 4; ++ii) {
        CHK_TRUE( append_msg("test" + std::to_string(ii)) );
    }
    CHK_Z( commit_all({&s1, &s2}) );

    // A config entry stored one slot after the index it names, as older
    // versions could write it. The index it names holds a client entry.
    ptr<log_store> ls1 = s1.getTestMgr()->load_log_store();
    ulong named_idx = ls1->next_slot() - 1;
    CHK_FALSE( ls1->is_conf(named_idx) );
    ptr<cluster_config> old_conf =
        cluster_config::deserialize( *s1.raftServer->get_config()->serialize() );
    old_conf->set_log_idx(named_idx);
    ptr<log_entry> old_entry = cs_new<log_entry>( s1.raftServer->get_term(),
                                                  old_conf->serialize(),
                                                  log_val_type::conf );
    ls1->append(old_entry);
    CHK_TRUE( append_msg("last") );
    CHK_Z( commit_all({&s1, &s2}) );
    CHK_EQ( named_idx, s1.raftServer->get_config()->get_log_idx() );
    ulong expected_conf_idx = newest_conf_at_or_below(ls1, named_idx);
    CHK_GT( expected_conf_idx, 0 );

    // S3 joins with that config, and S4 joins with the config that adds S3,
    // which names the client entry as its previous config. Each creates its
    // first snapshot at the index of that client entry.
    std::vector<RaftPkg*> members = {&s1, &s2};
    for (RaftPkg* joiner: {&s3, &s4}) {
        raft_params param = joiner->raftServer->get_current_params();
        param.snapshot_distance_ = named_idx;
        joiner->raftServer->update_params(param);
        members.push_back(joiner);
        CHK_TRUE( s1.raftServer->add_srv( *joiner->getTestMgr()->get_srv_config() )
                      ->get_accepted() );
        CHK_Z( commit_all(members) );
        CHK_NONNULL( s1.raftServer->get_config()->get_server(joiner->myId).get() );
        if (joiner == &s3) {
            CHK_EQ( named_idx, s1.raftServer->get_config()->get_prev_log_idx() );
        }
    }

    // Each snapshot has the newest config entry at or below its index.
    for (RaftPkg* joiner: {&s4, &s3}) {
        TestSuite::setInfo("server id %d", joiner->myId);
        ptr<snapshot> snp = s1.fNet->getLastSnapshot(joiner->raftServer.get());
        CHK_NONNULL( snp.get() );
        CHK_EQ( named_idx, snp->get_last_log_idx() );
        CHK_EQ( expected_conf_idx, snp->get_last_config()->get_log_idx() );
    }

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    s4.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

} // namespace snapshot_test
using namespace snapshot_test;

int main(int argc, char* argv[]) {
    TestSuite ts(argc, argv);

    ts.options.printTestMessage = true;

    // Disable reconnection timer for deterministic test.
    debugging_options::get_instance().disable_reconn_backoff_ = true;

    ts.doTest( "snapshot basic test",
               snapshot_basic_test );

    ts.doTest( "snapshot receivers keep commit quorum test",
               snapshot_receivers_keep_commit_quorum_test,
               TestRange<size_t>({0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13,
                                  14, 15}) );

    ts.doTest( "snapshot receivers keep commit quorum on removal test",
               snapshot_receivers_keep_commit_quorum_on_removal_test,
               TestRange<size_t>({0, 1, 2}) );

    ts.doTest( "snapshot receiver waits for removed server test",
               snapshot_receiver_waits_for_removed_server_test );

    ts.doTest( "snapshot receiver waits for applied config test",
               snapshot_receiver_waits_for_applied_config_test,
               TestRange<int>({0, 1}) );

    ts.doTest( "snapshot receiver waits for applied add test",
               snapshot_receiver_waits_for_applied_add_test );

    ts.doTest( "snapshot receiver waits for vote rule test",
               snapshot_receiver_waits_for_vote_rule_test,
               TestRange<int>({0, 1, 2, 3}) );

    ts.doTest( "snapshot new member restart test",
               snapshot_new_member_restart_test );

    ts.doTest( "stalled join ends test",
               stalled_join_ends_test );

    ts.doTest( "join snapshot restart test",
               join_snapshot_restart_test );

    ts.doTest( "join snapshot response before io batch ends test",
               join_snapshot_resp_before_io_batch_ends_test );

    ts.doTest( "stale join heartbeat test",
               stale_join_heartbeat_test );

    ts.doTest( "snapshot restart on last object test",
               snapshot_restart_on_last_object_test );

    ts.doTest( "snapshot manual creation test",
               snapshot_manual_creation_test );

    ts.doTest( "snapshot creation index inversion test",
               snapshot_creation_index_inversion_test );

    ts.doTest( "snapshot scheduled creation test",
               snapshot_scheduled_creation_test );

    ts.doTest( "snapshot randomized creation test",
               snapshot_randomized_creation_test );

    ts.doTest( "snapshot close for removed peer test",
               snapshot_close_for_removed_peer_test );

    ts.doTest( "snapshot user ctx not created after shutdown test",
               snapshot_user_ctx_not_created_after_shutdown_test,
               TestRange<bool>({false, true}) );

    ts.doTest( "snapshot not started by a response handled during shutdown test",
               snapshot_not_started_by_resp_during_shutdown_test );

    ts.doTest( "snapshot leader switch test",
               snapshot_leader_switch_test );

    ts.doTest( "snapshot receiver grants prevote after leader loss test",
               snapshot_receiver_grants_prevote_after_leader_loss_test );

    ts.doTest( "snapshot request rearms prevote denial test",
               snapshot_request_rearms_prevote_denial_test );

    ts.doTest( "out of log range follower grants prevote after leader loss test",
               out_of_log_range_follower_grants_prevote_after_leader_loss_test,
               TestRange<bool>({false, true}) );

    ts.doTest( "stale snapshot finalization role change test",
               stale_snapshot_finalization_role_change_test );

    ts.doTest( "snapshot stale sync flag test",
               snapshot_stale_sync_flag_test );
    ts.doTest( "snapshot receiver drops transfer on new term test",
               snapshot_receiver_drops_transfer_on_new_term_test );
    ts.doTest( "snapshot async request state lifecycle test",
               snapshot_async_request_state_lifecycle_test );
    ts.doTest( "async snapshot does not reselect snapshot at offset zero test",
               async_snapshot_does_not_reselect_snapshot_at_offset_zero_test );
    ts.doTest( "active async snapshot context not cleared by caught up branch test",
               active_async_snapshot_context_not_cleared_by_caught_up_branch_test );

    ts.doTest( "snapshot null snapshot join test",
               snapshot_null_snapshot_join_test );

    ts.doTest( "snapshot append rejection compacted boundary test",
               snapshot_append_rejection_compacted_boundary_test );

    ts.doTest( "snapshot stops stream mode test",
               snapshot_stops_stream_mode_test );

    ts.doTest( "snapshot install discards diverged log test",
               snapshot_install_discards_diverged_log_test,
               TestRange<bool>({false, true}) );

    ts.doTest( "snapshot install keeps log continuing snapshot test",
               snapshot_install_keeps_log_continuing_snapshot_test );

    ts.doTest( "snapshot install past log end clears config change test",
               snapshot_install_past_log_end_clears_config_change_test );

    ts.doTest( "snapshot last object saved during pause test",
               snapshot_last_object_saved_during_pause_test,
               TestRange<size_t>({0, 1, 2, 3, 4}) );

    ts.doTest( "snapshot install keeps commit pause test",
               snapshot_install_keeps_commit_pause_test );

    ts.doTest( "install snapshot to other server test",
               install_snapshot_to_other_server_test );

    ts.doTest( "snapshot response from other server test",
               snapshot_response_from_other_server_test,
               TestRange<bool>({false, true}) );

    ts.doTest( "queued snapshot request at other server reply test",
               queued_snapshot_request_at_other_server_reply_test );

    ts.doTest( "deny snapshot from invalid leader test",
               deny_snapshot_from_invalid_leader_test,
               TestRange<bool>({false, true}) );

    ts.doTest( "append rejection unmarked ahead next index test",
               append_rejection_unmarked_ahead_next_index_test );

    ts.doTest( "append rejection backward probe throttle test",
               append_rejection_backward_probe_throttle_test );

    ts.doTest( "append rejection backward probe throttle disabled test",
               append_rejection_backward_probe_throttle_disabled_test );

    ts.doTest( "append rejection stale term probe reset test",
               append_rejection_stale_term_probe_reset_test );

    ts.doTest( "append rejection invalid compacted boundary marker test",
               append_rejection_invalid_compacted_boundary_marker_test );

    ts.doTest( "append rejection stale compacted boundary marker test",
               append_rejection_stale_compacted_boundary_marker_test );

    ts.doTest( "append rejection do not rewind ahead next index test",
               append_rejection_do_not_rewind_ahead_next_index_test );

    ts.doTest( "append rejection unknown extra order probe reset test",
               append_rejection_unknown_extra_order_probe_reset_test );

    ts.doTest( "append rejection short appendix test",
               append_rejection_short_appendix_test );

    ts.doTest( "snapshot rewind floor test",
               snapshot_rewind_floor_test );

    ts.doTest( "snapshot user ctx deferred free test",
               snapshot_user_ctx_deferred_free_test );

    ts.doTest( "late snapshot install ack accepted test",
               late_snapshot_install_ack_accepted_test );

    ts.doTest( "late snapshot install ack new member test",
               late_snapshot_install_ack_new_member_test );

    ts.doTest( "late snapshot install ack new member wrong snapshot test",
               late_snapshot_install_ack_new_member_wrong_snapshot_test );

    ts.doTest( "late snapshot install ack monotonic test",
               late_snapshot_install_ack_monotonic_test );

    ts.doTest( "late snapshot install ack no reinstall test",
               late_snapshot_install_ack_no_reinstall_test );

    ts.doTest( "late snapshot install ack validation test",
               late_snapshot_install_ack_validation_test );

    ts.doTest( "declined snapshot next idx past leader log test",
               declined_snapshot_next_idx_past_leader_log_test );

    ts.doTest( "stale declined snapshot after reelection test",
               stale_declined_snapshot_after_reelection_test );

    ts.doTest( "declined snapshot next idx past leader log new member test",
               declined_snapshot_next_idx_past_leader_log_new_member_test );

    ts.doTest( "custom notification resp next idx past leader log test",
               custom_notification_resp_next_idx_past_leader_log_test );

    ts.doTest( "late snapshot install ack wrong snapshot test",
               late_snapshot_install_ack_wrong_snapshot_test );

    ts.doTest( "late snapshot install ack legacy marker test",
               late_snapshot_install_ack_legacy_marker_test );

    ts.doTest( "late snapshot install ack malformed test",
               late_snapshot_install_ack_malformed_test );

    ts.doTest( "late snapshot install ack future format test",
               late_snapshot_install_ack_future_format_test );

    ts.doTest( "snapshot config ignores misplaced config test",
               snapshot_config_ignores_misplaced_config_test );

#ifdef ENABLE_RAFT_STATS
    _msg("raft stats: ENABLED\n");
#else
    _msg("raft stats: DISABLED\n");
#endif
    _msg("num allocs: %zu\n"
         "amount of allocs: %zu bytes\n"
         "num active buffers: %zu\n"
         "amount of active buffers: %zu bytes\n",
         raft_server::get_stat_counter("num_buffer_allocs"),
         raft_server::get_stat_counter("amount_buffer_allocs"),
         raft_server::get_stat_counter("num_active_buffers"),
         raft_server::get_stat_counter("amount_active_buffers"));

    return 0;
}
