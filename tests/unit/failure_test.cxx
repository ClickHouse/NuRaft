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

#include "debugging_options.hxx"
#include "fake_network.hxx"
#include "raft_package_fake.hxx"

#include "event_awaiter.hxx"
#include "test_common.h"

#include <stdio.h>

using namespace nuraft;
using namespace raft_functional_common;

namespace failure_test {

int simple_conflict_test() {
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
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 10;

    // Append messages asynchronously.
    for (size_t ii=0; ii<NUM; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        s1.raftServer->append_entries( {msg} );
    }

    for (size_t ii = 0; ii < NUM; ++ii) {
        s1.fNet->execReqResp();
    }
    // Wait for bg commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Check if all messages are committed.
    for (size_t ii=0; ii<NUM; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        uint64_t idx = s1.getTestSm()->isCommitted(test_msg);
        CHK_GT(idx, 0);
    }

    // State machine should be identical.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    // Remember last log index before diverging.
    uint64_t idx_before_div = s1.getTestMgr()->load_log_store()->next_slot() - 1;

    // Append more messages to S1.
    const size_t MORE1 = 10;
    for (size_t ii=NUM; ii<NUM+MORE1; ++ii) {
        std::string test_msg = "more" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        s1.raftServer->append_entries( {msg} );
    }

    // Without replication of above messages,
    // initiate leader election.
    s2.dbgLog(" --- S2 will start leader election ---");
    s2.fTimer->invoke( timer_task_type::election_timer );
    s3.fTimer->invoke( timer_task_type::election_timer );
    // Send it to S3 only.
    s2.fNet->execReqResp( s3_addr );
    s2.fNet->execReqResp( s3_addr );
    s2.fNet->execReqResp( s3_addr );
    s2.fNet->execReqResp( s3_addr );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    // Now S2 should be the new leader.
    s2.dbgLog(" --- Now S2 is leader ---");

    // Drop all messages of S2 and S3.
    s2.fNet->makeReqFailAll( s1_addr );
    s3.fNet->makeReqFailAll( s1_addr );
    s3.fNet->makeReqFailAll( s2_addr );

    // Append new (diverged) messages to S2 (new leader).
    s2.dbgLog(" --- Append diverged logs to S2 ---");
    const size_t MORE2 = 5;
    for (size_t ii=NUM; ii<NUM+MORE2; ++ii) {
        std::string test_msg = "diverged" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        s2.raftServer->append_entries( {msg} );
    }

    // S1's log index should be greater than S2's log index.
    uint64_t idx_after_div = s1.getTestMgr()->load_log_store()->next_slot() - 1;
    CHK_GT( idx_after_div,
            s2.getTestMgr()->load_log_store()->next_slot() - 1 );

    // S1 attempts to replicate messages.
    // It should be rejected.
    s1.fNet->execReqResp();

    // Now S2 replicate messages.
    // S1 has conflict, so that it should discard its local logs.
    s2.dbgLog(" --- S2 starts to replicate ---");
    for (size_t ii = 0; ii < 10; ++ii) {
        s2.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Check if all messages are committed.
    for (size_t ii=0; ii<NUM+MORE2; ++ii) {
        std::string test_msg;
        if (ii < NUM) {
            test_msg = "test" + std::to_string(ii);
        } else {
            test_msg = "diverged" + std::to_string(ii);
        }
        uint64_t idx = s2.getTestSm()->isCommitted(test_msg);
        CHK_GT(idx, 0);
    }

    // State machine should be identical.
    CHK_OK( s1.getTestSm()->isSame( *s2.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s2.getTestSm() ) );

    // Log store's last index should be identical.
    CHK_EQ( s1.getTestMgr()->load_log_store()->next_slot(),
            s2.getTestMgr()->load_log_store()->next_slot() );
    CHK_EQ( s1.getTestMgr()->load_log_store()->next_slot(),
            s3.getTestMgr()->load_log_store()->next_slot() );

    // Rolled back indexes should be
    //   1) from `idx_before_div` (exclusive) to `idx_after_div` (inclusive),
    //   2) descending order, and
    //   3) consecutive.
    const std::list<uint64_t> r_idxs = s1.getTestSm()->getRollbackIdxs();
    CHK_EQ(idx_after_div - idx_before_div, r_idxs.size());
    for (uint64_t idx: r_idxs) {
        CHK_EQ(idx_after_div--, idx);
    }
    CHK_EQ(idx_before_div, idx_after_div);

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int rmv_not_resp_srv_wq_test(bool explicit_failure) {
    // * Remove server that is not responding.
    // * Can reach quorum.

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

    // Remove s3 from leader.
    s1.dbgLog(" --- remove ---");
    s1.raftServer->remove_srv( s3.getTestMgr()->get_srv_config()->get_id() );

    s1.fNet->execReqResp(s2_addr);
    // Fail to send it to S3.
    if (explicit_failure) {
        s1.fNet->makeReqFailAll(s3_addr);
    }

    // Heartbeat multiple times.
    for (size_t ii=0; ii<10; ++ii) {
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        s1.fNet->execReqResp(s2_addr);
        // Fail to send it to S3.
        if (explicit_failure) {
            s1.fNet->makeReqFailAll(s3_addr);
        }
    }

    // Wait for commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // For server 1 and 2, only 2 servers should exist.
    for (auto& entry: pkgs) {
        RaftPkg* pkg = entry;
        std::vector< ptr<srv_config> > configs;
        pkg->raftServer->get_srv_config_all(configs);

        if (pkg != &s3) {
            CHK_EQ(2, configs.size());
        }
    }

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

cb_func::ReturnCode ool_detect_cb(std::atomic<bool>* invoked,
                                  size_t purge_upto,
                                  cb_func::Type type,
                                  cb_func::Param* params)
{
    if (type == cb_func::Type::OutOfLogRangeWarning) {
        cb_func::OutOfLogRangeWarningArgs* ool_args =
            (cb_func::OutOfLogRangeWarningArgs*)params->ctx;
        auto chk_func = [purge_upto, ool_args]() -> int {
            CHK_EQ(purge_upto + 1, ool_args->startIdxOfLeader);
            return 0;
        };
        if (chk_func() == 0) {
            invoked->store(true);
        }
    } else {
        return cb_default(type, params);
    }

    return cb_func::ReturnCode::Ok;
}

int force_log_compaction_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    const size_t NUM_APPENDS = 10;
    const size_t PURGE_UPTO = 5;

    std::atomic<bool> invoked(false);
    for (size_t ii = 0; ii < pkgs.size(); ++ii) {
        RaftPkg* ff = pkgs[ii];
        raft_server::init_options opt(false, true, true);
        if (ii < 2) {
            opt.raft_callback_ = cb_default;
            ff->initServer(nullptr, opt);
        } else {
            // S3: set callback function to detect out of log range.
            opt.raft_callback_ = std::bind( ool_detect_cb,
                                            &invoked,
                                            PURGE_UPTO,
                                            std::placeholders::_1,
                                            std::placeholders::_2 );
            ff->initServer(nullptr, opt);
        }
        ff->fNet->listen(ff->raftServer);
        ff->fTimer->invoke( timer_task_type::election_timer );
    }
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        // Do not create snapshot.
        param.snapshot_distance_ = 0;
        pp->raftServer->update_params(param);
    }

    // Append messages asynchronously.
    for (size_t ii=0; ii<NUM_APPENDS; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        s1.raftServer->append_entries( {msg} );
    }

    // Send it to S2 only.
    s1.fNet->execReqResp(s2_addr);
    s1.fNet->execReqResp(s2_addr);
    s1.fNet->makeReqFailAll(s3_addr);

    // Wait for commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Force log compaction.
    s1.sMgr->load_log_store()->compact(PURGE_UPTO);

    // Trigger multiple heartbeats, it should be ok, without any crash.
    for (size_t ii = 0; ii < 5; ++ii) {
        if (ii) {
            TestSuite::sleep_ms(100);
        }
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        s1.fNet->execReqResp();
    }

    // Callback function should have been invoked.
    CHK_TRUE(invoked);

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int uncommitted_conf_new_leader_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";
    std::string s4_addr = "S4";
    std::string s5_addr = "S5";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    RaftPkg s4(f_base, 4, s4_addr);
    RaftPkg s5(f_base, 5, s5_addr);

    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3, &s4, &s5};
    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.max_append_size_ = 1;
        // Do not create snapshot.
        param.snapshot_distance_ = 0;
        pp->raftServer->update_params(param);
    }

    const size_t NUM_APPENDS_1 = 3;
    const size_t NUM_APPENDS_2 = 6;

    // Append 3 messages.
    for (size_t ii=0; ii<NUM_APPENDS_1; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        s1.raftServer->append_entries( {msg} );
    }
    // Replicate to all.
    for (size_t ii=0; ii<=NUM_APPENDS_1; ++ii) {
        s1.fNet->execReqResp();
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Append 3 more messages.
    for (size_t ii=NUM_APPENDS_1; ii<NUM_APPENDS_2; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        s1.raftServer->append_entries( {msg} );
    }
    // Replicate to S2 and S3 only.
    for (size_t ii=NUM_APPENDS_1; ii<=NUM_APPENDS_2; ++ii) {
        s1.fNet->execReqResp(s2_addr);
        s1.fNet->execReqResp(s3_addr);
    }
    // Make sure there is no message in-flight.
    for (size_t ii = 0; ii < 10; ++ii) {
        s1.fNet->execReqResp(s2_addr);
        s1.fNet->execReqResp(s3_addr);
    }

    // Now remove S2 (who was a member of the latest quorum).
    s1.raftServer->remove_srv(2);
    for (size_t ii = 0; ii < 10; ++ii) {
        s1.fNet->execReqResp(s2_addr);
    }
    // Send new update to S3 only.
    s1.dbgLog(" --- send config change (removing S2) to S3 ---");
    s1.fNet->execReqResp(s3_addr);

    // Invoke election timer of S4 and S5 (to make pre-vote of S3 succeed).
    s4.fTimer->invoke( timer_task_type::election_timer );
    s4.fNet->execReqResp();
    s5.fTimer->invoke( timer_task_type::election_timer );
    s5.fNet->execReqResp();

    // Now S3's vote should succeed.
    s3.fTimer->invoke( timer_task_type::election_timer );
    for (size_t ii = 0; ii < 10; ++ii) {
        s3.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    s3.fTimer->invoke( timer_task_type::heartbeat_timer );
    for (size_t ii = 0; ii < 10; ++ii) {
        s3.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Removing S2 should be in the latest config.
    ptr<cluster_config> c_config = s3.raftServer->get_config();
    CHK_NULL(c_config->get_server(2).get());

    print_stats( pkgs );

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    s4.raftServer->shutdown();
    s5.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int removed_server_late_step_down_test() {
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

    // Remove s3 from leader.
    s1.raftServer->remove_srv( s3.getTestMgr()->get_srv_config()->get_id() );

    // Leave req/resp.
    s1.fNet->execReqResp();
    // Leave done, notify to peers, but except for S3.
    s1.fNet->execReqResp(s2_addr);
    // Notify new commit.
    s1.fNet->execReqResp(s2_addr);
    // Wait for bg commit for configuration change.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // S1 and S2: should see S1 and S2 only.
    // S3: should see everyone.
    for (auto& entry: pkgs) {
        RaftPkg* pkg = entry;
        std::vector< ptr<srv_config> > configs;
        pkg->raftServer->get_srv_config_all(configs);

        TestSuite::setInfo("id = %d", pkg->myId);
        if (pkg->myId != 3) {
            CHK_EQ(2, configs.size());
        } else {
            CHK_EQ(3, configs.size());
        }
    }

    // Removing server again should fail.
    ptr< cmd_result< ptr<buffer> > > ret =
        s1.raftServer->remove_srv( s3.getTestMgr()->get_srv_config()->get_id() );
    CHK_FALSE(ret->get_accepted());

    // More catch-up for to-be-removed server.
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    // Wait for bg commit for configuration change.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Now all servers should see S1 and S2 only.
    for (auto& entry: pkgs) {
        RaftPkg* pkg = entry;
        std::vector< ptr<srv_config> > configs;
        pkg->raftServer->get_srv_config_all(configs);

        TestSuite::setInfo("id = %d", pkg->myId);
        CHK_EQ(2, configs.size());
    }

    // Invoke election timer for S3, to make it step down.
    s3.fTimer->invoke( timer_task_type::election_timer );
    s3.fTimer->invoke( timer_task_type::election_timer );
    // Pending timer task should be zero in S3.
    CHK_Z( s3.fTimer->getNumPendingTasks() );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int remove_server_on_pending_configs_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Make some dummy configs by setting user ctx.
    s1.raftServer->set_user_ctx("a");
    s1.raftServer->set_user_ctx("aa");

    // Without commit & replication of above configs,
    // remove S2.
    s1.raftServer->remove_srv(2);

    // Make failure.
    s1.fNet->makeReqFailAll(s2_addr);
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    s1.fNet->makeReqFailAll(s2_addr);

    // Wait for bg commit for configuration change.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Adding server should succeed without error about duplicate ID.
    ptr< cmd_result< ptr<buffer> > > ret =
        s1.raftServer->add_srv( *s2.getTestMgr()->get_srv_config() );
    CHK_Z( ret->get_result_code() );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

static bool got_removed_from_cluster(int srv_id) {
    for (int removed_id: removed_servers) {
        if (removed_id == srv_id) return true;
    }
    return false;
}

int leaving_server_rejects_removal_commit_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    // S3 declines the first request whose commit index reaches `reject_from`.
    std::atomic<ulong> reject_from(std::numeric_limits<ulong>::max());
    std::atomic<bool> rejected(false);
    auto cb = [&](cb_func::Type type, cb_func::Param* param) -> cb_func::ReturnCode {
        if ( type == cb_func::Type::GotAppendEntryReqFromLeader &&
             param->myId == 3 ) {
            req_msg* req = (req_msg*)param->ctx;
            bool exp = false;
            if ( req->get_commit_idx() >= reject_from &&
                 rejected.compare_exchange_strong(exp, true) ) {
                return cb_func::ReturnCode::ReturnNull;
            }
        }
        return cb_default(type, param);
    };

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    removed_servers.clear();
    CHK_Z( launch_servers( pkgs, nullptr, false, cb ) );
    CHK_Z( make_group( pkgs ) );

    // The config that removes S3 goes to this index.
    ulong target_idx = s1.getTestMgr()->get_inmem_log_store()->next_slot();
    reject_from = target_idx;
    s1.raftServer->remove_srv(3);

    // Leave req/resp, then the config goes to S2 and S3.
    s1.fNet->execReqResp();
    // S2 accepts it and S1 commits it, while the request to S3 is pending.
    s1.fNet->execReqResp(s2_addr);
    CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );

    // S3 accepts the config without its commit, then S1 sends the commit.
    s1.fNet->execReqResp(s3_addr);
    CHK_GT( target_idx, s3.raftServer->get_target_committed_log_idx() );

    // S3 declines the request with the commit, its response is past the config.
    s1.fNet->execReqResp(s3_addr);
    CHK_TRUE( rejected );
    bool kept_after_reject =
        s1.fNet->getSrvToLeave(s1.raftServer.get()) != nullptr;

    // The next heartbeat delivers the commit to S3.
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    s1.fNet->execReqResp(s3_addr);
    s1.fNet->execReqResp(s2_addr);
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // S3 has applied the config that removes it.
    std::vector< ptr<srv_config> > s3_configs;
    s3.raftServer->get_srv_config_all(s3_configs);
    CHK_EQ( 2, s3_configs.size() );
    CHK_TRUE( got_removed_from_cluster(s3.myId) );
    CHK_TRUE( kept_after_reject );
    CHK_NULL( s1.fNet->getSrvToLeave(s1.raftServer.get()).get() );
    CHK_NULL( s1.fNet->getPeer(s1.raftServer.get(), 3).get() );
    for (RaftPkg* pkg: {&s1, &s2}) {
        std::vector< ptr<srv_config> > configs;
        pkg->raftServer->get_srv_config_all(configs);
        TestSuite::setInfo("id = %d", pkg->myId);
        CHK_EQ(2, configs.size());
    }

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

static int drain_peer(RaftPkg& leader, const std::string& ep, size_t max_steps) {
    for (size_t steps = 0; steps < max_steps; ++steps) {
        bool delivered = leader.fNet->delieverReqTo(ep);
        bool handled = leader.fNet->handleRespFrom(ep);
        if (!delivered && !handled) return (int)steps;
    }
    return -1;
}

int leaving_server_early_ack_in_stream_mode_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    removed_servers.clear();
    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (RaftPkg* pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        if (pp->myId == 1) {
            param.max_log_gap_in_stream_ = 3;
        }
        pp->raftServer->update_params(param);
    }

    // S3 is replicated in stream mode.
    std::string test_msg = "test";
    ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
    msg->put(test_msg);
    s1.raftServer->append_entries( {msg} );
    CHK_GT( drain_peer(s1, s2_addr, 100), -1 );
    CHK_GT( drain_peer(s1, s3_addr, 100), -1 );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_GT( s1.fNet->getPeer(s1.raftServer.get(), 3)->get_last_streamed_log_idx(),
            0 );
    CHK_FALSE( s1.fNet->isPeerBusy(s1.raftServer.get(), 3) );

    // The config that removes S3 goes to this index.
    ulong target_idx = s1.getTestMgr()->get_inmem_log_store()->next_slot();
    s1.raftServer->remove_srv(3);

    // Leave req/resp, then the config goes to S2 and S3.
    s1.fNet->execReqResp(s3_addr);
    // S2 accepts it, S1 commits it and streams the commit to S3.
    s1.fNet->execReqResp(s2_addr);
    CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );

    // Two requests to S3 are in flight, the first one without the commit.
    CHK_EQ( 2, s1.fNet->getNumPendingReqs(s3_addr) );
    CHK_GT( target_idx, s1.fNet->getFirstPendingReq(s3_addr)->get_commit_idx() );

    // S3 acknowledges the first one: it does not have the commit yet.
    s1.fNet->delieverReqTo(s3_addr);
    s1.fNet->handleRespFrom(s3_addr);
    CHK_GT( target_idx, s3.raftServer->get_target_committed_log_idx() );
    CHK_NONNULL( s1.fNet->getSrvToLeave(s1.raftServer.get()).get() );
    CHK_NONNULL( s1.fNet->getPeer(s1.raftServer.get(), 3).get() );

    // S3 acknowledges the commit.
    s1.fNet->execReqResp(s3_addr);
    CHK_GT( drain_peer(s1, s2_addr, 100), -1 );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    CHK_NULL( s1.fNet->getSrvToLeave(s1.raftServer.get()).get() );
    CHK_NULL( s1.fNet->getPeer(s1.raftServer.get(), 3).get() );
    std::vector< ptr<srv_config> > s3_configs;
    s3.raftServer->get_srv_config_all(s3_configs);
    CHK_EQ( 2, s3_configs.size() );
    CHK_TRUE( got_removed_from_cluster(s3.myId) );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

static int wait_for_join(RaftPkg& s1,
                         RaftPkg& s2,
                         const std::vector<RaftPkg*>& pkgs)
{
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    std::vector< ptr<srv_config> > s2_configs;
    for (size_t ii = 0; ii < 5; ++ii) {
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        s1.fNet->execReqResp();
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

        s2_configs.clear();
        s2.raftServer->get_srv_config_all(s2_configs);
        if (s1.raftServer->get_srv_config(2) && s2_configs.size() == 2) break;
    }
    CHK_NONNULL( s1.raftServer->get_srv_config(2).get() );
    CHK_EQ( 2, s2_configs.size() );
    return 0;
}

int retry_join_after_rpc_error_test(bool log_sync) {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2};

    raft_params params;
    params.with_election_timeout_lower(0);
    params.with_election_timeout_upper(10000);
    params.with_hb_interval(5000);
    params.with_client_req_timeout(1000000);
    params.with_reserved_log_items(0);
    params.with_snapshot_enabled(0);
    params.with_log_sync_stopping_gap(1);

    bool join_failed = false;
    auto callback = [&](cb_func::Type type, cb_func::Param* param) {
        if (type == cb_func::Type::ServerJoinFailed) {
            join_failed = true;
            return cb_func::ReturnCode::Ok;
        }
        return cb_default(type, param);
    };
    CHK_Z( launch_servers( pkgs, &params, false, callback ) );

    // A failed join or log sync request is retried only while the peer's
    // backoff is below `max_hb_interval()`, which the election timeout above
    // makes equal to the heartbeat interval (no retry at all).
    raft_params s1_params = s1.raftServer->get_current_params();
    s1_params.with_election_timeout_lower(20000);
    s1_params.with_election_timeout_upper(30000);
    s1.raftServer->update_params(s1_params);

    if (log_sync) {
        // Committed entries S2 lacks: the join is followed by a log sync.
        for (size_t ii = 0; ii < 5; ++ii) {
            std::string test_msg = "test" + std::to_string(ii);
            ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
            msg->put(test_msg);
            ptr< cmd_result< ptr<buffer> > > ret =
                s1.raftServer->append_entries( {msg} );
            CHK_TRUE( ret->get_accepted() );
        }
        CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );
    }

    CHK_TRUE( s1.raftServer->add_srv( *s2.getTestMgr()->get_srv_config() )
                  ->get_accepted() );
    ptr<peer> joiner = s1.fNet->getServerToJoin(s1.raftServer.get());
    CHK_NONNULL( joiner.get() );
    if (log_sync) {
        // Join req/resp.
        CHK_TRUE( s1.fNet->execReqResp(s2_addr) );
    }
    int type = log_sync ? msg_type::sync_log_request
                        : msg_type::join_cluster_request;
    CHK_EQ( 1, s1.fNet->getNumPendingReqs(s2_addr) );
    CHK_EQ( type, (int)s1.fNet->getFirstPendingReq(s2_addr)->get_type() );

    // One transient error: the request is scheduled for a retry.
    CHK_TRUE( s1.fNet->makeReqFail(s2_addr) );
    CHK_EQ( 1, s1.fTimer->getNumPendingTasks(0) );
    CHK_FALSE( join_failed );
    CHK_TRUE( joiner == s1.fNet->getServerToJoin(s1.raftServer.get()) );
    CHK_EQ( 0, s1.fNet->getNumPendingReqs(s2_addr) );

    // The retry fires; the network is healthy again.
    s1.fTimer->invoke(0);
    _msg( "after the retry: %zu pending reqs to S2, joiner busy %d, "
          "join failed %d\n",
          s1.fNet->getNumPendingReqs(s2_addr),
          (int)joiner->is_busy(), (int)join_failed );

    // The retried request is sent.
    CHK_EQ( 1, s1.fNet->getNumPendingReqs(s2_addr) );
    CHK_EQ( type, (int)s1.fNet->getFirstPendingReq(s2_addr)->get_type() );

    // Its response releases the peer.
    CHK_TRUE( s1.fNet->delieverReqTo(s2_addr) );
    CHK_TRUE( s1.fNet->handleRespFrom(s2_addr) );
    CHK_FALSE( joiner->is_busy() );

    CHK_Z( wait_for_join(s1, s2, pkgs) );
    CHK_FALSE( join_failed );
    if (log_sync) {
        CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    }

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int retry_join_before_client_cleanup_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2};

    CHK_Z( launch_servers( pkgs ) );

    // Make `max_hb_interval()` larger than the heartbeat interval,
    // so that a failed join request is retried.
    raft_params s1_params = s1.raftServer->get_current_params();
    s1_params.with_election_timeout_lower(20000);
    s1_params.with_election_timeout_upper(30000);
    s1.raftServer->update_params(s1_params);

    CHK_TRUE( s1.raftServer->add_srv( *s2.getTestMgr()->get_srv_config() )
                  ->get_accepted() );
    CHK_EQ( 1, s1.fNet->getNumPendingReqs(s2_addr) );

    // The retry fires inside the error callback, before the failed client
    // is dropped.
    s1.fTimer->invokeOnSchedule(0);
    CHK_TRUE( s1.fNet->makeReqFail(s2_addr) );
    CHK_EQ( 0, s1.fTimer->getNumPendingTasks(0) );

    // The response to the retried request is not dropped as stale.
    CHK_EQ( 1, s1.fNet->getNumPendingReqs(s2_addr) );
    CHK_TRUE( s1.fNet->delieverReqTo(s2_addr) );
    CHK_TRUE( s1.fNet->handleRespFrom(s2_addr) );
    CHK_Z( wait_for_join(s1, s2, pkgs) );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int retry_join_without_client_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2};

    bool join_failed = false;
    auto callback = [&](cb_func::Type type, cb_func::Param* param) {
        if (type == cb_func::Type::ServerJoinFailed) {
            join_failed = true;
            return cb_func::ReturnCode::Ok;
        }
        return cb_default(type, param);
    };
    CHK_Z( launch_servers( pkgs, nullptr, false, callback ) );

    // Make `max_hb_interval()` larger than the heartbeat interval,
    // so that a failed join request is retried.
    raft_params s1_params = s1.raftServer->get_current_params();
    s1_params.with_election_timeout_lower(20000);
    s1_params.with_election_timeout_upper(30000);
    s1.raftServer->update_params(s1_params);

    CHK_TRUE( s1.raftServer->add_srv( *s2.getTestMgr()->get_srv_config() )
                  ->get_accepted() );
    CHK_EQ( 1, s1.fNet->getNumPendingReqs(s2_addr) );

    CHK_TRUE( s1.fNet->makeReqFail(s2_addr) );
    CHK_EQ( 1, s1.fTimer->getNumPendingTasks(0) );
    CHK_FALSE( join_failed );

    // No client can be created for S2 when the retry fires.
    f_base->removeNetwork(s2_addr);
    s1.fTimer->invoke(0);

    // The join ends instead of waiting for a request that was never sent.
    CHK_TRUE( join_failed );
    CHK_NULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );

    // S2 can be added again at once.
    f_base->addNetwork(s2.fNet);
    CHK_Z( s1.raftServer->add_srv( *s2.getTestMgr()->get_srv_config() )
               ->get_result_code() );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int join_failure_keeps_config_changing_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};
    std::vector<RaftPkg*> group = {&s1, &s2};

    bool join_failed = false;
    auto callback = [&](cb_func::Type type, cb_func::Param* param) {
        if (type == cb_func::Type::ServerJoinFailed) {
            join_failed = true;
            return cb_func::ReturnCode::Ok;
        }
        return cb_default(type, param);
    };
    CHK_Z( launch_servers( pkgs, nullptr, false, callback ) );
    CHK_Z( make_group( group ) );

    // Keeper's default timeouts.
    raft_params s1_params = s1.raftServer->get_current_params();
    s1_params.with_hb_interval(500);
    s1_params.with_election_timeout_lower(1000);
    s1_params.with_election_timeout_upper(2000);
    s1.raftServer->update_params(s1_params);

    CHK_TRUE( s1.raftServer->add_srv( *s3.getTestMgr()->get_srv_config() )
                  ->get_accepted() );
    ptr<peer> joiner = s1.fNet->getServerToJoin(s1.raftServer.get());
    CHK_NONNULL( joiner.get() );
    CHK_EQ( 1, s1.fNet->getNumPendingReqs(s3_addr) );

    // A config change that is not committed yet.
    CHK_EQ( raft_server::PrioritySetResult::SET,
            s1.raftServer->set_priority(2, 50) );
    CHK_TRUE( s1.fNet->isConfigChanging(s1.raftServer.get()) );

    // Every join request fails, until S1 gives up: two retries, scheduled
    // 600 and 700 ms after the failure before them.
    std::vector<int32> retry_delays;
    while (true) {
        CHK_TRUE( s1.fNet->makeReqFail(s3_addr) );
        if (join_failed) break;
        CHK_EQ( 1, s1.fTimer->getNumPendingTasks(0) );
        retry_delays.push_back( s1.fTimer->getLastScheduleDelay() );
        s1.fTimer->invoke(0);
        CHK_EQ( 1, s1.fNet->getNumPendingReqs(s3_addr) );
        CHK_GT( 10, retry_delays.size() );
    }
    CHK_EQ( 2, retry_delays.size() );
    CHK_EQ( 600, retry_delays[0] );
    CHK_EQ( 700, retry_delays[1] );
    CHK_NULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );

    // The priority change still blocks other config changes.
    CHK_TRUE( s1.fNet->isConfigChanging(s1.raftServer.get()) );
    CHK_EQ( cmd_result_code::CONFIG_CHANGING,
            s1.raftServer->add_srv( *s3.getTestMgr()->get_srv_config() )
                ->get_result_code() );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

}  // namespace failure_test;
using namespace failure_test;

int main(int argc, char** argv) {
    TestSuite ts(argc, argv);

    ts.options.printTestMessage = true;

    // Disable reconnection timer for deterministic test.
    debugging_options::get_instance().disable_reconn_backoff_ = true;

    ts.doTest( "simple conflict test",
               simple_conflict_test );

    ts.doTest( "remove not responding server with quorum test",
               rmv_not_resp_srv_wq_test,
               TestRange<bool>({false, true}) );

    ts.doTest( "force log compaction test",
               force_log_compaction_test );

    ts.doTest( "uncommitted config for new leader test",
               uncommitted_conf_new_leader_test );

    ts.doTest( "removed server late step down test",
               removed_server_late_step_down_test );

    ts.doTest( "remove server on pending configs test",
               remove_server_on_pending_configs_test );

    ts.doTest( "leaving server rejects removal commit test",
               leaving_server_rejects_removal_commit_test );

    ts.doTest( "leaving server early ack in stream mode test",
               leaving_server_early_ack_in_stream_mode_test );

    ts.doTest( "retry join after rpc error test",
               retry_join_after_rpc_error_test,
               TestRange<bool>({false, true}) );

    ts.doTest( "retry join before client cleanup test",
               retry_join_before_client_cleanup_test );

    ts.doTest( "retry join without client test",
               retry_join_without_client_test );

    ts.doTest( "join failure keeps config changing test",
               join_failure_keeps_config_changing_test );

    return 0;
}

