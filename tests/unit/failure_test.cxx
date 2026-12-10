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
#include "handle_custom_notification.hxx"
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

// Sends a custom notification of the given type, term and context from `from`
// to `to`, the way `create_out_of_log_range_req` does. With `parse_fails`,
// processing must throw `std::overflow_error`, which `rpc_session` would catch.
static int send_custom_notification(RaftPkg& from,
                                    RaftPkg& to,
                                    custom_notification_msg::type type,
                                    ulong term,
                                    ptr<buffer> ctx,
                                    bool parse_fails = false)
{
    custom_notification_msg msg(type);
    msg.ctx_ = ctx;

    ptr<req_msg> req = cs_new<req_msg>(term,
                                       msg_type::custom_notification_request,
                                       from.myId,
                                       to.myId,
                                       0,
                                       from.raftServer->get_last_log_idx(),
                                       from.raftServer->get_committed_log_idx());
    req->log_entries().push_back(
        cs_new<log_entry>(0, msg.serialize(), log_val_type::custom));

    bool responded = false;
    rpc_handler handler = [&](ptr<resp_msg>& resp, ptr<rpc_exception>&) {
        responded = resp != nullptr;
    };
    ptr<FakeClient> client = from.fNet->findClient(to.myEndpoint);
    CHK_NONNULL( client.get() );
    CHK_EQ( 0, from.fNet->getNumPendingReqs(to.myEndpoint) );
    client->send(req, handler);
    if (parse_fails) {
        bool thrown = false;
        try {
            from.fNet->delieverReqTo(to.myEndpoint);
        } catch (const std::overflow_error&) {
            thrown = true;
        }
        CHK_TRUE( thrown );
        // A request whose processing threw stays queued.
        CHK_TRUE( from.fNet->makeReqFail(to.myEndpoint) );
        CHK_FALSE( responded );
        return 0;
    }
    CHK_TRUE( from.fNet->delieverReqTo(to.myEndpoint) );
    CHK_TRUE( from.fNet->handleRespFrom(to.myEndpoint) );
    CHK_TRUE( responded );
    return 0;
}

// Returns a copy of `buf` without its last byte.
static ptr<buffer> drop_last_byte(ptr<buffer> buf) {
    ptr<buffer> ret = buffer::alloc(buf->size() - 1);
    memcpy(ret->data_begin(), buf->data_begin(), ret->size());
    return ret;
}

int custom_notification_context_test() {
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

    ulong term = s2.raftServer->get_term();
    CHK_EQ( s1.myId, s2.raftServer->get_leader() );

    const custom_notification_msg::type OOL =
        custom_notification_msg::out_of_log_range_warning;
    out_of_log_msg ool_msg;
    ool_msg.start_idx_of_leader_ = 1;
    ptr<buffer> ctx = ool_msg.serialize();

    // Without a context, the warning is answered and ignored, even with a newer term.
    CHK_Z( send_custom_notification(s1, s2, OOL, term + 1, nullptr) );
    CHK_FALSE( s2.fNet->isServerOutOfLogRange(s2.raftServer.get()) );
    CHK_EQ( term, s2.raftServer->get_term() );
    CHK_EQ( s1.myId, s2.raftServer->get_leader() );

    // A context one byte short fails to parse before the warning changes anything.
    CHK_Z( send_custom_notification(s1, s2, OOL, term + 1, drop_last_byte(ctx), true) );
    CHK_FALSE( s2.fNet->isServerOutOfLogRange(s2.raftServer.get()) );
    CHK_EQ( term, s2.raftServer->get_term() );
    CHK_EQ( s1.myId, s2.raftServer->get_leader() );

    // The same for a backpressure request to the leader: a context with only
    // the version byte fails to parse before the newer term steps it down.
    slow_member_backpressure_msg bp_msg(true);
    CHK_Z( send_custom_notification(s2, s1,
                                    custom_notification_msg::set_slow_member_backpressure,
                                    term + 1, drop_last_byte(bp_msg.serialize()), true) );
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_EQ( term, s1.raftServer->get_term() );

    // The warning with its context and a newer term is handled.
    CHK_Z( send_custom_notification(s1, s2, OOL, term + 1, ctx) );
    CHK_TRUE( s2.fNet->isServerOutOfLogRange(s2.raftServer.get()) );
    CHK_EQ( term + 1, s2.raftServer->get_term() );

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

// A leader's request reaches S2 with a config entry one byte short. S2 must
// store nothing of it, and take the entries the leader sends again.
int corrupted_config_entry_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    // No snapshot, so the leader keeps both entries in its log.
    raft_params params;
    params.with_election_timeout_lower(0);
    params.with_election_timeout_upper(10000);
    params.with_hb_interval(5000);
    params.with_client_req_timeout(1000000);
    params.with_reserved_log_items(0);
    params.with_snapshot_enabled(0);
    params.with_log_sync_stopping_gap(1);
    CHK_Z( launch_servers( pkgs, &params ) );
    CHK_Z( make_group( pkgs ) );

    // Two config entries. The first request to S2 fails, so after S3 has
    // made them committed the leader sends both to S2 in one request.
    s1.raftServer->set_user_ctx("a");
    s1.raftServer->set_user_ctx("b");
    CHK_TRUE( s1.fNet->makeReqFail(s2.myEndpoint) );
    for (int ii = 0; ii < 10 && s1.fNet->getNumPendingReqs(s3.myEndpoint); ++ii) {
        CHK_TRUE( s1.fNet->execReqResp(s3.myEndpoint) );
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_EQ( std::string("b"), s1.raftServer->get_user_ctx() );

    ulong last_idx = s2.raftServer->get_last_log_idx();
    ulong committed_idx = s2.raftServer->get_committed_log_idx();
    ulong target_committed_idx = s2.raftServer->get_target_committed_log_idx();
    std::string ctx = s2.raftServer->get_user_ctx();

    // The leader's next request to S2 has no entries and is declined.
    CHK_TRUE( s1.fNet->execReqResp(s2.myEndpoint) );
    ptr<req_msg> req = s1.fNet->getFirstPendingReq(s2.myEndpoint);
    CHK_NONNULL( req.get() );
    CHK_EQ( (int)msg_type::append_entries_request, (int)req->get_type() );
    CHK_EQ( last_idx, req->get_last_log_idx() );
    CHK_EQ( 2, req->log_entries().size() );
    CHK_GTEQ( req->get_commit_idx(), last_idx + 2 );
    ptr<log_entry> conf = req->log_entries()[1];
    CHK_EQ( (int)log_val_type::conf, (int)conf->get_val_type() );
    req->log_entries()[1] = cs_new<log_entry>( conf->get_term(),
                                               drop_last_byte(conf->get_buf_ptr()),
                                               log_val_type::conf );

    bool thrown = false;
    try {
        s1.fNet->delieverReqTo(s2.myEndpoint);
    } catch (const std::overflow_error&) {
        thrown = true;
    }
    CHK_TRUE( thrown );
    // S2 stored and committed nothing, not even the intact first entry.
    CHK_EQ( last_idx, s2.raftServer->get_last_log_idx() );
    CHK_EQ( committed_idx, s2.raftServer->get_committed_log_idx() );
    CHK_EQ( target_committed_idx, s2.raftServer->get_target_committed_log_idx() );
    CHK_FALSE( s2.fNet->isConfigChanging(s2.raftServer.get()) );
    CHK_EQ( ctx, s2.raftServer->get_user_ctx() );

    // The request stays queued. It fails, and the leader sends the entries
    // again, intact this time.
    CHK_TRUE( s1.fNet->makeReqFail(s2.myEndpoint) );
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    for (int ii = 0; ii < 10 && s1.fNet->getNumPendingReqs(s2.myEndpoint); ++ii) {
        CHK_TRUE( s1.fNet->execReqResp(s2.myEndpoint) );
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_EQ( last_idx + 2, s2.raftServer->get_last_log_idx() );
    CHK_EQ( std::string("b"), s2.raftServer->get_user_ctx() );

    s1.fNet->makeReqFailAll(s2.myEndpoint);
    s1.fNet->makeReqFailAll(s3.myEndpoint);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    f_base->destroy();

    return 0;
}

// A new leader's config entry reaches S1 one byte short, and it must replace
// an uncommitted entry of S1. S1 must roll back nothing, and take the entry
// when the leader sends it again.
int corrupted_config_entry_rollback_test() {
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
    CHK_Z( launch_servers( pkgs, &custom_params ) );
    CHK_Z( make_group( pkgs ) );

    for (RaftPkg* pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    // S1 appends an entry that reaches neither S2 nor S3.
    ulong old_term = s1.raftServer->get_term();
    std::string test_msg = "old";
    ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
    msg->put(test_msg);
    CHK_TRUE( s1.raftServer->append_entries( {msg} )->get_accepted() );
    s1.fNet->makeReqFailAll( s2_addr );
    s1.fNet->makeReqFailAll( s3_addr );
    ulong idx = s1.raftServer->get_last_log_idx();
    CHK_EQ( idx - 1, s2.raftServer->get_last_log_idx() );

    // S2 wins the next term with the vote of S3, and appends its config at
    // the same index.
    s2.fTimer->invoke( timer_task_type::election_timer );
    s3.fTimer->invoke( timer_task_type::election_timer );
    for (int ii = 0; ii < 10 && !s2.raftServer->is_leader(); ++ii) {
        CHK_TRUE( s2.fNet->execReqResp( s3_addr ) );
    }
    CHK_TRUE( s2.raftServer->is_leader() );
    CHK_EQ( idx, s2.raftServer->get_last_log_idx() );
    s2.fNet->makeReqFailAll( s1_addr );
    s3.fNet->makeReqFailAll( s1_addr );
    s3.fNet->makeReqFailAll( s2_addr );

    // The leader's first request to S1 with entries.
    s2.fTimer->invoke( timer_task_type::heartbeat_timer );
    ptr<req_msg> req = s2.fNet->getFirstPendingReq( s1_addr );
    for (int ii = 0; ii < 10 && req && req->log_entries().empty(); ++ii) {
        CHK_TRUE( s2.fNet->execReqResp( s1_addr ) );
        req = s2.fNet->getFirstPendingReq( s1_addr );
    }
    CHK_NONNULL( req.get() );
    CHK_EQ( (int)msg_type::append_entries_request, (int)req->get_type() );
    CHK_EQ( idx - 1, req->get_last_log_idx() );
    CHK_EQ( 1, req->log_entries().size() );
    ptr<log_entry> conf = req->log_entries()[0];
    CHK_EQ( (int)log_val_type::conf, (int)conf->get_val_type() );
    req->log_entries()[0] = cs_new<log_entry>( conf->get_term(),
                                               drop_last_byte(conf->get_buf_ptr()),
                                               log_val_type::conf );

    bool thrown = false;
    try {
        s2.fNet->delieverReqTo( s1_addr );
    } catch (const std::overflow_error&) {
        thrown = true;
    }
    CHK_TRUE( thrown );
    // S1 rolled back nothing, and still has its own entry.
    CHK_Z( s1.getTestSm()->getRollbackIdxs().size() );
    CHK_EQ( idx, s1.raftServer->get_last_log_idx() );
    CHK_EQ( old_term, s1.getTestMgr()->load_log_store()->term_at(idx) );

    // The request stays queued. It fails, and the leader sends the entry
    // again, intact this time.
    CHK_TRUE( s2.fNet->makeReqFail( s1_addr ) );
    s2.fTimer->invoke( timer_task_type::heartbeat_timer );
    for (int ii = 0; ii < 10 && s2.fNet->getNumPendingReqs( s1_addr ); ++ii) {
        CHK_TRUE( s2.fNet->execReqResp( s1_addr ) );
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    const std::list<uint64_t> r_idxs = s1.getTestSm()->getRollbackIdxs();
    CHK_EQ( 1, r_idxs.size() );
    CHK_EQ( idx, r_idxs.front() );
    CHK_EQ( s2.raftServer->get_term(),
            s1.getTestMgr()->load_log_store()->term_at(idx) );
    CHK_EQ( (int)log_val_type::conf,
            (int)s1.getTestMgr()->load_log_store()->entry_at(idx)->get_val_type() );

    s2.fNet->makeReqFailAll( s1_addr );
    s2.fNet->makeReqFailAll( s3_addr );
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    f_base->destroy();

    return 0;
}

// A leader that would roll back committed logs of S2 sends its config entry
// one byte short. S2 must still reject the leader for its term.
int corrupted_config_entry_committed_rollback_test() {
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
    CHK_Z( launch_servers( pkgs, &custom_params, false, callback ) );
    CHK_Z( make_group( pkgs ) );

    for (RaftPkg* pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    // S1 commits logs with S2 only.
    uint64_t s3_last_idx = s3.raftServer->get_last_log_idx();
    for (size_t ii = 0; ii < 3; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        CHK_TRUE( s1.raftServer->append_entries( {msg} )->get_accepted() );
    }
    uint64_t s1_last_idx = s1.raftServer->get_last_log_idx();
    for (size_t ii = 0;
         ii < 10 && s2.raftServer->get_committed_log_idx() < s1_last_idx;
         ++ii) {
        s1.fNet->execReqResp( s2_addr );
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }
    s1.fNet->makeReqFailAll( s3_addr );
    uint64_t s2_last_idx = s2.raftServer->get_last_log_idx();
    uint64_t s2_commit_idx = s2.raftServer->get_committed_log_idx();
    CHK_EQ( s3_last_idx + 3, s2_commit_idx );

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

    // S3's first append to S2 would roll back committed logs, and its config
    // entry is one byte short.
    s3.fTimer->invoke( timer_task_type::heartbeat_timer );
    s3.fNet->makeReqFailAll( s1_addr );
    ptr<req_msg> req = s3.fNet->getFirstPendingReq( s2_addr );
    CHK_NONNULL( req.get() );
    CHK_EQ( (int)msg_type::append_entries_request, (int)req->get_type() );
    CHK_EQ( s3_last_idx, req->get_last_log_idx() );
    CHK_EQ( 1, req->log_entries().size() );
    ptr<log_entry> conf = req->log_entries()[0];
    CHK_EQ( (int)log_val_type::conf, (int)conf->get_val_type() );
    req->log_entries()[0] = cs_new<log_entry>( conf->get_term(),
                                               drop_last_byte(conf->get_buf_ptr()),
                                               log_val_type::conf );

    bool thrown = false;
    try {
        s3.fNet->delieverReqTo( s2_addr );
    } catch (const std::overflow_error&) {
        thrown = true;
    }
    CHK_FALSE( thrown );
    CHK_EQ( 1, num_rejections );
    CHK_EQ( s2_last_idx, s2.raftServer->get_last_log_idx() );
    CHK_EQ( s2_commit_idx, s2.raftServer->get_committed_log_idx() );
    ptr<resp_msg> resp = s3.fNet->getFirstPendingResp( s2_addr );
    CHK_NONNULL( resp.get() );
    CHK_FALSE( resp->get_accepted() );
    CHK_TRUE( s3.fNet->handleRespFrom( s2_addr ) );

    // S2 denies the later requests of this term before that check.
    s3.fTimer->invoke( timer_task_type::heartbeat_timer );
    s3.fNet->makeReqFailAll( s1_addr );
    for (int ii = 0; ii < 10 && s3.fNet->getNumPendingReqs( s2_addr ); ++ii) {
        CHK_TRUE( s3.fNet->execReqResp( s2_addr ) );
    }
    CHK_EQ( 1, num_rejections );
    CHK_EQ( s2_last_idx, s2.raftServer->get_last_log_idx() );

    s3.fNet->makeReqFailAll( s1_addr );
    s3.fNet->makeReqFailAll( s2_addr );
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

// S1 leads S2 and S3, which have committed S1's log up to `b`.
// `joiners` are launched, but not added to the group.
static int start_group_for_leave_test(const std::vector<RaftPkg*>& pkgs, uint64_t& b,
                                      const std::vector<RaftPkg*>& joiners = {}) {
    RaftPkg& s1 = *pkgs[0];
    std::vector<RaftPkg*> all = pkgs;
    all.insert(all.end(), joiners.begin(), joiners.end());

    raft_params params;
    params.with_election_timeout_lower(0);
    params.with_election_timeout_upper(10000);
    params.with_hb_interval(5000);
    params.with_client_req_timeout(1000000);
    params.with_reserved_log_items(0);
    params.with_snapshot_enabled(0);
    params.with_log_sync_stopping_gap(1);
    CHK_Z( launch_servers(all, &params) );
    CHK_Z( make_group(pkgs) );

    for (RaftPkg* pp: all) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    for (size_t ii = 0; ii < 3; ++ii) {
        std::string msg_str = "base" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(msg_str.size() + 1);
        msg->put(msg_str);
        s1.raftServer->append_entries( {msg} );
    }
    b = s1.raftServer->get_last_log_idx();
    for (size_t ii = 0; ii < 10; ++ii) {
        bool done = true;
        for (RaftPkg* pp: pkgs) {
            if (pp->raftServer->get_target_committed_log_idx() < b) done = false;
        }
        if (done) break;
        if (!s1.fNet->getNumPendingReqs(pkgs[1]->myEndpoint)) {
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        }
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    for (RaftPkg* pp: pkgs) {
        CHK_EQ( b, pp->raftServer->get_committed_log_idx() );
        if (pp != &s1) CHK_OK( pp->getTestSm()->isSame( *s1.getTestSm() ) );
    }
    return 0;
}

// S1 resigns, and S2 is elected in the next term with S1's vote only.
static int elect_s2_without_s3(RaftPkg& s1, RaftPkg& s2, RaftPkg& s3,
                               uint64_t b, bool replicate_to_s1)
{
    uint64_t t1 = s1.raftServer->get_term();
    s1.raftServer->yield_leadership(true);
    CHK_FALSE( s1.raftServer->is_leader() );

    s2.fTimer->invoke( timer_task_type::election_timer );
    // Pre-vote, then vote, to S1.
    for (size_t ii = 0; ii < 5 && !s2.raftServer->is_leader(); ++ii) {
        s2.fNet->execReqResp(s1.myEndpoint);
    }
    s2.fNet->makeReqFailAll(s3.myEndpoint);

    uint64_t t2 = s2.raftServer->get_term();
    CHK_TRUE( s2.raftServer->is_leader() );
    CHK_GT( t2, t1 );
    CHK_EQ( t2, s1.raftServer->get_term() );
    CHK_EQ( b, s1.raftServer->get_last_log_idx() );
    CHK_EQ( b + 1, s2.raftServer->get_last_log_idx() );

    if (replicate_to_s1) {
        for (size_t ii = 0; ii < 5 && s1.raftServer->get_last_log_idx() <= b; ++ii) {
            if (!s2.fNet->getNumPendingReqs(s1.myEndpoint)) {
                s2.fTimer->invoke( timer_task_type::heartbeat_timer );
            }
            s2.fNet->execReqResp(s1.myEndpoint);
        }
        CHK_EQ( b + 1, s1.raftServer->get_last_log_idx() );
    }
    return 0;
}

// S2 commits client write "x" with S1 and S3; S1 must then match S2 from `b + 1` on.
static int check_s1_follows_s2(const std::vector<RaftPkg*>& pkgs, uint64_t b) {
    RaftPkg& s1 = *pkgs[0];
    RaftPkg& s2 = *pkgs[1];
    RaftPkg& s3 = *pkgs[2];

    ptr<buffer> msg = buffer::alloc(2);
    msg->put("x");
    s2.raftServer->append_entries( {msg} );
    uint64_t last = s2.raftServer->get_last_log_idx();
    for (size_t ii = 0; ii < 20; ++ii) {
        if ( s1.raftServer->get_target_committed_log_idx() >= last &&
             s3.raftServer->get_target_committed_log_idx() >= last ) break;
        for (RaftPkg* ff: {&s1, &s3}) {
            if (!s2.fNet->getNumPendingReqs(ff->myEndpoint)) {
                s2.fTimer->invoke( timer_task_type::heartbeat_timer );
            }
            s2.fNet->execReqResp(ff->myEndpoint);
        }
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    TestSuite::Msg mm;
    for (RaftPkg* pp: pkgs) {
        ptr<inmem_log_store> ls = pp->getTestMgr()->get_inmem_log_store();
        mm << pp->myEndpoint << ": last idx " << pp->raftServer->get_last_log_idx()
           << ", commit " << pp->raftServer->get_committed_log_idx()
           << ", servers " << pp->raftServer->get_config()->get_servers().size()
           << ", x at " << pp->getTestSm()->isCommitted("x") << ", entries";
        for (uint64_t ii = b + 1; ii < ls->next_slot(); ++ii) {
            ptr<log_entry> le = ls->entry_at(ii);
            mm << " " << ii << ":" << le->get_term() << ":"
               << (le->get_val_type() == log_val_type::conf ? "conf" : "app");
        }
        mm << std::endl;
    }

    CHK_EQ( last, s2.raftServer->get_committed_log_idx() );
    CHK_GT( s3.getTestSm()->isCommitted("x"), 0 );
    CHK_OK( s3.getTestSm()->isSame( *s2.getTestSm() ) );

    CHK_NONNULL( s1.raftServer->get_config()->get_server(3).get() );
    CHK_GT( s1.getTestSm()->isCommitted("x"), 0 );
    CHK_OK( s1.getTestSm()->isSame( *s2.getTestSm() ) );
    CHK_EQ( last, s1.raftServer->get_last_log_idx() );
    for (uint64_t ii = b + 1; ii <= last; ++ii) {
        ptr<log_entry> e1 = s1.getTestMgr()->get_inmem_log_store()->entry_at(ii);
        ptr<log_entry> e2 = s2.getTestMgr()->get_inmem_log_store()->entry_at(ii);
        TestSuite::setInfo("log idx %zu", (size_t)ii);
        CHK_EQ( e2->get_term(), e1->get_term() );
        CHK_EQ( (int)e2->get_val_type(), (int)e1->get_val_type() );
        CHK_EQ( e2->get_buf().size(), e1->get_buf().size() );
        CHK_Z( memcmp( e1->get_buf().data_begin(),
                       e2->get_buf().data_begin(),
                       e1->get_buf().size() ) );
    }
    return 0;
}

static void fail_pending_requests(const std::vector<RaftPkg*>& pkgs) {
    for (RaftPkg* src: pkgs) {
        for (RaftPkg* dst: pkgs) {
            if (src == dst || !src->fNet->findClient(dst->myEndpoint)) continue;
            src->fNet->makeReqFailAll(dst->myEndpoint);
        }
    }
}

int deposed_leader_ignores_leave_response_test(bool after_new_leader_entry) {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    uint64_t b = 0;
    CHK_Z( start_group_for_leave_test(pkgs, b) );

    CHK_TRUE( s1.raftServer->remove_srv(3)->get_accepted() );
    ptr<req_msg> leave_req = s1.fNet->getFirstPendingReq(s3.myEndpoint);
    CHK_NONNULL( leave_req.get() );
    CHK_EQ( (int)msg_type::leave_cluster_request, (int)leave_req->get_type() );

    // S3 accepts to leave, and its response is held.
    CHK_TRUE( s1.fNet->delieverReqTo(s3.myEndpoint) );
    CHK_EQ( 1, s1.fNet->getNumPendingResps(s3.myEndpoint) );

    CHK_Z( elect_s2_without_s3(s1, s2, s3, b, after_new_leader_entry) );
    uint64_t x0 = s1.raftServer->get_last_log_idx();

    CHK_TRUE( s1.fNet->handleRespFrom(s3.myEndpoint) );
    CHK_FALSE( s1.raftServer->is_leader() );
    CHK_EQ( x0, s1.raftServer->get_last_log_idx() );

    CHK_Z( check_s1_follows_s2(pkgs, b) );

    print_stats(pkgs);

    fail_pending_requests(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int deposed_leader_ignores_leave_rpc_error_test(bool heartbeat_error) {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    uint64_t b = 0;
    CHK_Z( start_group_for_leave_test(pkgs, b) );

    if (heartbeat_error) {
        // The leave request waits behind this heartbeat.
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        CHK_EQ( 1, s1.fNet->getNumPendingReqs(s3.myEndpoint) );
    }
    CHK_TRUE( s1.raftServer->remove_srv(3)->get_accepted() );
    CHK_EQ( 1, s1.fNet->getNumPendingReqs(s3.myEndpoint) );
    ptr<req_msg> pending = s1.fNet->getFirstPendingReq(s3.myEndpoint);
    CHK_NONNULL( pending.get() );
    CHK_EQ( (int)( heartbeat_error ? msg_type::append_entries_request
                                   : msg_type::leave_cluster_request ),
            (int)pending->get_type() );

    CHK_Z( elect_s2_without_s3(s1, s2, s3, b, true) );
    uint64_t x0 = s1.raftServer->get_last_log_idx();

    CHK_TRUE( s1.fNet->makeReqFail(s3.myEndpoint) );
    CHK_FALSE( s1.raftServer->is_leader() );
    CHK_EQ( x0, s1.raftServer->get_last_log_idx() );

    CHK_Z( check_s1_follows_s2(pkgs, b) );

    print_stats(pkgs);

    fail_pending_requests(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

// S1 resigns after storing the entry that removes S3.
int deposed_leader_ends_its_removal_test(bool removal_committed) {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    uint64_t b = 0;
    CHK_Z( start_group_for_leave_test(pkgs, b) );

    CHK_TRUE( s1.raftServer->remove_srv(3)->get_accepted() );
    CHK_TRUE( s1.fNet->delieverReqTo(s3.myEndpoint) );
    CHK_TRUE( s1.fNet->handleRespFrom(s3.myEndpoint) );
    CHK_EQ( b + 1, s1.raftServer->get_last_log_idx() );
    ptr<peer> p3 = s1.fNet->getPeer(s1.raftServer.get(), 3);
    CHK_NONNULL( p3.get() );
    CHK_TRUE( p3 == s1.fNet->getSrvToLeave(s1.raftServer.get()) );

    if (removal_committed) {
        // S2 accepts the entry. S1 keeps S3 until S3 learns the commit.
        CHK_TRUE( s1.fNet->execReqResp(s2.myEndpoint) );
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
        CHK_EQ( b + 1, s1.raftServer->get_committed_log_idx() );
        CHK_NULL( s1.raftServer->get_config()->get_server(3).get() );
        CHK_TRUE( p3 == s1.fNet->getPeer(s1.raftServer.get(), 3) );
    }

    s1.raftServer->yield_leadership(true);
    CHK_FALSE( s1.raftServer->is_leader() );
    CHK_NULL( s1.fNet->getSrvToLeave(s1.raftServer.get()).get() );
    if (removal_committed) {
        CHK_NULL( s1.fNet->getPeer(s1.raftServer.get(), 3).get() );
        CHK_EQ( 2, s1.fNet->getNumVotingMembers(s1.raftServer.get()) );
    } else {
        CHK_TRUE( p3 == s1.fNet->getPeer(s1.raftServer.get(), 3) );
        CHK_EQ( 3, s1.fNet->getNumVotingMembers(s1.raftServer.get()) );
    }

    print_stats(pkgs);

    fail_pending_requests(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

// S1 commits the removal of S4 while `srv_to_leave_` names S3.
int removal_while_other_server_leaves_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    RaftPkg s4(f_base, 4, "S4");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3, &s4};

    uint64_t b = 0;
    CHK_Z( start_group_for_leave_test(pkgs, b) );

    CHK_TRUE( s1.raftServer->remove_srv(4)->get_accepted() );
    CHK_TRUE( s1.fNet->delieverReqTo(s4.myEndpoint) );
    CHK_TRUE( s1.fNet->handleRespFrom(s4.myEndpoint) );
    CHK_EQ( b + 1, s1.raftServer->get_last_log_idx() );
    CHK_NONNULL( s1.fNet->getSrvToLeave(s1.raftServer.get()).get() );
    CHK_EQ( 4, s1.fNet->getSrvToLeave(s1.raftServer.get())->get_id() );

    // S1 never sends the target index of S3, so S3 stays in the peer list.
    s1.fNet->setSrvToLeave(s1.raftServer.get(), 3, b + 2);
    CHK_NONNULL( s1.fNet->getSrvToLeave(s1.raftServer.get()).get() );
    CHK_EQ( 3, s1.fNet->getSrvToLeave(s1.raftServer.get())->get_id() );

    // S2 and S3 accept the config without S4, S4 gets nothing.
    CHK_TRUE( s1.fNet->execReqResp(s2.myEndpoint) );
    CHK_TRUE( s1.fNet->execReqResp(s3.myEndpoint) );
    CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );
    CHK_EQ( b + 1, s1.raftServer->get_committed_log_idx() );
    CHK_NULL( s1.raftServer->get_config()->get_server(4).get() );
    CHK_NONNULL( s1.fNet->getSrvToLeave(s1.raftServer.get()).get() );
    CHK_EQ( 3, s1.fNet->getSrvToLeave(s1.raftServer.get())->get_id() );

    // S4 is not `srv_to_leave_`, so nothing would remove it later.
    CHK_NULL( s1.fNet->getPeer(s1.raftServer.get(), 4).get() );
    CHK_NONNULL( s1.fNet->getPeer(s1.raftServer.get(), 3).get() );

    print_stats(pkgs);

    fail_pending_requests(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    s4.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

// S1 asks S3 to leave, resigns, S2 leads term 2, and S1 is elected in term 3.
int reelected_leader_ignores_old_leave_test(bool reserved) {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    uint64_t b = 0;
    CHK_Z( start_group_for_leave_test(pkgs, b) );
    int32 leave_limit = raft_server::get_raft_limits().leave_limit_;

    if (reserved) {
        // The leave request waits behind this heartbeat.
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    }
    CHK_TRUE( s1.raftServer->remove_srv(3)->get_accepted() );
    ptr<peer> p3 = s1.fNet->getPeer(s1.raftServer.get(), 3);
    CHK_NONNULL( p3.get() );
    CHK_TRUE( p3->is_leave_flag_set() );
    CHK_EQ( reserved, (bool)p3->get_rsv_msg() );

    // S3 does not answer: the heartbeats since the leave request add up.
    for (int32 ii = 0; ii < leave_limit - 1; ++ii) {
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    }
    CHK_EQ( leave_limit - 1, p3->get_hb_cnt_since_leave() );
    CHK_EQ( b, s1.raftServer->get_last_log_idx() );

    CHK_Z( elect_s2_without_s3(s1, s2, s3, b, true) );
    // Committing a config marks the leader alive on S2: finish it before S2 resigns.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    s1.fNet->makeReqFailAll(s2.myEndpoint);
    s1.fNet->makeReqFailAll(s3.myEndpoint);
    CHK_FALSE( p3->is_leave_flag_set() );
    CHK_EQ( 0, p3->get_hb_cnt_since_leave() );
    CHK_FALSE( (bool)p3->get_rsv_msg() );

    uint64_t t2 = s2.raftServer->get_term();
    s2.raftServer->yield_leadership(true);
    CHK_FALSE( s2.raftServer->is_leader() );
    s1.fTimer->invoke( timer_task_type::election_timer );
    // Pre-vote, then vote, to S2.
    for (size_t ii = 0; ii < 5 && !s1.raftServer->is_leader(); ++ii) {
        s1.fNet->makeReqFailAll(s3.myEndpoint);
        s1.fNet->execReqResp(s2.myEndpoint);
    }
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_GT( s1.raftServer->get_term(), t2 );
    CHK_EQ( b + 2, s1.raftServer->get_last_log_idx() );

    // No leave request reaches S3 in this term.
    if (!s1.fNet->getNumPendingReqs(s3.myEndpoint)) {
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    }
    ptr<req_msg> first = s1.fNet->getFirstPendingReq(s3.myEndpoint);
    CHK_NONNULL( first.get() );
    CHK_EQ( (int)msg_type::append_entries_request, (int)first->get_type() );

    // Nor do the heartbeats of this term remove S3.
    for (int32 ii = 0; ii < 2 * leave_limit; ++ii) {
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        s1.fNet->execReqResp();
    }
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_EQ( b + 2, s1.raftServer->get_last_log_idx() );
    CHK_NONNULL( s1.raftServer->get_config()->get_server(3).get() );
    CHK_TRUE( p3 == s1.fNet->getPeer(s1.raftServer.get(), 3) );
    CHK_EQ( 3, s1.fNet->getNumVotingMembers(s1.raftServer.get()) );

    // This leadership can remove S3, and counts its heartbeats from zero.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_TRUE( s1.raftServer->remove_srv(3)->get_accepted() );
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_EQ( 1, p3->get_hb_cnt_since_leave() );
    CHK_EQ( b + 2, s1.raftServer->get_last_log_idx() );

    print_stats(pkgs);

    fail_pending_requests(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

// S1's leave request to S3 fails, and its retry is due after S1 resigns.
int deposed_leader_drops_leave_retry_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    uint64_t b = 0;
    CHK_Z( start_group_for_leave_test(pkgs, b) );

    // A failed leave request is retried while the heartbeat interval of
    // its peer is below `max_hb_interval()`, as with the default settings.
    raft_params param = s1.raftServer->get_current_params();
    param.election_timeout_lower_bound_ = 4 * param.heart_beat_interval_;
    param.election_timeout_upper_bound_ = 5 * param.heart_beat_interval_;
    s1.raftServer->update_params(param);
    CHK_GT( param.max_hb_interval(), param.heart_beat_interval_ );

    size_t num_tasks = s1.fTimer->getNumPendingTasks(0);
    CHK_TRUE( s1.raftServer->remove_srv(3)->get_accepted() );
    CHK_TRUE( s1.fNet->makeReqFail(s3.myEndpoint) );
    CHK_EQ( num_tasks + 1, s1.fTimer->getNumPendingTasks(0) );
    CHK_EQ( b, s1.raftServer->get_last_log_idx() );

    CHK_Z( elect_s2_without_s3(s1, s2, s3, b, true) );
    CHK_EQ( 0, s1.fNet->getNumPendingReqs(s3.myEndpoint) );

    // A new connection to S3, as the next pre-vote of S1 makes.
    CHK_TRUE( s1.fNet->forceRecreatePeerRpc(s1.raftServer.get(), 3) );
    s1.fTimer->invoke( 0 );
    CHK_EQ( num_tasks, s1.fTimer->getNumPendingTasks(0) );
    CHK_EQ( 0, s1.fNet->getNumPendingReqs(s3.myEndpoint) );

    print_stats(pkgs);

    fail_pending_requests(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

// S1 asks S2 to leave, resigns, and S2 wins term 2 with S1's vote.
int two_node_deposed_leader_ignores_leave_rpc_error_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    std::vector<RaftPkg*> pkgs = {&s1, &s2};

    uint64_t b = 0;
    CHK_Z( start_group_for_leave_test(pkgs, b) );

    CHK_TRUE( s1.raftServer->remove_srv(2)->get_accepted() );
    ptr<req_msg> leave_req = s1.fNet->getFirstPendingReq(s2.myEndpoint);
    CHK_NONNULL( leave_req.get() );
    CHK_EQ( (int)msg_type::leave_cluster_request, (int)leave_req->get_type() );

    uint64_t t1 = s1.raftServer->get_term();
    s1.raftServer->yield_leadership(true);
    CHK_FALSE( s1.raftServer->is_leader() );
    s2.fTimer->invoke( timer_task_type::election_timer );
    for (size_t ii = 0; ii < 5 && !s2.raftServer->is_leader(); ++ii) {
        s2.fNet->execReqResp(s1.myEndpoint);
    }
    CHK_TRUE( s2.raftServer->is_leader() );
    CHK_GT( s2.raftServer->get_term(), t1 );
    CHK_EQ( s2.raftServer->get_term(), s1.raftServer->get_term() );
    CHK_EQ( b, s1.raftServer->get_last_log_idx() );

    CHK_TRUE( s1.fNet->makeReqFail(s2.myEndpoint) );
    CHK_NONNULL( s1.fNet->getPeer(s1.raftServer.get(), 2).get() );
    CHK_EQ( b, s1.raftServer->get_last_log_idx() );

    // S1 needs S2's vote.
    s1.fTimer->invoke( timer_task_type::election_timer );
    CHK_FALSE( s1.raftServer->is_leader() );

    print_stats(pkgs);

    fail_pending_requests(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();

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
    CHK_EQ( std::string("aa"), s1.raftServer->get_user_ctx() );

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
    // The decline stands in for any rejection whose tail is past the config.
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

int leaving_server_rejects_after_resp_timeout_test() {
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

    raft_params param = s1.raftServer->get_current_params();
    param.heart_beat_interval_ = 50;
    s1.raftServer->update_params(param);

    ulong target_idx = s1.getTestMgr()->get_inmem_log_store()->next_slot();
    reject_from = target_idx;
    s1.raftServer->remove_srv(3);

    s1.fNet->execReqResp();
    s1.fNet->execReqResp(s2_addr);
    CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );
    s1.fNet->execReqResp(s3_addr);

    // S3 declines the request with the commit, and S1 gets the rejection
    // after the response timeout of S3.
    CHK_TRUE( s1.fNet->delieverReqTo(s3_addr) );
    CHK_TRUE( rejected );
    TestSuite::sleep_ms( raft_server::get_raft_limits().leave_limit_ *
                         param.heart_beat_interval_ + 100 );
    CHK_TRUE( s1.fNet->handleRespFrom(s3_addr) );

    // The timeout removes S3, then the rejection is from an unknown peer.
    CHK_NULL( s1.fNet->getSrvToLeave(s1.raftServer.get()).get() );
    CHK_NULL( s1.fNet->getPeer(s1.raftServer.get(), 3).get() );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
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

    // S3 acknowledges the first one before it has the commit. The leader
    // finishes the removal only when S3 acknowledges the commit.
    CHK_TRUE( s1.fNet->delieverReqTo(s3_addr) );
    CHK_TRUE( s1.fNet->handleRespFrom(s3_addr) );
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

// S1 removes S3 while S3 lags behind by more entries than `leave_limit_`
// heartbeats can deliver, one entry per request.
int leaving_server_catches_up_test(bool no_progress) {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    removed_servers.clear();
    uint64_t b = 0;
    CHK_Z( start_group_for_leave_test(pkgs, b) );
    int32 leave_limit = raft_server::get_raft_limits().leave_limit_;

    raft_params param = s1.raftServer->get_current_params();
    param.max_append_size_ = 1;
    s1.raftServer->update_params(param);

    // S1 commits K entries with S2, S3 has none of them.
    const uint64_t K = 2 * leave_limit;
    for (uint64_t ii = 0; ii < K; ++ii) {
        std::string msg_str = "lag" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(msg_str.size() + 1);
        msg->put(msg_str);
        s1.raftServer->append_entries( {msg} );
    }
    CHK_GT( drain_peer(s1, s2.myEndpoint, 3 * K), -1 );
    CHK_Z( wait_for_sm_exec({&s1, &s2}, COMMIT_TIMEOUT_SEC) );
    CHK_EQ( b + K, s1.raftServer->get_committed_log_idx() );
    CHK_EQ( 1, s1.fNet->getNumPendingReqs(s3.myEndpoint) );

    // S3 accepts its first entry and the leave request, S1 appends the
    // config that removes S3 and commits it with S2.
    CHK_TRUE( s1.raftServer->remove_srv(3)->get_accepted() );
    if (!no_progress) {
        // S3 is busy catching up, the count runs.
        for (int32 ii = 0; ii < leave_limit - 1; ++ii) {
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
            drain_peer(s1, s2.myEndpoint, 100);
        }
        CHK_EQ( 1, s1.fNet->getNumPendingReqs(s3.myEndpoint) );
        CHK_EQ( leave_limit - 1,
                s1.fNet->getPeer(s1.raftServer.get(), 3)->get_hb_cnt_since_leave() );
    }
    CHK_TRUE( s1.fNet->execReqResp(s3.myEndpoint) );
    CHK_TRUE( s1.fNet->execReqResp(s3.myEndpoint) );
    uint64_t T = b + K + 1;
    CHK_EQ( T, s1.raftServer->get_last_log_idx() );
    ptr<peer> p3 = s1.fNet->getSrvToLeave(s1.raftServer.get());
    CHK_NONNULL( p3.get() );
    CHK_EQ( 3, p3->get_id() );
    int32 cnt_at_config = p3->get_hb_cnt_since_leave();
    CHK_GT( drain_peer(s1, s2.myEndpoint, 100), -1 );
    CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );
    CHK_EQ( T, s1.raftServer->get_committed_log_idx() );

    if (!no_progress) {
        // S3 gets one entry per heartbeat interval.
        bool kept_at_limit = false;
        for (int32 rr = 1; rr <= (int32)K + leave_limit; ++rr) {
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
            s1.fNet->execReqResp(s3.myEndpoint);
            drain_peer(s1, s2.myEndpoint, 100);
            if (rr == leave_limit) {
                kept_at_limit =
                    s1.fNet->getSrvToLeave(s1.raftServer.get()) != nullptr &&
                    s3.raftServer->get_last_log_idx() < T;
            }
        }
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

        // S3 has applied the config that removes it.
        std::vector< ptr<srv_config> > s3_configs;
        s3.raftServer->get_srv_config_all(s3_configs);
        CHK_EQ( 2, s3_configs.size() );
        CHK_TRUE( got_removed_from_cluster(s3.myId) );
        CHK_TRUE( kept_at_limit );
        CHK_NULL( s1.fNet->getSrvToLeave(s1.raftServer.get()).get() );
        CHK_NULL( s1.fNet->getPeer(s1.raftServer.get(), 3).get() );
        for (RaftPkg* pkg: {&s1, &s2}) {
            std::vector< ptr<srv_config> > configs;
            pkg->raftServer->get_srv_config_all(configs);
            TestSuite::setInfo("id = %d", pkg->myId);
            CHK_EQ(2, configs.size());
        }
        // The wait for the commit starts with a fresh count.
        CHK_EQ( 0, cnt_at_config );

    } else {
        // S3 accepts its next entry, then acknowledges every request
        // without asking for more entries.
        s3.getTestSm()->set_next_batch_size_hint_in_bytes(-1);
        CHK_TRUE( s1.fNet->execReqResp(s3.myEndpoint) );
        uint64_t matched = p3->get_matched_idx();
        for (int32 ii = 0; ii < leave_limit - 1; ++ii) {
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
            CHK_TRUE( s1.fNet->execReqResp(s3.myEndpoint) );
            drain_peer(s1, s2.myEndpoint, 100);
        }
        CHK_EQ( matched, p3->get_matched_idx() );
        CHK_TRUE( p3 == s1.fNet->getSrvToLeave(s1.raftServer.get()) );

        // No progress for `leave_limit_` heartbeats: S3 is removed.
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        CHK_NULL( s1.fNet->getSrvToLeave(s1.raftServer.get()).get() );
        CHK_NULL( s1.fNet->getPeer(s1.raftServer.get(), 3).get() );
    }

    print_stats(pkgs);

    fail_pending_requests(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

// S1 commits the config that removes S3 with S2 and resigns before S3 or
// S2 learns the commit. S2 is elected and commits that config.
int new_leader_takes_over_removal_test(bool silent) {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    removed_servers.clear();
    uint64_t b = 0;
    CHK_Z( start_group_for_leave_test(pkgs, b) );
    int32 leave_limit = raft_server::get_raft_limits().leave_limit_;

    // S2 is busy with a heartbeat while S1 appends the configs below.
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_TRUE( s1.fNet->delieverReqTo(s3.myEndpoint) );
    CHK_TRUE( s1.fNet->handleRespFrom(s3.myEndpoint) );

    CHK_TRUE( s1.raftServer->remove_srv(3)->get_accepted() );
    CHK_TRUE( s1.fNet->delieverReqTo(s3.myEndpoint) );
    CHK_TRUE( s1.fNet->handleRespFrom(s3.myEndpoint) );
    uint64_t T = b + 1;
    CHK_EQ( T, s1.raftServer->get_last_log_idx() );
    // A later config with the same servers does not hide the removal.
    s1.raftServer->set_user_ctx("after removal");
    uint64_t X = T + 1;
    CHK_EQ( X, s1.raftServer->get_last_log_idx() );
    // S2 stores `T` and `X` in one request with commit `b`.
    CHK_TRUE( s1.fNet->execReqResp(s2.myEndpoint) );
    CHK_TRUE( s1.fNet->execReqResp(s2.myEndpoint) );
    CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );
    CHK_EQ( X, s1.raftServer->get_committed_log_idx() );
    CHK_GT( T, s2.raftServer->get_target_committed_log_idx() );

    // S2 appends its config at `X + 1`.
    CHK_Z( elect_s2_without_s3(s1, s2, s3, X, false) );

    // S3, which does not have `T`, rejects, and its response is held.
    s2.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_EQ( 1, s2.fNet->getNumPendingReqs(s3.myEndpoint) );
    CHK_TRUE( s2.fNet->delieverReqTo(s3.myEndpoint) );
    CHK_EQ( 1, s2.fNet->getNumPendingResps(s3.myEndpoint) );
    // S2 has had no accepted response from S3 for longer than the
    // response timeout.
    int32 hb_ms = s2.raftServer->get_current_params().heart_beat_interval_;
    s2.fNet->agePeerResponse( s2.raftServer.get(), 3, (leave_limit + 1) * hb_ms );

    // S2 commits `T` to `X + 1` with S1 while S3 is busy.
    CHK_TRUE( s2.fNet->execReqResp(s1.myEndpoint) );
    CHK_Z( wait_for_sm_exec({&s2}, COMMIT_TIMEOUT_SEC) );
    CHK_EQ( X + 1, s2.raftServer->get_committed_log_idx() );
    CHK_NULL( s2.raftServer->get_config()->get_server(3).get() );
    CHK_GT( T, s3.raftServer->get_target_committed_log_idx() );
    CHK_EQ( 2, s2.fNet->getNumVotingMembers(s2.raftServer.get()) );
    ptr<peer> leaving = s2.fNet->getSrvToLeave(s2.raftServer.get());
    bool kept = leaving && leaving->get_id() == 3;

    if (!silent) {
        CHK_TRUE( s2.fNet->handleRespFrom(s3.myEndpoint) );
        for (size_t ii = 0; ii < 10; ++ii) {
            if (s3.raftServer->get_target_committed_log_idx() >= T) break;
            if (!s2.fNet->getNumPendingReqs(s3.myEndpoint)) {
                s2.fTimer->invoke( timer_task_type::heartbeat_timer );
            }
            s2.fNet->execReqResp(s3.myEndpoint);
            drain_peer(s2, s1.myEndpoint, 100);
        }
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

        // S3 has applied the config that removes it.
        std::vector< ptr<srv_config> > s3_configs;
        s3.raftServer->get_srv_config_all(s3_configs);
        CHK_EQ( 2, s3_configs.size() );
        CHK_TRUE( got_removed_from_cluster(s3.myId) );
        CHK_TRUE( kept );
        CHK_NULL( s2.fNet->getSrvToLeave(s2.raftServer.get()).get() );
        CHK_NULL( s2.fNet->getPeer(s2.raftServer.get(), 3).get() );

    } else {
        // S3 never answers: it is removed after `leave_limit_` heartbeats.
        for (int32 ii = 0; ii < leave_limit - 1; ++ii) {
            s2.fTimer->invoke( timer_task_type::heartbeat_timer );
            drain_peer(s2, s1.myEndpoint, 100);
        }
        CHK_TRUE( kept );
        CHK_TRUE( leaving == s2.fNet->getSrvToLeave(s2.raftServer.get()) );

        s2.fTimer->invoke( timer_task_type::heartbeat_timer );
        CHK_NULL( s2.fNet->getSrvToLeave(s2.raftServer.get()).get() );
        CHK_NULL( s2.fNet->getPeer(s2.raftServer.get(), 3).get() );
    }

    print_stats(pkgs);

    fail_pending_requests(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

// As in `new_leader_takes_over_removal_test`, S2 takes over S1's removal of
// S3. While S1 receives a snapshot, S2 commits alone only once S3 has left.
int snapshot_receiver_waits_for_taken_over_removal_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    uint64_t b = 0;
    CHK_Z( start_group_for_leave_test(pkgs, b) );
    for (RaftPkg* pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.exclude_snp_receiver_from_quorum_ = true;
        if (pp == &s2) {
            // S2 keeps its log after its snapshot: only S1 receives the
            // snapshot.
            param.reserved_log_items_ = 100;
        }
        pp->raftServer->update_params(param);
    }

    // S2 is busy with a heartbeat while S1 appends the removal config `T`.
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_TRUE( s1.fNet->delieverReqTo(s3.myEndpoint) );
    CHK_TRUE( s1.fNet->handleRespFrom(s3.myEndpoint) );

    CHK_TRUE( s1.raftServer->remove_srv(3)->get_accepted() );
    CHK_TRUE( s1.fNet->delieverReqTo(s3.myEndpoint) );
    CHK_TRUE( s1.fNet->handleRespFrom(s3.myEndpoint) );
    uint64_t T = b + 1;
    CHK_EQ( T, s1.raftServer->get_last_log_idx() );
    // S1 commits `T` with S2, which does not learn the commit.
    CHK_TRUE( s1.fNet->execReqResp(s2.myEndpoint) );
    CHK_TRUE( s1.fNet->execReqResp(s2.myEndpoint) );
    CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );
    CHK_EQ( T, s1.raftServer->get_committed_log_idx() );
    CHK_GT( T, s2.raftServer->get_target_committed_log_idx() );

    // S2 appends its config at `T + 1`, and commits both with S1.
    CHK_Z( elect_s2_without_s3(s1, s2, s3, T, false) );
    s2.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_EQ( 1, s2.fNet->getNumPendingReqs(s3.myEndpoint) );
    CHK_TRUE( s2.fNet->execReqResp(s1.myEndpoint) );
    CHK_GT( drain_peer(s2, s1.myEndpoint, 100), -1 );
    CHK_Z( wait_for_sm_exec({&s2}, COMMIT_TIMEOUT_SEC) );
    // S1 reports that it applied S2's config.
    CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );
    if (!s2.fNet->getNumPendingReqs(s1.myEndpoint)) {
        s2.fTimer->invoke( timer_task_type::heartbeat_timer );
    }
    CHK_TRUE( s2.fNet->execReqResp(s1.myEndpoint) );
    CHK_EQ( T + 1, s2.raftServer->get_committed_log_idx() );
    CHK_NULL( s2.raftServer->get_config()->get_server(3).get() );
    CHK_EQ( 2, s2.fNet->getNumVotingMembers(s2.raftServer.get()) );
    ptr<peer> leaving = s2.fNet->getSrvToLeave(s2.raftServer.get());
    CHK_NONNULL( leaving.get() );
    CHK_EQ( 3, leaving->get_id() );

    CHK_GT( s2.raftServer->create_snapshot(), 0 );
    s2.fNet->setPeerSnapshotSyncNeeded(s2.raftServer.get(), s1.myId, true);
    s2.fNet->setPeerNextLogIdx(s2.raftServer.get(), s1.myId, 1);
    s2.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_TRUE( s2.fNet->hasPeerSnapshotSyncCtx(s2.raftServer.get(), s1.myId) );

    ptr<buffer> msg = buffer::alloc(2);
    msg->put("y");
    CHK_TRUE( s2.raftServer->append_entries( {msg} )->get_accepted() );
    uint64_t y_idx = s2.raftServer->get_last_log_idx();
    CHK_GT( y_idx, s2.raftServer->get_target_committed_log_idx() );

    for (size_t ii = 0; ii < 10; ++ii) {
        if (!s2.fNet->getPeer(s2.raftServer.get(), 3)) break;
        if (!s2.fNet->getNumPendingReqs(s3.myEndpoint)) {
            s2.fTimer->invoke( timer_task_type::heartbeat_timer );
        }
        CHK_TRUE( s2.fNet->execReqResp(s3.myEndpoint) );
    }
    CHK_NULL( s2.fNet->getSrvToLeave(s2.raftServer.get()).get() );
    CHK_NULL( s2.fNet->getPeer(s2.raftServer.get(), 3).get() );
    CHK_TRUE( s2.fNet->hasPeerSnapshotSyncCtx(s2.raftServer.get(), s1.myId) );

    // With no new write, the next heartbeat commits the held-back entry.
    s2.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_GTEQ( s2.raftServer->get_target_committed_log_idx(), y_idx );

    print_stats(pkgs);

    fail_pending_requests(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

// S1 removes S3 (kinds 0, 1 and 3) or makes it a learner (kind 2), and S3
// does not learn it. A server refuses the vote to S3 without taking its
// term: S2 (kind 1: after a restart), or S1, the leader (kind 3). Kind 4:
// S2 has the config adding S3 in its log, not applied, and grants it.
int voter_refuses_non_voter_test(int kind) {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    uint64_t b = 0;
    if (kind == 4) {
        CHK_Z( start_group_for_leave_test({&s1, &s2}, b, {&s3}) );
    } else {
        CHK_Z( start_group_for_leave_test(pkgs, b) );
    }
    for (RaftPkg* pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.exclude_snp_receiver_from_quorum_ = true;
        pp->raftServer->update_params(param);
    }

    if (kind == 4) {
        s2.raftServer->pause_state_machine_execution();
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
        CHK_GT( drain_peer(s1, s2.myEndpoint, 100), -1 );

        ulong last_idx = s2.raftServer->get_last_log_idx();
        ptr<log_entry> last =
            s2.getTestMgr()->load_log_store()->entry_at(last_idx);
        CHK_EQ( (int)log_val_type::conf, (int)last->get_val_type() );
        ptr<cluster_config> s2_newest =
            cluster_config::deserialize(last->get_buf());
        CHK_NONNULL( s2_newest->get_server(3).get() );
        CHK_FALSE( s2_newest->get_server(3)->is_learner() );
        CHK_NULL( s2.raftServer->get_config()->get_server(3).get() );

    } else {
        if (kind == 2) {
            CHK_TRUE( s1.raftServer->flip_learner_flag(3, true)
                          ->get_accepted() );
        } else {
            CHK_TRUE( s1.raftServer->remove_srv(3)->get_accepted() );
            // The leave request; nothing more goes to S3.
            CHK_TRUE( s1.fNet->execReqResp(s3.myEndpoint) );
        }
        CHK_GT( drain_peer(s1, s2.myEndpoint, 100), -1 );
        CHK_Z( wait_for_sm_exec({&s1, &s2}, COMMIT_TIMEOUT_SEC) );
        if (kind == 2) {
            CHK_TRUE( s2.raftServer->get_config()->get_server(3)
                          ->is_learner() );
        } else {
            CHK_NULL( s2.raftServer->get_config()->get_server(3).get() );
        }
    }

    if (kind == 1) {
        raft_params params = s2.raftServer->get_current_params();
        s2.raftServer->shutdown();
        raft_server::init_options opt(false, true, true);
        opt.raft_callback_ = cb_default;
        s2.restartServer(&params, opt);
        s2.fNet->listen(s2.raftServer);
        CHK_NULL( s2.raftServer->get_config()->get_server(3).get() );
    }

    // A vote request as up to date as the receiver's log.
    RaftPkg& r = (kind == 3) ? s1 : s2;
    auto vote = [&](int32 src) -> bool {
        ptr<req_msg> req = cs_new<req_msg>
                           ( r.raftServer->get_term() + 1,
                             msg_type::request_vote_request,
                             src, r.myId,
                             r.raftServer->get_last_log_term(),
                             r.raftServer->get_last_log_idx(), 0 );
        return r.fNet->gotMsg(req)->get_accepted();
    };
    if (kind == 4) {
        CHK_TRUE( vote(3) );
    } else {
        uint64_t t = r.raftServer->get_term();
        CHK_FALSE( vote(3) );
        CHK_EQ( t, r.raftServer->get_term() );
        if (kind == 3) {
            CHK_TRUE( s1.raftServer->is_leader() );
        } else {
            // S1, a voter, with the same log.
            CHK_TRUE( vote(1) );
        }
    }

    if (kind == 4) {
        s2.raftServer->resume_state_machine_execution();
    }
    fail_pending_requests(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

// S1 adds S3 to S1, S2 and S4 and commits the add with S4, while S2 never
// receives it. S2's newest config has three voters, so S2 grants S3 its
// vote, as without the option.
int voter_admits_voter_of_unseen_add_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    RaftPkg s4(f_base, 4, "S4");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3, &s4};

    uint64_t b = 0;
    CHK_Z( start_group_for_leave_test({&s1, &s2, &s4}, b, {&s3}) );
    for (RaftPkg* pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.exclude_snp_receiver_from_quorum_ = true;
        pp->raftServer->update_params(param);
    }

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
    uint64_t add_idx = join->get_log_idx();

    // Nothing is delivered to S2 from here on.
    CHK_GT( drain_peer(s1, s4.myEndpoint, 100), -1 );
    CHK_GTEQ( s1.raftServer->get_target_committed_log_idx(), add_idx );
    CHK_GT( add_idx, s2.raftServer->get_last_log_idx() );
    CHK_NULL( s2.raftServer->get_config()->get_server(3).get() );

    // A vote request as up to date as S2's log.
    auto vote = [&](int32 src) -> bool {
        ptr<req_msg> req = cs_new<req_msg>
                           ( s2.raftServer->get_term() + 1,
                             msg_type::request_vote_request,
                             src, s2.myId,
                             s2.raftServer->get_last_log_term(),
                             s2.raftServer->get_last_log_idx(), 0 );
        return s2.fNet->gotMsg(req)->get_accepted();
    };
    CHK_TRUE( vote(3) );

    fail_pending_requests(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    s4.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

// S1 removes S4 (A), then S3 (mode 0), or adds S6 (B) and removes S6 (mode 1),
// or makes S3 a learner (mode 2). S2, whose state machine is behind these
// configs, is elected and applies them as the leader.
// The server restarts with its state machine still paused: its commit index is
// the state machine's again, so it starts an election with its saved config
// even if it holds committed config entries that change the voters.
static void restart_behind(RaftPkg& pkg) {
    raft_params params = pkg.raftServer->get_current_params();
    pkg.raftServer->shutdown();
    raft_server::init_options opt(false, true, true);
    opt.raft_callback_ = cb_default;
    pkg.restartServer(&params, opt);
    pkg.fNet->listen(pkg.raftServer);
    pkg.raftServer->pause_state_machine_execution();
}

int new_leader_takes_over_newest_removal_test(int mode) {
    bool add_b = (mode == 1);
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    RaftPkg s4(f_base, 4, "S4");
    RaftPkg s5(f_base, 5, "S5");
    RaftPkg s6(f_base, 6, "S6");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3, &s4, &s5};
    std::vector<RaftPkg*> joiners;
    if (add_b) joiners.push_back(&s6);
    RaftPkg& leaving = add_b ? s6 : s3;

    removed_servers.clear();
    uint64_t b = 0;
    CHK_Z( start_group_for_leave_test(pkgs, b, joiners) );
    // S2's state machine stays behind until S2 is the leader.
    s2.raftServer->pause_state_machine_execution();

    // S1 removes S4, and S4 gets that removal.
    CHK_TRUE( s1.raftServer->remove_srv(4)->get_accepted() );
    CHK_TRUE( s1.fNet->delieverReqTo(s4.myEndpoint) );
    CHK_TRUE( s1.fNet->handleRespFrom(s4.myEndpoint) );
    uint64_t r1 = b + 1;
    CHK_EQ( r1, s1.raftServer->get_last_log_idx() );
    for (RaftPkg* ff: {&s2, &s3, &s5}) {
        CHK_GT( drain_peer(s1, ff->myEndpoint, 100), -1 );
    }
    for ( size_t ii = 0;
          ii < 10 && s1.fNet->getPeer(s1.raftServer.get(), 4);
          ++ii ) {
        if (!s1.fNet->getNumPendingReqs(s4.myEndpoint)) {
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        }
        s1.fNet->execReqResp(s4.myEndpoint);
    }
    for (RaftPkg* ff: {&s2, &s3, &s5}) {
        CHK_GT( drain_peer(s1, ff->myEndpoint, 100), -1 );
    }
    CHK_Z( wait_for_sm_exec({&s1, &s3, &s4, &s5}, COMMIT_TIMEOUT_SEC) );
    CHK_NULL( s1.fNet->getPeer(s1.raftServer.get(), 4).get() );
    CHK_TRUE( got_removed_from_cluster(s4.myId) );
    CHK_GT( r1, s2.raftServer->get_committed_log_idx() );

    uint64_t r2 = b + 2;
    if (add_b) {
        // S1 adds S6, with the same members as after R1 once S6 leaves.
        std::vector<RaftPkg*> live = {&s1, &s3, &s5, &s6};
        CHK_TRUE( s1.raftServer->add_srv( *s6.getTestMgr()->get_srv_config() )
                      ->get_accepted() );
        for (size_t ii = 0; ii < 20; ++ii) {
            std::vector< ptr<srv_config> > s6_configs;
            s6.raftServer->get_srv_config_all(s6_configs);
            if (s6_configs.size() == 5) break;
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
            s1.fNet->execReqResp();
            CHK_Z( wait_for_sm_exec(live, COMMIT_TIMEOUT_SEC) );
        }
        for (RaftPkg* ff: {&s2, &s3, &s5, &s6}) {
            CHK_GT( drain_peer(s1, ff->myEndpoint, 100), -1 );
        }
        CHK_Z( wait_for_sm_exec(live, COMMIT_TIMEOUT_SEC) );
        CHK_EQ( r2, s1.raftServer->get_committed_log_idx() );
        CHK_EQ( r2, s2.raftServer->get_last_log_idx() );
        std::vector< ptr<srv_config> > s6_configs;
        s6.raftServer->get_srv_config_all(s6_configs);
        CHK_EQ( 5, s6_configs.size() );
        r2 = b + 3;
    }

    if (mode == 2) {
        // A later membership change with the same servers as after R1.
        CHK_TRUE( s1.raftServer->flip_learner_flag(3, true)->get_accepted() );
        for (RaftPkg* ff: {&s2, &s3, &s5}) {
            CHK_GT( drain_peer(s1, ff->myEndpoint, 100), -1 );
        }
        CHK_Z( wait_for_sm_exec({&s1, &s3, &s5}, COMMIT_TIMEOUT_SEC) );
        CHK_EQ( r2, s1.raftServer->get_committed_log_idx() );
        CHK_TRUE( s1.raftServer->get_srv_config(3)->is_learner() );
    } else {
        // S1 removes the leaving server and commits it with S2 and S5, the
        // leaving server does not get the commit.
        CHK_TRUE( s1.raftServer->remove_srv(leaving.myId)->get_accepted() );
        CHK_TRUE( s1.fNet->delieverReqTo(leaving.myEndpoint) );
        CHK_TRUE( s1.fNet->handleRespFrom(leaving.myEndpoint) );
        CHK_EQ( r2, s1.raftServer->get_last_log_idx() );
        CHK_TRUE( s1.fNet->execReqResp(s2.myEndpoint) );
        CHK_GT( drain_peer(s1, s5.myEndpoint, 100), -1 );
        CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );
        CHK_EQ( r2, s1.raftServer->get_committed_log_idx() );
    }

    // Applying a config marks the leader alive again, so S5 applies R2 first.
    CHK_Z( wait_for_sm_exec({&s1, &s5}, COMMIT_TIMEOUT_SEC) );
    restart_behind(s2);
    // S5 stops hearing S1, and S2, whose config still has five servers, is
    // elected with S1 and S5.
    s5.fTimer->invoke( timer_task_type::election_timer );
    for (RaftPkg* dst: pkgs) {
        if (dst != &s5) s5.fNet->makeReqFailAll(dst->myEndpoint);
    }
    if (add_b) s5.fNet->makeReqFailAll(s6.myEndpoint);
    s1.raftServer->yield_leadership(true);
    CHK_FALSE( s1.raftServer->is_leader() );
    s2.fTimer->invoke( timer_task_type::election_timer );
    for (size_t ii = 0; ii < 10 && !s2.raftServer->is_leader(); ++ii) {
        s2.fNet->execReqResp(s1.myEndpoint);
        s2.fNet->execReqResp(s5.myEndpoint);
        s2.fNet->makeReqFailAll(s3.myEndpoint);
        s2.fNet->makeReqFailAll(s4.myEndpoint);
    }
    CHK_TRUE( s2.raftServer->is_leader() );
    uint64_t own = s2.raftServer->get_last_log_idx();
    CHK_EQ( r2 + 1, own );
    s2.fNet->makeReqFailAll(s3.myEndpoint);
    s2.fNet->makeReqFailAll(s4.myEndpoint);

    if (mode == 0) {
        // S3 rejects S2's first request, its response is held.
        s2.fTimer->invoke( timer_task_type::heartbeat_timer );
        CHK_EQ( 1, s2.fNet->getNumPendingReqs(s3.myEndpoint) );
        CHK_TRUE( s2.fNet->delieverReqTo(s3.myEndpoint) );
        CHK_EQ( 1, s2.fNet->getNumPendingResps(s3.myEndpoint) );
        s2.fNet->makeReqFailAll(s4.myEndpoint);
    }

    // S2 commits its own entry with S1 and S5 while the leaving server does
    // not get it.
    for ( size_t ii = 0;
          ii < 20 && s2.raftServer->get_target_committed_log_idx() < own;
          ++ii ) {
        for (RaftPkg* ff: {&s1, &s5}) {
            if (!s2.fNet->getNumPendingReqs(ff->myEndpoint)) {
                s2.fTimer->invoke( timer_task_type::heartbeat_timer );
                s2.fNet->makeReqFailAll(s4.myEndpoint);
                if (mode != 0) s2.fNet->makeReqFailAll(s3.myEndpoint);
            }
            s2.fNet->execReqResp(ff->myEndpoint);
        }
    }
    CHK_EQ( own, s2.raftServer->get_target_committed_log_idx() );
    if (mode != 2) {
        CHK_GT( r2, leaving.raftServer->get_target_committed_log_idx() );
    }

    // S2 applies the configs as the leader: only the newest removal is
    // taken over.
    s2.raftServer->resume_state_machine_execution();
    CHK_Z( wait_for_sm_exec({&s2}, COMMIT_TIMEOUT_SEC) );
    ptr<peer> p_leaving = s2.fNet->getSrvToLeave(s2.raftServer.get());
    bool kept = p_leaving && p_leaving->get_id() == leaving.myId;

    if (mode == 2) {
        // R1 is not the newest membership change: S4 is removed at once.
        CHK_NULL( p_leaving.get() );
        CHK_NULL( s2.fNet->getPeer(s2.raftServer.get(), 4).get() );
        fail_pending_requests(pkgs);
        for (RaftPkg* pp: pkgs) pp->raftServer->shutdown();
        f_base->destroy();
        return 0;
    }

    if (mode == 0) CHK_TRUE( s2.fNet->handleRespFrom(s3.myEndpoint) );
    for (size_t ii = 0; ii < 10; ++ii) {
        if (leaving.raftServer->get_target_committed_log_idx() >= r2) break;
        if (!s2.fNet->getNumPendingReqs(leaving.myEndpoint)) {
            s2.fTimer->invoke( timer_task_type::heartbeat_timer );
        }
        s2.fNet->execReqResp(leaving.myEndpoint);
        drain_peer(s2, s1.myEndpoint, 100);
        drain_peer(s2, s5.myEndpoint, 100);
    }
    CHK_Z( wait_for_sm_exec({&s1, &s2, &leaving, &s5}, COMMIT_TIMEOUT_SEC) );

    // The leaving server has applied the config that removes it.
    std::vector< ptr<srv_config> > leaving_configs;
    leaving.raftServer->get_srv_config_all(leaving_configs);
    CHK_EQ( add_b ? 4 : 3, leaving_configs.size() );
    CHK_TRUE( got_removed_from_cluster(leaving.myId) );
    CHK_TRUE( kept );
    CHK_NULL( s2.fNet->getSrvToLeave(s2.raftServer.get()).get() );
    CHK_NULL( s2.fNet->getPeer(s2.raftServer.get(), leaving.myId).get() );
    CHK_NULL( s2.fNet->getPeer(s2.raftServer.get(), 4).get() );

    print_stats(pkgs);

    std::vector<RaftPkg*> all = pkgs;
    if (add_b) all.push_back(&s6);
    fail_pending_requests(all);
    for (RaftPkg* pp: all) pp->raftServer->shutdown();

    f_base->destroy();

    return 0;
}


// S1 removes S3 while S3 lags behind by more entries than `response_limit_`
// heartbeats can deliver, one entry per request.
int leaving_server_wait_cap_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    removed_servers.clear();
    uint64_t b = 0;
    CHK_Z( start_group_for_leave_test(pkgs, b) );
    int32 response_limit = raft_server::get_raft_limits().response_limit_;

    raft_params param = s1.raftServer->get_current_params();
    param.max_append_size_ = 1;
    s1.raftServer->update_params(param);

    // S1 commits K entries with S2, S3 has none of them.
    const uint64_t K = 2 * response_limit;
    for (uint64_t ii = 0; ii < K; ++ii) {
        std::string msg_str = "lag" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(msg_str.size() + 1);
        msg->put(msg_str);
        s1.raftServer->append_entries( {msg} );
    }
    CHK_GT( drain_peer(s1, s2.myEndpoint, 3 * K), -1 );
    CHK_Z( wait_for_sm_exec({&s1, &s2}, COMMIT_TIMEOUT_SEC) );
    CHK_EQ( b + K, s1.raftServer->get_committed_log_idx() );
    CHK_EQ( 1, s1.fNet->getNumPendingReqs(s3.myEndpoint) );

    // S3 accepts its first entry and the leave request, S1 appends the
    // config that removes S3 and commits it with S2.
    CHK_TRUE( s1.raftServer->remove_srv(3)->get_accepted() );
    CHK_TRUE( s1.fNet->execReqResp(s3.myEndpoint) );
    CHK_TRUE( s1.fNet->execReqResp(s3.myEndpoint) );
    uint64_t T = b + K + 1;
    CHK_EQ( T, s1.raftServer->get_last_log_idx() );
    ptr<peer> p3 = s1.fNet->getSrvToLeave(s1.raftServer.get());
    CHK_NONNULL( p3.get() );
    CHK_EQ( 3, p3->get_id() );
    CHK_GT( drain_peer(s1, s2.myEndpoint, 100), -1 );
    CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );
    CHK_EQ( T, s1.raftServer->get_committed_log_idx() );

    // S3 gets one entry per heartbeat.
    for (int32 rr = 1; rr < response_limit; ++rr) {
        uint64_t matched = p3->get_matched_idx();
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        CHK_TRUE( s1.fNet->execReqResp(s3.myEndpoint) );
        drain_peer(s1, s2.myEndpoint, 100);
        CHK_GT( p3->get_matched_idx(), matched );
        CHK_TRUE( p3 == s1.fNet->getSrvToLeave(s1.raftServer.get()) );
    }
    CHK_GT( T, s3.raftServer->get_last_log_idx() );

    // `response_limit_` heartbeats since the commit: S3 is removed.
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_NULL( s1.fNet->getSrvToLeave(s1.raftServer.get()).get() );
    CHK_NULL( s1.fNet->getPeer(s1.raftServer.get(), 3).get() );

    print_stats(pkgs);

    fail_pending_requests(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

// S1 removes S3 while S2's acknowledgement of the removal config is held. The
// config is created by S3's late leave response, or, while that response is
// held, by the count (`forced`).
int leaving_server_gets_removal_commit_test(bool forced) {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    removed_servers.clear();
    uint64_t b = 0;
    CHK_Z( start_group_for_leave_test(pkgs, b) );
    int32 leave_limit = raft_server::get_raft_limits().leave_limit_;
    int32 hb_ms = s1.raftServer->get_current_params().heart_beat_interval_;

    // S3 accepts the leave request, its response is held.
    CHK_TRUE( s1.raftServer->remove_srv(3)->get_accepted() );
    CHK_TRUE( s1.fNet->delieverReqTo(s3.myEndpoint) );
    CHK_EQ( 1, s1.fNet->getNumPendingResps(s3.myEndpoint) );

    if (forced) {
        // `leave_limit_` heartbeats: S1 appends the config that removes S3.
        for (int32 ii = 0; ii < leave_limit; ++ii) {
            CHK_NULL( s1.fNet->getSrvToLeave(s1.raftServer.get()).get() );
            if (ii + 1 == leave_limit) {
                // S3 has not answered for longer than the response timeout.
                s1.fNet->agePeerResponse( s1.raftServer.get(), 3,
                                          (leave_limit + 1) * hb_ms );
            }
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
            if (ii + 1 < leave_limit) drain_peer(s1, s2.myEndpoint, 100);
        }
    } else {
        // S3's leave response comes after the response timeout.
        s1.fNet->agePeerResponse( s1.raftServer.get(), 3,
                                  (leave_limit + 1) * hb_ms );
        CHK_TRUE( s1.fNet->handleRespFrom(s3.myEndpoint) );
    }
    uint64_t T = b + 1;
    CHK_EQ( T, s1.raftServer->get_last_log_idx() );
    ptr<peer> p3 = s1.fNet->getSrvToLeave(s1.raftServer.get());
    CHK_NONNULL( p3.get() );
    CHK_EQ( 3, p3->get_id() );

    // S2 stores the config, its acknowledgement is held.
    for (size_t ii = 0; ii < 5; ++ii) {
        CHK_TRUE( s1.fNet->delieverReqTo(s2.myEndpoint) );
        if (s2.raftServer->get_last_log_idx() >= T) break;
        CHK_TRUE( s1.fNet->handleRespFrom(s2.myEndpoint) );
    }
    CHK_EQ( T, s2.raftServer->get_last_log_idx() );
    CHK_EQ( 1, s1.fNet->getNumPendingResps(s2.myEndpoint) );

    // The count waits for the commit.
    for (int32 ii = 0; ii < 2 * leave_limit; ++ii) {
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    }
    CHK_GT( T, s1.raftServer->get_committed_log_idx() );
    CHK_TRUE( p3 == s1.fNet->getSrvToLeave(s1.raftServer.get()) );
    CHK_EQ( 0, p3->get_hb_cnt_since_leave() );

    // S1 commits the config with S2, then gets S3's leave response.
    CHK_TRUE( s1.fNet->handleRespFrom(s2.myEndpoint) );
    CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );
    CHK_EQ( T, s1.raftServer->get_committed_log_idx() );
    if (forced) {
        // The held leave response comes after the response timeout.
        s1.fNet->agePeerResponse( s1.raftServer.get(), 3,
                                  (leave_limit + 1) * hb_ms );
        CHK_TRUE( s1.fNet->handleRespFrom(s3.myEndpoint) );
    }
    CHK_TRUE( p3 == s1.fNet->getSrvToLeave(s1.raftServer.get()) );

    // Heartbeats deliver the commit to S3.
    for (size_t ii = 0; ii < 10; ++ii) {
        if (!s1.fNet->getPeer(s1.raftServer.get(), 3)) break;
        if (!s1.fNet->getNumPendingReqs(s3.myEndpoint)) {
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        }
        s1.fNet->execReqResp(s3.myEndpoint);
        drain_peer(s1, s2.myEndpoint, 100);
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // S3 has applied the config that removes it.
    std::vector< ptr<srv_config> > s3_configs;
    s3.raftServer->get_srv_config_all(s3_configs);
    CHK_EQ( 2, s3_configs.size() );
    CHK_TRUE( got_removed_from_cluster(s3.myId) );
    CHK_NULL( s1.fNet->getSrvToLeave(s1.raftServer.get()).get() );
    CHK_NULL( s1.fNet->getPeer(s1.raftServer.get(), 3).get() );

    print_stats(pkgs);

    fail_pending_requests(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

// S1 removes S2, its only peer, while S2's leave response is held, so the
// count creates the config that removes S2.
int two_node_forced_removal_gets_commit_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    std::vector<RaftPkg*> pkgs = {&s1, &s2};

    removed_servers.clear();
    uint64_t b = 0;
    CHK_Z( start_group_for_leave_test(pkgs, b) );
    int32 leave_limit = raft_server::get_raft_limits().leave_limit_;

    // S2 accepts the leave request, its response is held.
    CHK_TRUE( s1.raftServer->remove_srv(2)->get_accepted() );
    CHK_TRUE( s1.fNet->delieverReqTo(s2.myEndpoint) );
    CHK_EQ( 1, s1.fNet->getNumPendingResps(s2.myEndpoint) );

    // `leave_limit_` heartbeats: S1 appends the config and commits it alone.
    for (int32 ii = 0; ii < leave_limit; ++ii) {
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    }
    uint64_t T = b + 1;
    CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );
    CHK_EQ( T, s1.raftServer->get_committed_log_idx() );
    ptr<peer> p2 = s1.fNet->getSrvToLeave(s1.raftServer.get());
    CHK_NONNULL( p2.get() );
    CHK_EQ( 2, p2->get_id() );

    // S1 gets the leave response, then heartbeats deliver the commit to S2.
    CHK_TRUE( s1.fNet->handleRespFrom(s2.myEndpoint) );
    for (size_t ii = 0; ii < 10; ++ii) {
        if (!s1.fNet->getPeer(s1.raftServer.get(), 2)) break;
        if (!s1.fNet->getNumPendingReqs(s2.myEndpoint)) {
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        }
        s1.fNet->execReqResp(s2.myEndpoint);
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // S2 has applied the config that removes it.
    std::vector< ptr<srv_config> > s2_configs;
    s2.raftServer->get_srv_config_all(s2_configs);
    CHK_EQ( 1, s2_configs.size() );
    CHK_TRUE( got_removed_from_cluster(s2.myId) );
    CHK_NULL( s1.fNet->getSrvToLeave(s1.raftServer.get()).get() );
    CHK_NULL( s1.fNet->getPeer(s1.raftServer.get(), 2).get() );

    print_stats(pkgs);

    fail_pending_requests(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

// S1 adds S6 as a new joiner (J), removes S4 (R), then promotes S6 (P): R and
// P have the same servers. S2, whose state machine is behind these configs,
// is elected and applies them as the leader.
int new_leader_drops_removal_before_promotion_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    RaftPkg s4(f_base, 4, "S4");
    RaftPkg s5(f_base, 5, "S5");
    RaftPkg s6(f_base, 6, "S6");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3, &s4, &s5};
    std::vector<RaftPkg*> all = {&s1, &s2, &s3, &s4, &s5, &s6};

    removed_servers.clear();
    uint64_t b = 0;
    CHK_Z( start_group_for_leave_test(pkgs, b, {&s6}) );
    raft_params param = s1.raftServer->get_current_params();
    param.use_new_joiner_type_ = true;
    s1.raftServer->update_params(param);
    // S2's state machine stays behind until S2 is the leader.
    s2.raftServer->pause_state_machine_execution();

    // S1 appends J after the log sync to S6.
    uint64_t j = b + 1;
    CHK_TRUE( s1.raftServer->add_srv( *s6.getTestMgr()->get_srv_config() )
                  ->get_accepted() );
    for (size_t ii = 0; ii < 20 && s1.raftServer->get_last_log_idx() < j; ++ii) {
        s1.fNet->execReqResp(s6.myEndpoint);
    }
    CHK_EQ( j, s1.raftServer->get_last_log_idx() );
    // J is committed without S6's acknowledgement.
    for (RaftPkg* ff: {&s2, &s3, &s4, &s5}) {
        CHK_GT( drain_peer(s1, ff->myEndpoint, 100), -1 );
    }
    CHK_Z( wait_for_sm_exec({&s1, &s3, &s4, &s5}, COMMIT_TIMEOUT_SEC) );
    CHK_EQ( j, s1.raftServer->get_committed_log_idx() );
    ptr<peer> p6 = s1.fNet->getPeer(s1.raftServer.get(), 6);
    CHK_NONNULL( p6.get() );
    CHK_TRUE( p6->get_config().is_new_joiner() );

    // S1 removes S4, and S4 gets that removal.
    uint64_t r = b + 2;
    CHK_TRUE( s1.raftServer->remove_srv(4)->get_accepted() );
    CHK_TRUE( s1.fNet->delieverReqTo(s4.myEndpoint) );
    CHK_TRUE( s1.fNet->handleRespFrom(s4.myEndpoint) );
    CHK_EQ( r, s1.raftServer->get_last_log_idx() );
    for (RaftPkg* ff: {&s2, &s3, &s5}) {
        CHK_GT( drain_peer(s1, ff->myEndpoint, 100), -1 );
    }
    for ( size_t ii = 0;
          ii < 10 && s1.fNet->getPeer(s1.raftServer.get(), 4);
          ++ii ) {
        if (!s1.fNet->getNumPendingReqs(s4.myEndpoint)) {
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        }
        s1.fNet->execReqResp(s4.myEndpoint);
    }
    for (RaftPkg* ff: {&s2, &s3, &s5}) {
        CHK_GT( drain_peer(s1, ff->myEndpoint, 100), -1 );
    }
    CHK_Z( wait_for_sm_exec({&s1, &s3, &s4, &s5}, COMMIT_TIMEOUT_SEC) );
    CHK_NULL( s1.fNet->getPeer(s1.raftServer.get(), 4).get() );
    CHK_TRUE( got_removed_from_cluster(s4.myId) );

    // S6 catches up, and S1 promotes it with P.
    uint64_t p = b + 3;
    for (size_t ii = 0; ii < 20 && s1.raftServer->get_committed_log_idx() < p; ++ii) {
        if (!s1.fNet->getNumPendingReqs(s6.myEndpoint)) {
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        }
        s1.fNet->execReqResp(s6.myEndpoint);
        for (RaftPkg* ff: {&s2, &s3, &s5}) drain_peer(s1, ff->myEndpoint, 100);
        CHK_Z( wait_for_sm_exec({&s1, &s3, &s5}, COMMIT_TIMEOUT_SEC) );
    }
    CHK_EQ( p, s1.raftServer->get_committed_log_idx() );
    CHK_FALSE( s1.raftServer->get_srv_config(6)->is_new_joiner() );
    CHK_GT( j, s2.raftServer->get_committed_log_idx() );

    // Applying a config marks the leader alive again, so S5 applies P first.
    CHK_Z( wait_for_sm_exec({&s1, &s5}, COMMIT_TIMEOUT_SEC) );
    restart_behind(s2);
    // S5 stops hearing S1, and S2, whose config still has five servers, is
    // elected with S1 and S5.
    s5.fTimer->invoke( timer_task_type::election_timer );
    for (RaftPkg* dst: all) {
        if (dst != &s5) s5.fNet->makeReqFailAll(dst->myEndpoint);
    }
    s1.raftServer->yield_leadership(true);
    CHK_FALSE( s1.raftServer->is_leader() );
    s2.fTimer->invoke( timer_task_type::election_timer );
    for (size_t ii = 0; ii < 10 && !s2.raftServer->is_leader(); ++ii) {
        s2.fNet->execReqResp(s1.myEndpoint);
        s2.fNet->execReqResp(s5.myEndpoint);
        s2.fNet->makeReqFailAll(s3.myEndpoint);
        s2.fNet->makeReqFailAll(s4.myEndpoint);
    }
    CHK_TRUE( s2.raftServer->is_leader() );
    uint64_t own = s2.raftServer->get_last_log_idx();
    CHK_EQ( p + 1, own );

    // S2 commits its own entry with S1 and S5.
    for ( size_t ii = 0;
          ii < 20 && s2.raftServer->get_target_committed_log_idx() < own;
          ++ii ) {
        for (RaftPkg* ff: {&s1, &s5}) {
            if (!s2.fNet->getNumPendingReqs(ff->myEndpoint)) {
                s2.fTimer->invoke( timer_task_type::heartbeat_timer );
                s2.fNet->makeReqFailAll(s3.myEndpoint);
                s2.fNet->makeReqFailAll(s4.myEndpoint);
            }
            s2.fNet->execReqResp(ff->myEndpoint);
        }
    }
    CHK_EQ( own, s2.raftServer->get_target_committed_log_idx() );

    // S2 applies J, R and P as the leader: R is not the newest membership
    // change, so S4 is removed at once.
    s2.raftServer->resume_state_machine_execution();
    CHK_Z( wait_for_sm_exec({&s2}, COMMIT_TIMEOUT_SEC) );
    CHK_NULL( s2.fNet->getSrvToLeave(s2.raftServer.get()).get() );
    CHK_NULL( s2.fNet->getPeer(s2.raftServer.get(), 4).get() );

    print_stats(pkgs);

    fail_pending_requests(all);
    for (RaftPkg* pp: all) pp->raftServer->shutdown();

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

int deny_leave_from_invalid_leader_test(bool leave_first) {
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
    CHK_Z( launch_servers( pkgs, &custom_params, false, callback ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    // S1 commits logs with S2 only.
    uint64_t s3_last_idx = s3.raftServer->get_last_log_idx();
    for (size_t ii = 0; ii < 5; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        CHK_TRUE( s1.raftServer->append_entries( {msg} )->get_accepted() );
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

    // S3's first append would roll back S2's committed logs.
    s3.fTimer->invoke( timer_task_type::heartbeat_timer );
    s3.fNet->makeReqFailAll( s1_addr );
    if (leave_first) {
        // It does not reach S2.
        s3.fNet->makeReqFailAll( s2_addr );
        CHK_Z( num_rejections );
    } else {
        // S2 refuses it.
        s3.fNet->execReqResp( s2_addr );
        CHK_EQ( 1, num_rejections );
    }
    uint64_t rejected_term = s3.raftServer->get_term();

    // S3 commits logs alone, so that it can change the configuration.
    for (size_t ii = 0; ii < 3; ++ii) {
        std::string test_msg = "invalid" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        CHK_TRUE( s3.raftServer->append_entries( {msg} )->get_accepted() );
        if (leave_first) {
            s3.fNet->makeReqFailAll( s2_addr );
        }
    }
    CHK_Z( wait_for_sm_exec({&s3}, COMMIT_TIMEOUT_SEC) );
    for (size_t ii = 0; ii < 10 && s3.fNet->getNumPendingReqs(s2_addr); ++ii) {
        if (leave_first) {
            s3.fNet->makeReqFailAll( s2_addr );
        } else {
            s3.fNet->execReqResp( s2_addr );
        }
    }
    CHK_Z( s3.fNet->getNumPendingReqs(s2_addr) );
    CHK_EQ( s2_commit_idx, s2.raftServer->get_committed_log_idx() );

    // S3 removes S2.
    if (leave_first) {
        // The leave request waits for an append in flight, which fails, so
        // the leave goes first on the next connection.
        s3.fTimer->invoke( timer_task_type::heartbeat_timer );
        s3.fNet->makeReqFailAll( s1_addr );
        CHK_EQ( 1, s3.fNet->getNumPendingReqs(s2_addr) );
        CHK_TRUE( s3.raftServer->remove_srv(2)->get_accepted() );
        s3.fNet->makeReqFailAll( s2_addr );
        s3.fTimer->invoke( timer_task_type::heartbeat_timer );
        s3.fNet->makeReqFailAll( s1_addr );
    } else {
        CHK_TRUE( s3.raftServer->remove_srv(2)->get_accepted() );
    }
    ptr<req_msg> leave_req = s3.fNet->getFirstPendingReq( s2_addr );
    CHK_NONNULL( leave_req.get() );
    CHK_EQ( msg_type::leave_cluster_request, leave_req->get_type() );
    CHK_TRUE( s3.fNet->delieverReqTo( s2_addr ) );
    ptr<resp_msg> leave_resp = s3.fNet->getFirstPendingResp( s2_addr );
    CHK_NONNULL( leave_resp.get() );
    CHK_EQ( msg_type::leave_cluster_response, leave_resp->get_type() );
    if (leave_first) {
        // S2 has refused nothing of this term yet, so it takes the leave.
        CHK_TRUE( leave_resp->get_accepted() );
        CHK_TRUE( s3.fNet->handleRespFrom( s2_addr ) );
        CHK_EQ( 2, s2.fNet->getStepsToDown(s2.raftServer.get()) );

        // Then S2 refuses the append that would roll back its committed logs,
        // which cancels the step-down.
        for (size_t ii = 0; ii < 10 && !num_rejections; ++ii) {
            if (!s3.fNet->getNumPendingReqs(s2_addr)) {
                s3.fTimer->invoke( timer_task_type::heartbeat_timer );
                s3.fNet->makeReqFailAll( s1_addr );
            }
            s3.fNet->execReqResp( s2_addr );
        }
        CHK_EQ( 1, num_rejections );
    } else {
        // S2 refuses the leave request of the rejected term.
        CHK_FALSE( leave_resp->get_accepted() );
        CHK_TRUE( s3.fNet->handleRespFrom( s2_addr ) );
        CHK_NULL( s3.fNet->getSrvToLeave( s3.raftServer.get() ).get() );
    }
    CHK_EQ( rejected_term, s2.raftServer->get_term() );
    CHK_EQ( s2_commit_idx, s2.raftServer->get_committed_log_idx() );
    CHK_Z( s2.fNet->getStepsToDown(s2.raftServer.get()) );

    // S3 drops S2 from its own config after `leave_limit_` heartbeats.
    for (size_t ii = 0; ii < 20 && s3.raftServer->get_srv_config(2); ++ii) {
        s3.fTimer->invoke( timer_task_type::heartbeat_timer );
        s3.fNet->makeReqFailAll( s1_addr );
        s3.fNet->execReqResp( s2_addr );
        CHK_Z( wait_for_sm_exec({&s3}, COMMIT_TIMEOUT_SEC) );
    }
    CHK_NULL( s3.raftServer->get_srv_config(2).get() );

    // Then from its peers, once S2 has not answered for `leave_limit_`
    // heartbeat intervals, and sends nothing more to it.
    TestSuite::sleep_ms( raft_server::get_raft_limits().leave_limit_ *
                         custom_params.heart_beat_interval_ + 100 );
    s3.fTimer->invoke( timer_task_type::heartbeat_timer );
    s3.fNet->makeReqFailAll( s1_addr );
    CHK_EQ( -1, s3.raftServer->get_peer_info(2).id_ );
    CHK_Z( s3.fNet->getNumPendingReqs(s2_addr) );

    // Past the two election timeouts that a removal waits for, S2 still
    // starts pre-votes.
    s2.fTimer->invoke( timer_task_type::election_timer );
    s2.fTimer->invoke( timer_task_type::election_timer );
    CHK_TRUE( s2.getTestMgr()->read_state()->is_election_timer_allowed() );
    CHK_GT( s2.fNet->getNumPendingReqs(s3_addr), 0 );
    CHK_EQ( msg_type::pre_vote_request,
            s2.fNet->getFirstPendingReq(s3_addr)->get_type() );

    // A leave request of a later term is taken.
    ptr<req_msg> later_leave = cs_new<req_msg>( rejected_term + 1,
                                                msg_type::leave_cluster_request,
                                                1,
                                                2,
                                                0,
                                                s2_commit_idx,
                                                s2_commit_idx );
    CHK_TRUE( s2.fNet->gotMsg( later_leave )->get_accepted() );
    CHK_EQ( 2, s2.fNet->getStepsToDown(s2.raftServer.get()) );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int deny_warning_from_invalid_leader_test(bool warning_first) {
    // The out-of-log-range warning of a leader that tried to roll back
    // committed logs must not end a candidacy, mark the leader alive, or
    // keep the server out of elections, whether it arrives before or after
    // the append that the server refuses.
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
    CHK_Z( launch_servers( pkgs, &custom_params, false, callback ) );
    CHK_Z( make_group( pkgs ) );

    for (RaftPkg* pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    // S1 commits logs with S2 only.
    uint64_t s3_last_idx = s3.raftServer->get_last_log_idx();
    for (size_t ii = 0; ii < 5; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        CHK_TRUE( s1.raftServer->append_entries( {msg} )->get_accepted() );
    }
    uint64_t s1_last_idx = s1.raftServer->get_last_log_idx();
    for (size_t ii = 0;
         ii < 10 && s2.raftServer->get_committed_log_idx() < s1_last_idx;
         ++ii) {
        s1.fNet->execReqResp( s2_addr );
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }
    s1.fNet->makeReqFailAll( s3_addr );
    CHK_EQ( s3_last_idx + 5, s2.raftServer->get_committed_log_idx() );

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
    const uint64_t rejected_term = s3.raftServer->get_term();
    out_of_log_msg ool_msg;
    ool_msg.start_idx_of_leader_ = s3.raftServer->get_last_log_idx();

    if (warning_first) {
        // The warning of S3 arrives first, ahead of its append in flight:
        // S2 is out of its log range.
        custom_notification_msg msg(custom_notification_msg::out_of_log_range_warning);
        msg.ctx_ = ool_msg.serialize();
        ptr<req_msg> req = cs_new<req_msg>( rejected_term,
                                            msg_type::custom_notification_request,
                                            3,
                                            2,
                                            0,
                                            s3.raftServer->get_last_log_idx(),
                                            s3.raftServer->get_committed_log_idx() );
        req->log_entries().push_back(
            cs_new<log_entry>(0, msg.serialize(), log_val_type::custom) );
        CHK_TRUE( s2.fNet->gotMsg( req )->get_accepted() );
        CHK_TRUE( s2.fNet->isServerOutOfLogRange(s2.raftServer.get()) );
    }

    // S2 refuses the first append of S3, which would roll back its
    // committed logs.
    s3.fTimer->invoke( timer_task_type::heartbeat_timer );
    s3.fNet->makeReqFailAll( s1_addr );
    s3.fNet->execReqResp( s2_addr );
    s3.fNet->makeReqFailAll( s2_addr );
    CHK_EQ( 1, num_rejections );
    CHK_EQ( rejected_term, s2.raftServer->get_term() );
    CHK_FALSE( s2.fNet->isServerOutOfLogRange(s2.raftServer.get()) );

    // S2 times out and pre-votes.
    s2.fTimer->invoke( timer_task_type::election_timer );
    CHK_GT( s2.fNet->getNumPendingReqs(s1_addr) +
            s2.fNet->getNumPendingReqs(s3_addr), 0 );
    s2.fNet->makeReqFailAll( s1_addr );
    s2.fNet->makeReqFailAll( s3_addr );
    CHK_TRUE( s2.fNet->getServerRole(s2.raftServer.get()) == srv_role::candidate );

    if (!warning_first) {
        // The warning of S3 changes nothing.
        CHK_Z( send_custom_notification( s3, s2,
                                         custom_notification_msg::out_of_log_range_warning,
                                         rejected_term, ool_msg.serialize() ) );
        CHK_FALSE( s2.fNet->isServerOutOfLogRange(s2.raftServer.get()) );
        CHK_TRUE( s2.fNet->getServerRole(s2.raftServer.get()) == srv_role::candidate );
        CHK_EQ( rejected_term, s2.raftServer->get_term() );
    }

    // S2 still grants pre-votes.
    ptr<req_msg> prevote = cs_new<req_msg>( rejected_term,
                                            msg_type::pre_vote_request,
                                            1,
                                            2,
                                            0,
                                            s1_last_idx,
                                            s1_last_idx );
    CHK_TRUE( s2.fNet->gotMsg( prevote )->get_accepted() );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int invalid_leave_keeps_committed_removal_test() {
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
    CHK_Z( launch_servers( pkgs, &custom_params, false, callback ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    // S1 commits logs with S2 and S4 only.
    for (size_t ii = 0; ii < 5; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        CHK_TRUE( s1.raftServer->append_entries( {msg} )->get_accepted() );
    }
    uint64_t s1_last_idx = s1.raftServer->get_last_log_idx();
    for (size_t ii = 0;
         ii < 20 && ( s2.raftServer->get_committed_log_idx() < s1_last_idx ||
                      s4.raftServer->get_committed_log_idx() < s1_last_idx );
         ++ii) {
        s1.fNet->execReqResp( s2_addr );
        s1.fNet->execReqResp( s4_addr );
        s1.fNet->makeReqFailAll( s3_addr );
        if (!s1.fNet->getNumPendingReqs(s2_addr)) {
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        }
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }
    s1.fNet->makeReqFailAll( s3_addr );
    CHK_EQ( s1_last_idx, s2.raftServer->get_committed_log_idx() );

    // S1 removes S2 with the quorum of S1 and S4, and S2 commits its removal.
    CHK_TRUE( s1.raftServer->remove_srv(2)->get_accepted() );
    for (size_t ii = 0;
         ii < 30 && ( s2.raftServer->get_srv_config(2) ||
                      s4.raftServer->get_srv_config(2) );
         ++ii) {
        s1.fNet->execReqResp( s2_addr );
        s1.fNet->execReqResp( s4_addr );
        s1.fNet->makeReqFailAll( s3_addr );
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    }
    s1.fNet->makeReqFailAll( s2_addr );
    s1.fNet->makeReqFailAll( s3_addr );
    s1.fNet->makeReqFailAll( s4_addr );
    CHK_NULL( s2.raftServer->get_srv_config(2).get() );
    CHK_NULL( s4.raftServer->get_srv_config(2).get() );
    CHK_EQ( 2, s2.fNet->getStepsToDown(s2.raftServer.get()) );
    uint64_t s2_commit_idx = s2.raftServer->get_committed_log_idx();

    // S1 goes away, and S3, which lags, wins a new term alone.
    s1.fNet->goesOffline();
    {
        raft_params param = s3.raftServer->get_current_params();
        param.custom_commit_quorum_size_ = 1;
        param.custom_election_quorum_size_ = 1;
        s3.raftServer->update_params(param);
    }
    s3.fTimer->invoke( timer_task_type::election_timer );
    CHK_TRUE( s3.raftServer->is_leader() );

    // S3 commits logs alone. Nothing of it reaches S2 or S4.
    s3.fTimer->invoke( timer_task_type::heartbeat_timer );
    s3.fNet->makeReqFailAll( s1_addr );
    s3.fNet->makeReqFailAll( s2_addr );
    s3.fNet->makeReqFailAll( s4_addr );
    for (size_t ii = 0; ii < 3; ++ii) {
        std::string test_msg = "invalid" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        CHK_TRUE( s3.raftServer->append_entries( {msg} )->get_accepted() );
        s3.fNet->makeReqFailAll( s1_addr );
        s3.fNet->makeReqFailAll( s2_addr );
        s3.fNet->makeReqFailAll( s4_addr );
    }
    CHK_Z( wait_for_sm_exec({&s3}, COMMIT_TIMEOUT_SEC) );
    for (size_t ii = 0; ii < 10 && s3.fNet->getNumPendingReqs(s2_addr); ++ii) {
        s3.fNet->makeReqFailAll( s2_addr );
    }
    CHK_Z( num_rejections );

    // S3 removes S2: its leave request goes first on the next connection.
    s3.fTimer->invoke( timer_task_type::heartbeat_timer );
    s3.fNet->makeReqFailAll( s1_addr );
    s3.fNet->makeReqFailAll( s4_addr );
    CHK_EQ( 1, s3.fNet->getNumPendingReqs(s2_addr) );
    CHK_TRUE( s3.raftServer->remove_srv(2)->get_accepted() );
    s3.fNet->makeReqFailAll( s2_addr );
    s3.fTimer->invoke( timer_task_type::heartbeat_timer );
    s3.fNet->makeReqFailAll( s1_addr );
    s3.fNet->makeReqFailAll( s4_addr );
    ptr<req_msg> leave_req = s3.fNet->getFirstPendingReq( s2_addr );
    CHK_NONNULL( leave_req.get() );
    CHK_EQ( msg_type::leave_cluster_request, leave_req->get_type() );
    CHK_TRUE( s3.fNet->delieverReqTo( s2_addr ) );
    ptr<resp_msg> leave_resp = s3.fNet->getFirstPendingResp( s2_addr );
    CHK_NONNULL( leave_resp.get() );
    CHK_TRUE( leave_resp->get_accepted() );
    CHK_TRUE( s3.fNet->handleRespFrom( s2_addr ) );

    // S2 refuses the append that would roll back its committed logs, and
    // keeps the step-down of its committed removal.
    for (size_t ii = 0; ii < 10 && !num_rejections; ++ii) {
        if (!s3.fNet->getNumPendingReqs(s2_addr)) {
            s3.fTimer->invoke( timer_task_type::heartbeat_timer );
            s3.fNet->makeReqFailAll( s1_addr );
            s3.fNet->makeReqFailAll( s4_addr );
        }
        s3.fNet->execReqResp( s2_addr );
    }
    CHK_EQ( 1, num_rejections );
    CHK_EQ( s2_commit_idx, s2.raftServer->get_committed_log_idx() );
    CHK_EQ( 2, s2.fNet->getStepsToDown(s2.raftServer.get()) );

    // Two election timeouts step S2 down, and it starts no pre-vote.
    s2.fTimer->invoke( timer_task_type::election_timer );
    s2.fTimer->invoke( timer_task_type::election_timer );
    CHK_FALSE( s2.getTestMgr()->read_state()->is_election_timer_allowed() );
    CHK_Z( s2.fNet->getNumPendingReqs(s1_addr) );
    CHK_Z( s2.fNet->getNumPendingReqs(s3_addr) );
    CHK_Z( s2.fNet->getNumPendingReqs(s4_addr) );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    s4.raftServer->shutdown();

    f_base->destroy();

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

    // The read of its response fails when the join would stall.
    const uint64_t response_ms =
        (uint64_t)raft_server::get_raft_limits().response_limit_ *
        s1_params.heart_beat_interval_;
    CHK_GT( s1.fNet->getFirstPendingReqTimeout(s2_addr), response_ms / 2 );
    CHK_GTEQ( response_ms, s1.fNet->getFirstPendingReqTimeout(s2_addr) );

    // One transient error: the request is scheduled for a retry.
    CHK_TRUE( s1.fNet->makeReqFail(s2_addr) );
    CHK_EQ( 1, s1.fTimer->getNumPendingTasks(0) );
    CHK_FALSE( join_failed );
    CHK_TRUE( joiner == s1.fNet->getServerToJoin(s1.raftServer.get()) );
    CHK_EQ( 0, s1.fNet->getNumPendingReqs(s2_addr) );

    // The retry fires; the network is healthy again. The join is half way
    // to its deadline, and so is the read of the retried request.
    s1.fNet->ageServerToJoinProgress(s1.raftServer.get(), response_ms / 2);
    s1.fTimer->invoke(0);
    _msg( "after the retry: %zu pending reqs to S2, joiner busy %d, "
          "join failed %d\n",
          s1.fNet->getNumPendingReqs(s2_addr),
          (int)joiner->is_busy(), (int)join_failed );

    // The retried request is sent.
    CHK_EQ( 1, s1.fNet->getNumPendingReqs(s2_addr) );
    CHK_EQ( type, (int)s1.fNet->getFirstPendingReq(s2_addr)->get_type() );
    CHK_GT( s1.fNet->getFirstPendingReqTimeout(s2_addr), 0 );
    CHK_GTEQ( response_ms / 2, s1.fNet->getFirstPendingReqTimeout(s2_addr) );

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

    // No client can be created for S2 when the retry fires. The heartbeat
    // task of the join ends it after the response timeout.
    f_base->removeNetwork(s2_addr);
    s1.fTimer->invoke(0);
    const int64_t response_ms =
        (int64_t)raft_server::get_raft_limits().response_limit_ *
        s1_params.heart_beat_interval_;
    auto check_join_ends = [&]() {
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        CHK_FALSE( join_failed );
        CHK_NONNULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
        s1.fNet->ageServerToJoinProgress(s1.raftServer.get(), 2 * response_ms);
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        CHK_TRUE( join_failed );
        CHK_NULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
        join_failed = false;
        return 0;
    };
    CHK_Z( check_join_ends() );

    // So does a join whose invitation has no client.
    CHK_Z( s1.raftServer->add_srv( *s2.getTestMgr()->get_srv_config() )
               ->get_result_code() );
    CHK_Z( check_join_ends() );

    // And a join whose invitation S2 never answers.
    f_base->addNetwork(s2.fNet);
    CHK_Z( s1.raftServer->add_srv( *s2.getTestMgr()->get_srv_config() )
               ->get_result_code() );
    CHK_EQ( 1, s1.fNet->getNumPendingReqs(s2_addr) );
    CHK_Z( check_join_ends() );

    // S2 can be added again at once.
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

// Raft Figure 8: S1 leads term `t3` over a 101-entry tail of term `t1` that S3 (term
// T2) does not hold, and S2 has stored S1's first batch, but S1 has not seen the
// acknowledgement yet. Never fail S1's requests to S2 after this: it would drop it.
static int setup_held_figure8_ack(RaftPkg& s1, RaftPkg& s2, RaftPkg& s3,
                                  uint64_t& b, uint64_t& t1, uint64_t& t3,
                                  uint64_t& own_term_start) {
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};
    const std::string& s1_addr = s1.myEndpoint;
    const std::string& s2_addr = s2.myEndpoint;
    const std::string& s3_addr = s3.myEndpoint;

    raft_params custom_params;
    custom_params.election_timeout_lower_bound_ = 0;
    custom_params.election_timeout_upper_bound_ = 10000;
    custom_params.heart_beat_interval_ = 5000;
    custom_params.client_req_timeout_ = 1000000;
    custom_params.snapshot_distance_ = 0;
    custom_params.reserved_log_items_ = 0;
    CHK_Z( launch_servers( pkgs, &custom_params ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.leadership_expiry_ = -1;
        pp->raftServer->update_params(param);
    }

    auto append_msg = [](RaftPkg& pkg, const std::string& str) {
        ptr<buffer> msg = buffer::alloc(str.size() + 1);
        msg->put(str);
        pkg.raftServer->append_entries( {msg} );
    };
    auto matched_on_s1 = [&](int peer_id) {
        return s1.fNet->getPeerMatchedIdx(s1.raftServer.get(), peer_id);
    };

    // Committed base, on every server.
    for (size_t ii = 0; ii < 5; ++ii) {
        append_msg(s1, "base" + std::to_string(ii));
    }
    b = s1.raftServer->get_last_log_idx();
    for (size_t ii = 0; ii < 5; ++ii) {
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
        if ( s2.raftServer->get_committed_log_idx() == b &&
             s3.raftServer->get_committed_log_idx() == b ) break;
    }
    t1 = s1.raftServer->get_term();
    TestSuite::Msg mm;
    mm << "base: last idx " << b << ", term " << t1 << std::endl;
    CHK_EQ( b, s1.raftServer->get_committed_log_idx() );
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    // S1 appends more than one batch in term T1, replicated to nobody.
    const size_t NUM_OLD = 101;
    for (size_t ii = 0; ii < NUM_OLD; ++ii) {
        append_msg(s1, "old" + std::to_string(ii));
    }
    s1.fNet->makeReqFailAll(s2_addr);
    s1.fNet->makeReqFailAll(s3_addr);
    mm << "S1 last idx " << s1.raftServer->get_last_log_idx()
       << ", S2 " << s2.raftServer->get_last_log_idx()
       << ", S3 " << s3.raftServer->get_last_log_idx()
       << ", S1 commit " << s1.raftServer->get_target_committed_log_idx()
       << std::endl;
    CHK_EQ( b + NUM_OLD, s1.raftServer->get_last_log_idx() );
    CHK_EQ( b, s2.raftServer->get_last_log_idx() );
    CHK_EQ( b, s3.raftServer->get_last_log_idx() );
    CHK_EQ( b, s1.raftServer->get_target_committed_log_idx() );

    // Term T2: S3 is elected with S2's vote, and its first entry stays on S3.
    s2.fTimer->invoke( timer_task_type::election_timer );
    s2.fNet->makeReqFailAll(s1_addr);
    s2.fNet->makeReqFailAll(s3_addr);
    s3.fTimer->invoke( timer_task_type::election_timer );
    // Pre-vote, S1 then S2.
    s3.fNet->execReqResp(s1_addr);
    s3.fNet->execReqResp(s2_addr);
    // Vote: S1 denies (its log is longer) but moves to T2, S2 grants.
    s3.fNet->execReqResp(s1_addr);
    s3.fNet->execReqResp(s2_addr);
    CHK_TRUE( s3.raftServer->is_leader() );
    s3.fNet->makeReqFailAll(s1_addr);
    s3.fNet->makeReqFailAll(s2_addr);

    uint64_t t2 = s3.raftServer->get_term();
    mm << "T2 " << t2 << ", S3 last idx " << s3.raftServer->get_last_log_idx()
       << " term " << s3.getTestMgr()->get_inmem_log_store()->term_at(b + 1)
       << ", S2 last idx " << s2.raftServer->get_last_log_idx()
       << ", S1 last idx " << s1.raftServer->get_last_log_idx() << std::endl;
    CHK_GT( t2, t1 );
    CHK_EQ( b + 1, s3.raftServer->get_last_log_idx() );
    CHK_EQ( t2, s3.getTestMgr()->get_inmem_log_store()->term_at(b + 1) );
    CHK_EQ( b, s2.raftServer->get_last_log_idx() );
    CHK_FALSE( s1.raftServer->is_leader() );
    CHK_EQ( b + NUM_OLD, s1.raftServer->get_last_log_idx() );

    // Term T3: S1 is elected with S2's vote.
    s1.fTimer->invoke( timer_task_type::election_timer );
    // Pre-vote and vote, S2 only.
    s1.fNet->execReqResp(s2_addr);
    s1.fNet->execReqResp(s2_addr);
    s1.fNet->makeReqFailAll(s3_addr);

    t3 = s1.raftServer->get_term();
    own_term_start = s1.raftServer->get_log_idx_at_becoming_leader();
    mm << "T3 " << t3 << ", S1 leader " << s1.raftServer->is_leader()
       << ", first log of T3 " << own_term_start
       << ", matched S2 " << matched_on_s1(2) << std::endl;
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_GT( t3, t2 );
    CHK_EQ( b + NUM_OLD + 1, own_term_start );

    // S2 rejects S1's first request, and S2 stores the next one, a full batch.
    s1.fNet->execReqResp(s2_addr);
    ptr<req_msg> batch = s1.fNet->getFirstPendingReq(s2_addr);
    CHK_NONNULL( batch.get() );
    mm << "batch to S2: prev idx " << batch->get_last_log_idx()
       << ", entries " << batch->log_entries().size() << std::endl;
    CHK_EQ( b, batch->get_last_log_idx() );
    CHK_EQ( 100, batch->log_entries().size() );
    CHK_TRUE( s1.fNet->delieverReqTo(s2_addr) );

    mm << "S2 last idx " << s2.raftServer->get_last_log_idx()
       << " term " << s2.raftServer->get_last_log_term()
       << ", pending acks " << s1.fNet->getNumPendingResps(s2_addr)
       << ", matched S2 " << matched_on_s1(2)
       << ", S1 commit " << s1.raftServer->get_target_committed_log_idx()
       << std::endl;
    CHK_EQ( b + 100, s2.raftServer->get_last_log_idx() );
    CHK_EQ( t1, s2.raftServer->get_last_log_term() );
    CHK_EQ( 1, s1.fNet->getNumPendingResps(s2_addr) );
    CHK_SM( matched_on_s1(2), b + 100 );
    CHK_EQ( b, s1.raftServer->get_target_committed_log_idx() );
    return 0;
}

static void fail_all_requests(const std::vector<RaftPkg*>& pkgs) {
    for (RaftPkg* src: pkgs) {
        for (RaftPkg* dst: pkgs) {
            if (src != dst) src->fNet->makeReqFailAll(dst->myEndpoint);
        }
    }
}

int deposed_leader_ignores_append_entries_response_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    uint64_t b = 0, t1 = 0, t3 = 0, own_term_start = 0;
    CHK_Z( setup_held_figure8_ack(s1, s2, s3, b, t1, t3, own_term_start) );

    // S1 resigns in T3, as on leadership expiry, then gets S2's acknowledgement.
    s1.raftServer->yield_leadership(true);
    CHK_FALSE( s1.raftServer->is_leader() );
    CHK_EQ( t3, s1.raftServer->get_term() );
    uint64_t matched_before = s1.fNet->getPeerMatchedIdx(s1.raftServer.get(), 2);
    CHK_TRUE( s1.fNet->handleRespFrom(s2.myEndpoint) );

    TestSuite::Msg mm;
    mm << "S1 term " << s1.raftServer->get_term()
       << ", matched S2 " << matched_before << " -> "
       << s1.fNet->getPeerMatchedIdx(s1.raftServer.get(), 2)
       << ", S1 commit " << s1.raftServer->get_target_committed_log_idx()
       << std::endl;
    // A follower takes no replication credit.
    CHK_EQ( matched_before, s1.fNet->getPeerMatchedIdx(s1.raftServer.get(), 2) );
    // `b + 1` onwards are of T1, and S3 can still overwrite them with S2's vote.
    CHK_EQ( b, s1.raftServer->get_target_committed_log_idx() );
    TestSuite::sleep_ms(500);
    CHK_Z( s1.getTestSm()->isCommitted("old0") );

    print_stats(pkgs);

    fail_all_requests(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int leader_ignores_append_entries_response_of_earlier_term_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};
    const std::string& s1_addr = s1.myEndpoint;
    const std::string& s2_addr = s2.myEndpoint;
    const std::string& s3_addr = s3.myEndpoint;

    uint64_t b = 0, t1 = 0, t3 = 0, own_term_start = 0;
    CHK_Z( setup_held_figure8_ack(s1, s2, s3, b, t1, t3, own_term_start) );

    auto matched_on_s1 = [&](int peer_id) {
        return s1.fNet->getPeerMatchedIdx(s1.raftServer.get(), peer_id);
    };
    TestSuite::Msg mm;

    // Term TA: S3 is elected with S2's vote, as S3's last log term T2 beats S2's T1.
    s2.fTimer->invoke( timer_task_type::election_timer );
    // S2's pre-vote, then its vote, to S3: S3 moves to S2's term and denies.
    for (size_t ii = 0; ii < 3; ++ii) {
        s2.fNet->execReqResp(s3_addr);
    }
    s2.fNet->makeReqFailAll(s1_addr);
    s2.fNet->makeReqFailAll(s3_addr);
    mm << "after S2's campaign: S2 term " << s2.raftServer->get_term()
       << " leader " << s2.raftServer->is_leader()
       << ", S3 term " << s3.raftServer->get_term()
       << " leader " << s3.raftServer->is_leader()
       << ", S1 term " << s1.raftServer->get_term() << std::endl;
    CHK_FALSE( s2.raftServer->is_leader() );
    CHK_FALSE( s3.raftServer->is_leader() );

    s3.fTimer->invoke( timer_task_type::election_timer );
    // Pre-vote, then vote, to S2 only.
    for (size_t ii = 0; ii < 5 && !s3.raftServer->is_leader(); ++ii) {
        s3.fNet->execReqResp(s2_addr);
    }
    s3.fNet->makeReqFailAll(s2_addr);
    uint64_t ta = s3.raftServer->get_term();
    mm << "TA " << ta << ", S3 leader " << s3.raftServer->is_leader()
       << ", S3 last idx " << s3.raftServer->get_last_log_idx() << std::endl;
    CHK_TRUE( s3.raftServer->is_leader() );
    CHK_GT( ta, t3 );
    CHK_EQ( b + 2, s3.raftServer->get_last_log_idx() );

    // S3 replicates to S1 only: S1 rolls back `b + 1 ..` and takes S3's log.
    for ( size_t ii = 0;
          ii < 10 && s1.raftServer->get_target_committed_log_idx() < b + 2;
          ++ii ) {
        if (!s3.fNet->getNumPendingReqs(s1_addr)) {
            s3.fTimer->invoke( timer_task_type::heartbeat_timer );
        }
        s3.fNet->execReqResp(s1_addr);
        s3.fNet->makeReqFailAll(s2_addr);
    }
    mm << "S1 term " << s1.raftServer->get_term()
       << " leader " << s1.raftServer->is_leader()
       << ", S1 last idx " << s1.raftServer->get_last_log_idx()
       << " term " << s1.raftServer->get_last_log_term()
       << ", S1 commit " << s1.raftServer->get_target_committed_log_idx()
       << ", S3 commit " << s3.raftServer->get_target_committed_log_idx()
       << ", pending acks from S2 " << s1.fNet->getNumPendingResps(s2_addr)
       << std::endl;
    CHK_FALSE( s1.raftServer->is_leader() );
    CHK_EQ( ta, s1.raftServer->get_term() );
    CHK_EQ( b + 2, s1.raftServer->get_last_log_idx() );
    CHK_EQ( ta, s1.raftServer->get_last_log_term() );
    CHK_EQ( b + 2, s3.raftServer->get_target_committed_log_idx() );
    CHK_EQ( 1, s1.fNet->getNumPendingResps(s2_addr) );

    // `yield_leadership` reads the config without `lock_`, so let S3's commit
    // thread apply its config first.
    for ( size_t ii = 0;
          ii < 300 && s3.raftServer->get_committed_log_idx() < b + 2;
          ++ii ) {
        TestSuite::sleep_ms(10);
    }
    CHK_EQ( b + 2, s3.raftServer->get_committed_log_idx() );

    // S1's takeover vote must reach S3 on a free, live client.
    s1.fNet->makeReqFailAll(s3_addr);
    CHK_TRUE( s1.fNet->forceRecreatePeerRpc(s1.raftServer.get(), 3) );

    // Term TB: S3 hands the leadership to S1, which S1 takes without a pre-vote.
    s3.raftServer->yield_leadership(false, 1);
    for (size_t ii = 0; ii < 5 && s3.raftServer->is_leader(); ++ii) {
        if (!s3.fNet->getNumPendingReqs(s1_addr)) {
            s3.fTimer->invoke( timer_task_type::heartbeat_timer );
        }
        s3.fNet->execReqResp(s1_addr);
        s3.fNet->makeReqFailAll(s2_addr);
    }
    // The takeover request.
    s3.fNet->execReqResp(s1_addr);
    // S1's vote, S3 only: S1's peer S2 is busy with the held acknowledgement.
    s1.fNet->execReqResp(s3_addr);
    uint64_t tb = s1.raftServer->get_term();
    uint64_t l2 = s1.raftServer->get_log_idx_at_becoming_leader();
    mm << "TB " << tb << ", S1 leader " << s1.raftServer->is_leader()
       << ", first log of TB " << l2
       << ", S1 commit " << s1.raftServer->get_target_committed_log_idx()
       << ", pending acks from S2 " << s1.fNet->getNumPendingResps(s2_addr)
       << std::endl;
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_GT( tb, ta );
    CHK_EQ( b + 3, l2 );
    CHK_EQ( 1, s1.fNet->getNumPendingResps(s2_addr) );

    // S2's acknowledgement of S1's T3 batch: `b + 4 ..` do not exist in S1's log now.
    mm << "matched S2 " << matched_on_s1(2) << ", next S2 "
       << s1.fNet->getPeerNextLogIdx(s1.raftServer.get(), 2)
       << ", matched S3 " << matched_on_s1(3) << std::endl;
    CHK_TRUE( s1.fNet->handleRespFrom(s2_addr) );
    mm << "after the acknowledgement: matched S2 " << matched_on_s1(2)
       << ", next S2 " << s1.fNet->getPeerNextLogIdx(s1.raftServer.get(), 2)
       << ", S1 commit " << s1.raftServer->get_target_committed_log_idx()
       << std::endl;
    // `l2` is on S1 only.
    CHK_SM( s1.raftServer->get_target_committed_log_idx(), l2 );

    // S3 and then S2 catch up with S1's term.
    for (size_t ii = 0; ii < 5 && matched_on_s1(3) < l2; ++ii) {
        if (!s1.fNet->getNumPendingReqs(s3_addr)) {
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        }
        s1.fNet->execReqResp(s3_addr);
    }
    mm << "matched S3 " << matched_on_s1(3)
       << ", S1 commit " << s1.raftServer->get_target_committed_log_idx()
       << std::endl;
    CHK_EQ( l2, s1.raftServer->get_target_committed_log_idx() );
    for ( size_t ii = 0;
          ii < 10 && s2.raftServer->get_target_committed_log_idx() < l2;
          ++ii ) {
        if (!s1.fNet->getNumPendingReqs(s2_addr)) {
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        }
        s1.fNet->execReqResp(s2_addr);
    }
    mm << "S2 last idx " << s2.raftServer->get_last_log_idx()
       << ", S2 commit " << s2.raftServer->get_target_committed_log_idx()
       << std::endl;
    CHK_EQ( l2, s2.raftServer->get_target_committed_log_idx() );
    CHK_Z( wait_for_sm_exec({&s1, &s2}, COMMIT_TIMEOUT_SEC) );
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );

    print_stats(pkgs);

    fail_all_requests(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int log_append_completion_after_step_down_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};
    const std::string& s2_addr = s2.myEndpoint;

    // Holds S1's `lock_` in a heartbeat until S1's log store has reported the
    // durable entry, so that the report waits for the lock while S1 resigns.
    std::atomic<bool> armed(false);
    std::atomic<bool> hb_ran(false);
    std::atomic<bool> hb_saw_leader(false);
    std::atomic<uint64_t> hb_durable_before(0);
    std::atomic<uint64_t> hb_durable_after(0);
    auto callback = [&](cb_func::Type type, cb_func::Param* param) {
        if ( type == cb_func::HeartBeat && param && param->myId == 1 &&
             armed.exchange(false) ) {
            ptr<log_store> ls = s1.getTestMgr()->load_log_store();
            hb_ran = true;
            hb_saw_leader = s1.raftServer->is_leader();
            hb_durable_before = ls->last_durable_index();
            uint64_t target = s1.raftServer->get_last_log_idx();
            for ( size_t ii = 0;
                  ii < 500 && ls->last_durable_index() < target;
                  ++ii ) {
                TestSuite::sleep_ms(10);
            }
            hb_durable_after = ls->last_durable_index();
            TestSuite::sleep_ms(300);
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

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    auto append_msg = [](RaftPkg& pkg, const std::string& str) {
        ptr<buffer> msg = buffer::alloc(str.size() + 1);
        msg->put(str);
        pkg.raftServer->append_entries( {msg} );
    };
    for (size_t ii = 0; ii < 5; ++ii) {
        append_msg(s1, "base" + std::to_string(ii));
    }
    uint64_t b = s1.raftServer->get_last_log_idx();
    for (size_t ii = 0; ii < 5; ++ii) {
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
        if ( s2.raftServer->get_committed_log_idx() == b &&
             s3.raftServer->get_committed_log_idx() == b ) break;
    }
    CHK_EQ( b, s1.raftServer->get_committed_log_idx() );

    // S1's own entries become durable 2 seconds after they are appended.
    {
        raft_params param = s1.raftServer->get_current_params();
        param.parallel_log_appending_ = true;
        s1.raftServer->update_params(param);
    }
    ptr<log_store> s1_ls = s1.getTestMgr()->load_log_store();
    s1.getTestMgr()->set_disk_delay(s1.raftServer.get(), 2000);
    s1_ls->flush();
    CHK_EQ( b, s1_ls->last_durable_index() );

    // S2 holds `b + 1`, S1 does not have it on disk yet.
    append_msg(s1, "x");
    for ( size_t ii = 0;
          ii < 5 && s1.fNet->getPeerMatchedIdx(s1.raftServer.get(), 2) < b + 1;
          ++ii ) {
        s1.fNet->execReqResp(s2_addr);
    }
    TestSuite::Msg mm;
    mm << "b " << b << ", matched S2 "
       << s1.fNet->getPeerMatchedIdx(s1.raftServer.get(), 2)
       << ", S1 durable " << s1_ls->last_durable_index()
       << ", S1 commit " << s1.raftServer->get_target_committed_log_idx()
       << std::endl;
    CHK_EQ( b + 1, s1.fNet->getPeerMatchedIdx(s1.raftServer.get(), 2) );
    CHK_EQ( b, s1_ls->last_durable_index() );
    CHK_EQ( b, s1.raftServer->get_target_committed_log_idx() );

    // The heartbeat resigns: S2 and S3 have not responded within the expiry.
    {
        raft_params param = s1.raftServer->get_current_params();
        param.leadership_expiry_ = 100;
        s1.raftServer->update_params(param);
    }
    armed = true;
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    mm << "heartbeat: ran " << hb_ran << ", saw leader " << hb_saw_leader
       << ", durable " << hb_durable_before << " -> " << hb_durable_after
       << ", S1 leader " << s1.raftServer->is_leader() << std::endl;
    CHK_TRUE( hb_ran );
    CHK_TRUE( hb_saw_leader );
    CHK_EQ( b, hb_durable_before.load() );
    CHK_EQ( b + 1, hb_durable_after.load() );
    CHK_FALSE( s1.raftServer->is_leader() );

    TestSuite::sleep_ms(500);
    mm << "S1 commit " << s1.raftServer->get_target_committed_log_idx() << std::endl;
    CHK_EQ( b, s1.raftServer->get_target_committed_log_idx() );

    print_stats(pkgs);

    fail_all_requests(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int deferred_follower_response_after_becoming_leader_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};
    const std::string& s1_addr = s1.myEndpoint;
    const std::string& s2_addr = s2.myEndpoint;
    const std::string& s3_addr = s3.myEndpoint;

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

    auto append_msg = [](RaftPkg& pkg, const std::string& str) {
        ptr<buffer> msg = buffer::alloc(str.size() + 1);
        msg->put(str);
        pkg.raftServer->append_entries( {msg} );
    };
    for (size_t ii = 0; ii < 5; ++ii) {
        append_msg(s1, "base" + std::to_string(ii));
    }
    uint64_t b = s1.raftServer->get_last_log_idx();
    for (size_t ii = 0; ii < 5; ++ii) {
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
        if ( s2.raftServer->get_committed_log_idx() == b &&
             s3.raftServer->get_committed_log_idx() == b ) break;
    }
    CHK_EQ( b, s1.raftServer->get_committed_log_idx() );

    // S1 lets S2 pipeline its requests, and S2's log store reports nothing
    // durable on its own during the test.
    {
        raft_params param = s1.raftServer->get_current_params();
        param.max_log_gap_in_stream_ = 100;
        s1.raftServer->update_params(param);
    }
    {
        raft_params param = s2.raftServer->get_current_params();
        param.parallel_log_appending_ = true;
        s2.raftServer->update_params(param);
    }
    ptr<log_store> s2_ls = s2.getTestMgr()->load_log_store();
    s2.getTestMgr()->set_disk_delay(s2.raftServer.get(), 3600 * 1000);
    s2_ls->flush();
    CHK_EQ( b, s2_ls->last_durable_index() );

    // S2 stores `b + 1` and defers its acknowledgement until it is durable.
    append_msg(s1, "x");
    ptr<req_msg> req = s1.fNet->getFirstPendingReq(s2_addr);
    CHK_NONNULL( req.get() );
    CHK_EQ( b, req->get_last_log_idx() );
    CHK_EQ( 1, req->log_entries().size() );
    CHK_TRUE( s1.fNet->delieverReqTo(s2_addr) );
    ptr<resp_msg> resp = s1.fNet->getFirstPendingResp(s2_addr);
    CHK_NONNULL( resp.get() );
    CHK_TRUE( resp->has_async_cb() );
    ptr< cmd_result< ptr<buffer> > > deferred = resp->call_async_cb();
    CHK_EQ( b + 1, s2.raftServer->get_last_log_idx() );
    CHK_EQ( b, s2_ls->last_durable_index() );
    CHK_FALSE( deferred->has_result() );

    // S2 is elected with S3's vote while the acknowledgement is deferred.
    // S3's own election timeout first marks S1's heartbeat dead.
    s1.fNet->makeReqFailAll(s2_addr);
    s1.fNet->makeReqFailAll(s3_addr);
    s3.fTimer->invoke( timer_task_type::election_timer );
    s3.fNet->makeReqFailAll(s1_addr);
    s3.fNet->makeReqFailAll(s2_addr);
    s2.fTimer->invoke( timer_task_type::election_timer );
    s2.fNet->makeReqFailAll(s1_addr);
    for (size_t ii = 0; ii < 5 && !s2.raftServer->is_leader(); ++ii) {
        s2.fNet->execReqResp(s3_addr);
    }
    TestSuite::Msg mm;
    mm << "S2 leader " << s2.raftServer->is_leader()
       << ", S2 durable " << s2_ls->last_durable_index()
       << ", deferred response done " << deferred->has_result() << std::endl;
    CHK_TRUE( s2.raftServer->is_leader() );
    CHK_FALSE( deferred->has_result() );

    // The next completion report sends the acknowledgement, whatever S2's role.
    s2_ls->flush();
    s2.raftServer->notify_log_append_completion(true);
    mm << "S2 durable " << s2_ls->last_durable_index()
       << ", deferred response done " << deferred->has_result() << std::endl;
    CHK_TRUE( deferred->has_result() );
    CHK_EQ( cmd_result_code::OK, deferred->get_result_code() );

    print_stats(pkgs);

    fail_all_requests(pkgs);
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

    ts.doTest( "custom notification context test",
               custom_notification_context_test );

    ts.doTest( "corrupted config entry test",
               corrupted_config_entry_test );

    ts.doTest( "corrupted config entry rollback test",
               corrupted_config_entry_rollback_test );

    ts.doTest( "corrupted config entry committed rollback test",
               corrupted_config_entry_committed_rollback_test );

    ts.doTest( "uncommitted config for new leader test",
               uncommitted_conf_new_leader_test );

    ts.doTest( "removed server late step down test",
               removed_server_late_step_down_test );

    ts.doTest( "deposed leader ignores leave response test",
               deposed_leader_ignores_leave_response_test,
               TestRange<bool>({false, true}) );

    ts.doTest( "deposed leader ignores leave rpc error test",
               deposed_leader_ignores_leave_rpc_error_test,
               TestRange<bool>({false, true}) );

    ts.doTest( "deposed leader ends its removal test",
               deposed_leader_ends_its_removal_test,
               TestRange<bool>({false, true}) );

    ts.doTest( "removal while another server leaves test",
               removal_while_other_server_leaves_test );

    ts.doTest( "reelected leader ignores old leave test",
               reelected_leader_ignores_old_leave_test,
               TestRange<bool>({false, true}) );

    ts.doTest( "deposed leader drops leave retry test",
               deposed_leader_drops_leave_retry_test );

    ts.doTest( "two node deposed leader ignores leave rpc error test",
               two_node_deposed_leader_ignores_leave_rpc_error_test );

    ts.doTest( "remove server on pending configs test",
               remove_server_on_pending_configs_test );

    ts.doTest( "leaving server rejects removal commit test",
               leaving_server_rejects_removal_commit_test );

    ts.doTest( "leaving server rejects after resp timeout test",
               leaving_server_rejects_after_resp_timeout_test );

    ts.doTest( "leaving server early ack in stream mode test",
               leaving_server_early_ack_in_stream_mode_test );

    ts.doTest( "leaving server catches up test",
               leaving_server_catches_up_test,
               TestRange<bool>({false, true}) );

    ts.doTest( "new leader takes over removal test",
               new_leader_takes_over_removal_test,
               TestRange<bool>({false, true}) );

    ts.doTest( "snapshot receiver waits for taken over removal test",
               snapshot_receiver_waits_for_taken_over_removal_test );

    ts.doTest( "voter refuses non voter test",
               voter_refuses_non_voter_test,
               TestRange<int>({0, 1, 2, 3, 4}) );

    ts.doTest( "voter admits voter of unseen add test",
               voter_admits_voter_of_unseen_add_test );

    ts.doTest( "new leader takes over newest removal test",
               new_leader_takes_over_newest_removal_test,
               TestRange<int>({0, 1, 2}) );

    ts.doTest( "new leader drops removal before promotion test",
               new_leader_drops_removal_before_promotion_test );

    ts.doTest( "leaving server wait cap test",
               leaving_server_wait_cap_test );

    ts.doTest( "leaving server gets removal commit test",
               leaving_server_gets_removal_commit_test,
               TestRange<bool>({false, true}) );

    ts.doTest( "two node forced removal gets commit test",
               two_node_forced_removal_gets_commit_test );

    ts.doTest( "deny leave from invalid leader test",
               deny_leave_from_invalid_leader_test,
               TestRange<bool>({false, true}) );

    ts.doTest( "deny warning from invalid leader test",
               deny_warning_from_invalid_leader_test,
               TestRange<bool>({false, true}) );

    ts.doTest( "invalid leave keeps committed removal test",
               invalid_leave_keeps_committed_removal_test );

    ts.doTest( "retry join after rpc error test",
               retry_join_after_rpc_error_test,
               TestRange<bool>({false, true}) );

    ts.doTest( "retry join before client cleanup test",
               retry_join_before_client_cleanup_test );

    ts.doTest( "retry join without client test",
               retry_join_without_client_test );

    ts.doTest( "join failure keeps config changing test",
               join_failure_keeps_config_changing_test );

    ts.doTest( "deposed leader ignores append entries response test",
               deposed_leader_ignores_append_entries_response_test );

    ts.doTest( "leader ignores append entries response of earlier term test",
               leader_ignores_append_entries_response_of_earlier_term_test );

    ts.doTest( "log append completion after step down test",
               log_append_completion_after_step_down_test );

    ts.doTest( "deferred follower response after becoming leader test",
               deferred_follower_response_after_becoming_leader_test );

    return 0;
}

