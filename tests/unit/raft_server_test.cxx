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
#include "handle_custom_notification.hxx"

#include "event_awaiter.hxx"
#include "raft_params.hxx"
#include "test_common.h"

#include <algorithm>
#include <iterator>
#include <limits>
#include <set>
#include <sstream>
#include <stdexcept>
#include <stdio.h>
#include <string>

using namespace nuraft;
using namespace raft_functional_common;

using raft_result = cmd_result< ptr<buffer> >;

namespace raft_server_test {

ptr<buffer> make_buffer(size_t size, char ch = 'x') {
    ptr<buffer> msg = buffer::alloc(size);
    if (size) {
        std::string payload(size, ch);
        msg->put_raw(reinterpret_cast<const byte*>(payload.data()), payload.size());
    }
    msg->pos(0);
    return msg;
}

void set_uncommitted_limits(const std::vector<RaftPkg*>& pkgs, uint64_t entries) {
    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.leadership_expiry_ = -1;
        param.max_uncommitted_log_entries_ = entries;
        pp->raftServer->update_params(param);
    }
}

ptr<raft_result> append_one(RaftPkg& leader, size_t size) {
    return leader.raftServer->append_entries( {make_buffer(size)} );
}

ptr<raft_result> append_batch(RaftPkg& leader, const std::vector<size_t>& sizes) {
    std::vector<ptr<buffer>> messages;
    for (size_t size: sizes) {
        messages.push_back(make_buffer(size));
    }
    return leader.raftServer->append_entries(messages);
}

int drain_and_commit(RaftPkg& leader, const std::vector<RaftPkg*>& pkgs) {
    for (size_t ii = 0; ii < 6; ++ii) {
        leader.fNet->execReqResp();
    }
    return wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC);
}

class TimeoutCommitLogger : public logger {
public:
    std::function<void()> onTimeout;

    void put_details(int, const char*, const char*, size_t,
                     const std::string& log_line) override {
        if (log_line.find("[NOT OK] commit_ret_cv") == 0 && onTimeout) {
            auto callback = std::move(onTimeout);
            callback();
        }
    }
};

int blocking_commit_timeout_result_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    std::vector<RaftPkg*>& pkgs = c.pkgs;
    auto timeout_logger = cs_new<TimeoutCommitLogger>();

    CHK_Z( launch_servers(pkgs, nullptr, false, cb_default,
                         [&](RaftPkg* pkg) {
                             if (pkg->myId == 1) {
                                 pkg->ctx->logger_ = timeout_logger;
                             }
                         }) );
    CHK_Z( make_group(pkgs) );

    raft_params params = s1.raftServer->get_current_params();
    params.with_client_req_timeout(10);
    s1.raftServer->update_params(params);

    int commit_result = -1;
    // Complete replication while the timeout callback is logging, after it
    // has copied the return value and released commit_ret_elems_lock_. A
    // late commit must not turn that timeout response into OK with no value.
    timeout_logger->onTimeout = [&]() {
        s1.fNet->execReqResp();
        s1.fNet->execReqResp();
        commit_result = wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC);
    };

    auto msg = buffer::alloc(5);
    msg->put(std::string("test"));
    auto result = s1.raftServer->append_entries({msg});
    auto result_code = result->get_result_code();
    auto result_value = result->get();

    CHK_Z(commit_result);
    CHK_EQ(cmd_result_code::TIMEOUT, result_code);
    CHK_NULL(result_value.get());
    c.shutdown();

    return 0;
}

// A commit thread can wake `wait_for_sm_exec` late, from a check it made
// before this wait started, and a condition variable can wake it
// spuriously. Such a wake-up must not end the wait while a server has not
// executed its committed logs.
int wait_for_sm_exec_early_wakeup_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers(pkgs) );
    CHK_Z( make_group(pkgs) );

    raft_params params = s1.raftServer->get_current_params();
    params.return_method_ = raft_params::async_handler;
    s1.raftServer->update_params(params);

    // S1 commits an entry, but does not execute it yet.
    s1.raftServer->pause_state_machine_execution();
    CHK_TRUE( append_one(s1, 4)->get_accepted() );
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    CHK_GT( s1.raftServer->get_target_committed_log_idx(),
            s1.raftServer->get_committed_log_idx() );

    // Wake the wait before S1 executes the entry, then let S1 execute it.
    std::thread waker([&]() {
        TestSuite::sleep_ms(100);
        ea_wait_for_commit.invoke();
        TestSuite::sleep_ms(100);
        s1.raftServer->resume_state_machine_execution();
    });
    int rc = wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC);
    waker.join();

    CHK_Z( rc );
    c.shutdown();

    return 0;
}

int make_group_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Now all servers should know each other.
    for (auto& entry: pkgs) {
        RaftPkg* pkg = entry;
        std::vector< ptr<srv_config> > configs;
        pkg->raftServer->get_srv_config_all(configs);
        CHK_EQ(3, configs.size());

        for (int ii=1; ii<=3; ++ii) {
            // DC ID should be 1.
            CHK_EQ( 1, s1.raftServer->get_dc_id(ii) );

            // Aux should be `server <ID>`.
            std::string exp = "server " + std::to_string(ii);
            CHK_EQ( exp, s1.raftServer->get_aux(ii) );
        }
    }

    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    // Append a message using separate thread.
    std::string test_msg = "test";
    ptr<buffer> msg = make_test_msg(test_msg);
    {   std::lock_guard<std::mutex> l(exec_args.msgToWriteLock);
        exec_args.msgToWrite = msg;
    }
    exec_args.eaExecuter.invoke();
    TestSuite::sleep_ms(EXECUTOR_WAIT_MS, "wait for synchronous executor");

    {   std::lock_guard<std::mutex> l(exec_args.msgToWriteLock);
        CHK_NULL( exec_args.msgToWrite.get() );
    }
    // Packet for pre-commit.
    s1.fNet->execReqResp();
    // Packet for commit.
    s1.fNet->execReqResp();
    // Wait for bg commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Test message should be the same.
    uint64_t last_idx = s1.getTestSm()->last_commit_index();
    CHK_GT(last_idx, 0);
    ptr<buffer> buf = s1.getTestSm()->getData(last_idx);
    CHK_NONNULL( buf.get() );
    buf->pos(0);
    CHK_Z( memcmp(buf->data(), test_msg.data(), test_msg.size()) );

    // State machine should be identical.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );
    c.shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    return 0;
}

int init_options_test() {
    FakeCluster c(3);
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    size_t num_srvs = pkgs.size();
    CHK_GT(num_srvs, 0);

    raft_server::init_options opt(false, true, true);

    for (size_t ii = 0; ii < num_srvs; ++ii) {
        RaftPkg* ff = pkgs[ii];

        // For s2 and s3, initialize Raft servers with
        // election timer skip option.
        opt.skip_initial_election_timeout_ = (ii > 0);
        opt.raft_callback_ = cb_default;
        ff->initServer(nullptr, opt);
        ff->fNet->listen(ff->raftServer);
        ff->fTimer->invoke( timer_task_type::election_timer );
    }

    // s2 and s3 should never be a leader.
    for (size_t ii = 0; ii < num_srvs; ++ii) {
        RaftPkg* ff = pkgs[ii];
        if (ii == 0) {
            CHK_TRUE( ff->raftServer->is_leader() );
        } else {
            CHK_FALSE( ff->raftServer->is_leader() );
        }
    }

    // Make group should succeed as long as s1 is the current leader.
    CHK_Z( make_group( pkgs ) );
    for (RaftPkg* ff: pkgs) {
        CHK_EQ(1, ff->raftServer->get_leader());
    }

    return 0;
}

int update_params_test() {
    FakeCluster c(3);
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        int old_value = param.election_timeout_upper_bound_;
        param.with_election_timeout_upper( old_value + 1 );
        pp->raftServer->update_params(param);

        param = pp->raftServer->get_current_params();
        CHK_EQ( old_value + 1, param.election_timeout_upper_bound_ );
    }

    return 0;
}

int add_node_error_cases_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";
    // Hard to make a server really non-existent as to fail an rpc req with a FakeNetwork
    // you need to actually have a recipient. So we simulate a nonexistent server with an
    // offline one
    std::string nonexistent_addr = "nonexistent";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    RaftPkg nonexistent(f_base, 4, nonexistent_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3, &nonexistent};

    bool join_error_callback_fired = false;
    int join_error_srv_id = -1;
    auto join_error_callback = [&](cb_func::Type type, cb_func::Param* param) {
        if (type == cb_func::Type::ServerJoinFailed) {
            join_error_callback_fired = true;
            join_error_srv_id = param->peerId;
            return cb_func::ReturnCode::Ok;
        }
        return cb_default(type, param);
    };

    CHK_Z( launch_servers( pkgs, nullptr, false, join_error_callback) );
    nonexistent.fNet->goesOffline();

    size_t num_srvs = pkgs.size();
    CHK_GT(num_srvs, 0);

    ptr<FakeNetwork> c_net = cs_new<FakeNetwork>("client", f_base);
    f_base->addNetwork(c_net);
    c_net->create_client(s1_addr);
    c_net->create_client(s2_addr);

    std::atomic<bool> invoked(false);
    rpc_handler bad_req_handler = [&invoked]( ptr<resp_msg>& resp,
                                              ptr<rpc_exception>& err ) -> int {
        invoked.store(true);
        CHK_EQ( cmd_result_code::BAD_REQUEST, resp->get_result_code() );
        return 0;
    };

    {   // Attempt to add more than one server at once.
        ptr<req_msg> req = cs_new<req_msg>
                           ( (ulong)0, msg_type::add_server_request, 0, 0,
                             (ulong)0, (ulong)0, (ulong)0 );
        for (size_t ii=1; ii<num_srvs; ++ii) {
            RaftPkg* ff = pkgs[ii];
            ptr<srv_config> srv = ff->getTestMgr()->get_srv_config();
            ptr<buffer> buf(srv->serialize());
            ptr<log_entry> log( cs_new<log_entry>
                                ( 0, buf, log_val_type::cluster_server ) );
            req->log_entries().push_back(log);
        }
        c_net->findClient(s1_addr)->send( req, bad_req_handler );
        c_net->execReqResp();
    }
    CHK_TRUE(invoked.load());
    invoked = false;

    {   // Attempt to add server with wrong message type.
        ptr<req_msg> req = cs_new<req_msg>
                           ( (ulong)0, msg_type::add_server_request, 0, 0,
                             (ulong)0, (ulong)0, (ulong)0 );
        RaftPkg* ff = pkgs[1];
        ptr<srv_config> srv = ff->getTestMgr()->get_srv_config();
        ptr<buffer> buf(srv->serialize());
        ptr<log_entry> log( cs_new<log_entry>
                            ( 0, buf, log_val_type::conf ) );
        req->log_entries().push_back(log);
        c_net->findClient(s1_addr)->send( req, bad_req_handler );
        c_net->execReqResp();
    }
    CHK_TRUE(invoked.load());
    invoked = false;

    {   // Attempt to add server while previous one is in progress.

        // Add S2 to S1.
        s1.raftServer->add_srv( *(s2.getTestMgr()->get_srv_config()) );

        // Now adding S2 is in progress, add S3 to S1.
        ptr<raft_result> ret =
            s1.raftServer->add_srv( *(s3.getTestMgr()->get_srv_config()) );

        // Should fail.
        CHK_EQ( cmd_result_code::SERVER_IS_JOINING, ret->get_result_code() );

        // Join req/resp.
        s1.fNet->execReqResp();

        // Now config change is in progress, add S3 to S1.
        ret = s1.raftServer->add_srv( *(s3.getTestMgr()->get_srv_config()) );

        // May fail (depends on commit thread wake-up timing).
        size_t expected_cluster_size = 2;
        if (ret->get_result_code() == cmd_result_code::OK) {
            // If succeed, S3 is also a member of group.
            expected_cluster_size = 3;
        } else {
            // If not, error code should be CONFIG_CHANGNING.
            CHK_EQ( cmd_result_code::CONFIG_CHANGING, ret->get_result_code() );
        }

        // Finish adding S2 task.
        s1.fNet->execReqResp();
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

        // Heartbeat.
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        s1.fNet->execReqResp();
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

        std::vector< ptr< srv_config > > configs_out;
        s1.raftServer->get_srv_config_all(configs_out);

        CHK_EQ(expected_cluster_size, configs_out.size());
    }

    {   // Attempt to add S2 again.
        ptr<raft_result> ret =
            s1.raftServer->add_srv( *(s2.getTestMgr()->get_srv_config()) );
        CHK_EQ( cmd_result_code::SERVER_ALREADY_EXISTS, ret->get_result_code() );
    }

    {   // Attempt to add S3 to S2 (non-leader).
        ptr<raft_result> ret =
            s2.raftServer->add_srv( *(s3.getTestMgr()->get_srv_config()) );
        CHK_EQ( cmd_result_code::NOT_LEADER, ret->get_result_code() );
    }

    rpc_handler nl_handler = [&invoked]( ptr<resp_msg>& resp,
                                         ptr<rpc_exception>& err ) -> int {
        invoked.store(true);
        CHK_EQ( cmd_result_code::NOT_LEADER, resp->get_result_code() );
        return 0;
    };
    {   // Attempt to add S3 to S2 (non-leader), through RPC.
        ptr<req_msg> req = cs_new<req_msg>
                           ( (ulong)0, msg_type::add_server_request, 0, 0,
                             (ulong)0, (ulong)0, (ulong)0 );
        ptr<srv_config> srv = s3.getTestMgr()->get_srv_config();
        ptr<buffer> buf(srv->serialize());
        ptr<log_entry> log( cs_new<log_entry>
                            ( 0, buf, log_val_type::cluster_server ) );
        req->log_entries().push_back(log);
        c_net->findClient(s2_addr)->send( req, nl_handler );
        c_net->execReqResp();
    }
    CHK_TRUE(invoked.load());
    invoked = false;

    {   // Now, normally add S3 to S1.
        s1.raftServer->add_srv( *(s3.getTestMgr()->get_srv_config()) );
        s1.fNet->execReqResp();
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

        // Heartbeat.
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        s1.fNet->execReqResp();
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

        std::vector< ptr< srv_config > > configs_out;
        s1.raftServer->get_srv_config_all(configs_out);

        // All 3 servers should exist.
        CHK_EQ(3, configs_out.size());
    }

    {   // Add a non-existent server to S1, check that a callback is fired on timers expiry.
        s1.raftServer->add_srv({nonexistent.myId, nonexistent_addr});
        s1.fNet->execReqResp(nonexistent_addr);
        s1.fNet->execReqResp(nonexistent_addr);

        CHK_TRUE(join_error_callback_fired);
        CHK_EQ(nonexistent.myId, join_error_srv_id);
    }

    for (RaftPkg* pp: pkgs) pp->raftServer->shutdown();
    f_base->destroy();

    return 0;
}

int add_node_race_test() {
    FakeCluster c(2);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";

    CHK_Z( launch_servers( pkgs ) );

    // Wait enough time to commit the latest config.
    // This is needed for `add_srv` to proceed without
    // being blocked by previous config change.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Call `add_srv` at the same time.
    s1.raftServer->add_srv( *(s2.getTestMgr()->get_srv_config()) );
    s2.raftServer->add_srv( *(s1.getTestMgr()->get_srv_config()) );

    // Deliver message each other (S1 -> S2 and S2 -> S1) at the same time.
    s1.fNet->delieverReqTo(s2_addr);

    // As a result of S1's message, S2 may create a new connection,
    // and the previous request (by `add_srv` call) pending in the
    // previous connection may be lost.
    //
    // We need to deliver the stale request to make this race condition happen.
    s2.fNet->delieverStaleReqTo(s1_addr);
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Handle responses simultaneously.
    s1.fNet->handleRespFrom(s2_addr);
    s2.fNet->handleRespFrom(s1_addr);
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Repeat communication for a few more times.
    for (size_t ii = 0; ii < 5; ++ii) {
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        s2.fTimer->invoke( timer_task_type::heartbeat_timer );
        s1.fNet->delieverReqTo(s2_addr);
        s2.fNet->delieverReqTo(s1_addr);
        s1.fNet->handleRespFrom(s2_addr);
        s2.fNet->handleRespFrom(s1_addr);
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }

    // In the race condition, S1 (smaller ID) should be the leader.
    TestSuite::_msg("s1: %s\n", s1.raftServer->is_leader() ? "leader" : "follower");
    TestSuite::_msg("s2: %s\n", s2.raftServer->is_leader() ? "leader" : "follower");
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_FALSE( s2.raftServer->is_leader() );

    return 0;
}

// A server that accepts a join stops being the leader, so no commit answers
// the client requests of its leadership, and the log it syncs replaces their
// entries. Their results must be cancelled, as when it becomes a follower.
int join_cancels_pending_client_requests_test() {
    FakeCluster c(2);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_TRUE( s2.raftServer->is_leader() );

    for (RaftPkg* pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    // S2 leads itself and appends an entry that its state machine does not
    // execute yet, so its result is still waiting.
    CHK_TRUE( s2.raftServer->request_slow_member_backpressure(true) );
    s2.raftServer->pause_state_machine_execution();
    ptr<raft_result> pending = append_one(s2, 4);
    CHK_TRUE( pending->get_accepted() );
    CHK_EQ( cmd_result_code::RESULT_NOT_EXIST_YET, pending->get_result_code() );

    // S1 adds S2. S2 adds nobody, so it takes the join.
    CHK_TRUE( s1.raftServer->add_srv(*s2.getTestMgr()->get_srv_config())
                  ->get_accepted() );
    CHK_TRUE( s1.fNet->delieverReqTo(s2.myEndpoint) );

    CHK_FALSE( s2.raftServer->is_leader() );
    CHK_EQ( cmd_result_code::CANCELLED, pending->get_result_code() );
    CHK_NULL( pending->get().get() );

    // The join also ends the leadership-only state of S2.
    CHK_FALSE( s2.raftServer->get_current_params()
                   .slow_member_backpressure_enabled_ );

    s2.raftServer->resume_state_machine_execution();

    return 0;
}

int remove_node_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Try to remove s3 from non leader, should return error.
    ptr< cmd_result< ptr<buffer> > > ret =
        s2.raftServer->remove_srv( s3.getTestMgr()->get_srv_config()->get_id() );
    CHK_FALSE( ret->get_accepted() );
    CHK_EQ( cmd_result_code::NOT_LEADER, ret->get_result_code() );

    // Remove s3 from leader.
    s1.dbgLog(" --- remove ---");
    s1.raftServer->remove_srv( s3.getTestMgr()->get_srv_config()->get_id() );

    // Leave req/resp.
    s1.fNet->execReqResp();
    // Leave done, notify to peers.
    s1.fNet->execReqResp();
    // Notify new commit.
    s1.fNet->execReqResp();
    // Wait for bg commit for configuration change.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // All servers should see S1 and S2 only.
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

    return 0;
}

int remove_node_error_cases_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    size_t num_srvs = pkgs.size();
    CHK_GT(num_srvs, 0);

    ptr<FakeNetwork> c_net = cs_new<FakeNetwork>("client", c.f_base);
    c.f_base->addNetwork(c_net);
    c_net->create_client(s1_addr);
    c_net->create_client(s2_addr);

    std::atomic<bool> invoked(false);
    rpc_handler bad_req_handler = [&invoked]( ptr<resp_msg>& resp,
                                              ptr<rpc_exception>& err ) -> int {
        invoked.store(true);
        CHK_EQ( cmd_result_code::BAD_REQUEST, resp->get_result_code() );
        return 0;
    };

    {   // Attempt to remove more than one server at once.
        ptr<req_msg> req = cs_new<req_msg>
                           ( (ulong)0, msg_type::remove_server_request, 0, 0,
                             (ulong)0, (ulong)0, (ulong)0 );
        for (size_t ii=1; ii<num_srvs; ++ii) {
            RaftPkg* ff = pkgs[ii];
            ptr<srv_config> srv = ff->getTestMgr()->get_srv_config();
            ptr<buffer> buf(srv->serialize());
            ptr<log_entry> log( cs_new<log_entry>
                                ( 0, buf, log_val_type::cluster_server ) );
            req->log_entries().push_back(log);
        }
        c_net->findClient(s1_addr)->send( req, bad_req_handler );
        c_net->execReqResp();
    }
    CHK_TRUE(invoked.load());
    invoked = false;

    {   // Attempt to remove S3 from S2 (non-leader).
        ptr<raft_result> ret = s2.raftServer->remove_srv(s3.myId);
        CHK_EQ( cmd_result_code::NOT_LEADER, ret->get_result_code() );
    }

    rpc_handler nl_handler = [&invoked]( ptr<resp_msg>& resp,
                                         ptr<rpc_exception>& err ) -> int {
        invoked.store(true);
        CHK_EQ( cmd_result_code::NOT_LEADER, resp->get_result_code() );
        return 0;
    };
    {   // Attempt to remove S3 to S2 (non-leader), through RPC.
        ptr<req_msg> req = cs_new<req_msg>
                           ( (ulong)0, msg_type::remove_server_request, 0, 0,
                             (ulong)0, (ulong)0, (ulong)0 );
        ptr<buffer> buf(buffer::alloc(sz_int));
        buf->put(s3.myId);
        buf->pos(0);
        ptr<log_entry> log(cs_new<log_entry>(0, buf, log_val_type::cluster_server));
        req->log_entries().push_back(log);
        c_net->findClient(s2_addr)->send( req, nl_handler );
        c_net->execReqResp();
    }
    CHK_TRUE(invoked.load());
    invoked = false;

    {   // Attempt to remove non-existing server ID.
        ptr<raft_result> ret = s1.raftServer->remove_srv(9999);
        CHK_EQ( cmd_result_code::SERVER_NOT_FOUND, ret->get_result_code() );
    }

    {   // Attempt to remove leader itself.
        ptr<raft_result> ret = s1.raftServer->remove_srv(s1.myId);
        CHK_EQ( cmd_result_code::CANNOT_REMOVE_LEADER, ret->get_result_code() );
    }

    {   // Attempt to remove server while previous one is in progress.

        // Remove S2 from S1.
        s1.raftServer->remove_srv(s2.myId);

        // Leave req/resp.
        s1.fNet->execReqResp();

        // Now config change is in progress, remove S3.
        ptr<raft_result> ret = s1.raftServer->remove_srv(s3.myId);

        // May fail (depends on commit thread wake-up timing).
        size_t expected_cluster_size = 2;
        if (ret->get_result_code() == cmd_result_code::OK) {
            // If succeed, S3 is also removed.
            expected_cluster_size = 1;
        }

        // Finish the task.
        s1.fNet->execReqResp();
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

        // Heartbeat.
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        s1.fNet->execReqResp();
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

        std::vector< ptr< srv_config > > configs_out;
        s1.raftServer->get_srv_config_all(configs_out);
        CHK_EQ(expected_cluster_size, configs_out.size());

        // If S3 still exists, remove it here.
        if (expected_cluster_size > 1) {
            s1.raftServer->remove_srv(s3.myId);
            s1.fNet->execReqResp();
            s1.fNet->execReqResp();
            CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
            s1.fNet->execReqResp();
            s1.fNet->execReqResp();
            CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

            configs_out.clear();
            s1.raftServer->get_srv_config_all(configs_out);
            CHK_EQ(1, configs_out.size());
        }
    }

    return 0;
}

int remove_and_then_add_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    CHK_Z( launch_servers( pkgs ) );
    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    // Make a group using S1 and S2 only.
    CHK_Z( make_group( {&s1, &s2} ) );

    // Append logs to create a snapshot and then compact logs.
    const size_t NUM = 10;
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    for (size_t ii=0; ii<NUM; ++ii) {
        ptr<buffer> msg = make_test_msg("test" + std::to_string(ii));
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );

        handlers.push_back(ret);
    }
    // Pre-commit and commit.
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    // Wait for bg commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // All handlers should be OK.
    for (auto& entry: handlers) {
        CHK_TRUE( entry->has_result() );
        CHK_EQ( cmd_result_code::OK, entry->get_result_code() );
    }

    // Remove S2 from leader.
    s1.dbgLog(" --- remove ---");
    s1.raftServer->remove_srv( s2.getTestMgr()->get_srv_config()->get_id() );

    // Leave req/resp.
    s1.fNet->execReqResp();
    // Leave done, notify to peers.
    s1.fNet->execReqResp();
    // Notify new commit.
    s1.fNet->execReqResp();
    // Wait for bg commit for configuration change.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // S2 was busy, so its leave request goes out with the next heartbeat.
    // Adding a server is refused until S2 has the config that removes it.
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_EQ( cmd_result_code::SERVER_IS_LEAVING,
            s1.raftServer->add_srv( *(s3.getTestMgr()->get_srv_config()) )
                ->get_result_code() );
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    s1.fNet->execReqResp();
    CHK_EQ(1, s1.raftServer->get_config()->get_servers().size());

    // Now add S3 to leader.
    CHK_TRUE( s1.raftServer->add_srv( *(s3.getTestMgr()->get_srv_config()) )
                  ->get_accepted() );
    s1.fNet->execReqResp();
    // Send the entire snapshot.
    do {
        s1.fNet->execReqResp();
    } while (s3.raftServer->is_receiving_snapshot());
    // Commit.
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // First HB.
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Second HB.
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // S3 should see S1 and itself.
    CHK_EQ(2, s3.raftServer->get_config()->get_servers().size());

    return 0;
}

int rejoin_clears_busy_peers_before_leadership_takeover_test()
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Leave a pre-vote response pending on S2's current RPC client. It must
    // become stale when the rejoin request replaces that busy client.
    ulong stale_prevote_term = s2.raftServer->get_term();
    s2.fNet->requestPreVote(s2.raftServer.get());
    CHK_TRUE( s2.fNet->delieverReqTo(s1.myEndpoint) );
    ptr<resp_msg> stale_prevote_resp = cs_new<resp_msg>(
        stale_prevote_term,
        msg_type::pre_vote_response,
        s1.myId,
        s2.myId);
    stale_prevote_resp->accept(1);
    CHK_TRUE( s2.fNet->replaceLastPendingResp(
        s1.myEndpoint, stale_prevote_resp) );

    // Model the window in the real callback where try_set_free() has run,
    // but handle_peer_resp() is still blocked on raft_server::lock_. The
    // response remains attached to the old client despite no peer being busy.
    s2.fNet->setPeerFree(s2.raftServer.get(), s1.myId);
    s2.fNet->setPeerFree(s2.raftServer.get(), s3.myId);

    ptr<peer> old_s1_peer = s2.fNet->getPeer(s2.raftServer.get(), s1.myId);
    ptr<peer> old_s3_peer = s2.fNet->getPeer(s2.raftServer.get(), s3.myId);
    CHK_NONNULL(old_s1_peer.get());
    CHK_NONNULL(old_s3_peer.get());
    CHK_FALSE(old_s1_peer->is_abandoned());
    CHK_FALSE(old_s3_peer->is_abandoned());

    // A leave request can outlive the leadership epoch that created it even
    // if it has not advanced far enough to populate `srv_to_leave_`.
    old_s3_peer->set_leave_flag();
    CHK_TRUE(old_s3_peer->is_leave_flag_set());

    // Remove S2, but keep its process and peer objects alive.
    s1.raftServer->remove_srv(s2.myId);
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Re-add the still-running S2. The accepted `join_cluster_request` must
    // replace its old peer clients before log synchronization continues.
    s1.raftServer->add_srv(*s2.getTestMgr()->get_srv_config());
    s1.fNet->execReqResp();

    ptr<peer> new_s1_peer = s2.fNet->getPeer(s2.raftServer.get(), s1.myId);
    ptr<peer> new_s3_peer = s2.fNet->getPeer(s2.raftServer.get(), s3.myId);
    CHK_NONNULL(new_s1_peer.get());
    CHK_NONNULL(new_s3_peer.get());
    CHK_TRUE(old_s1_peer != new_s1_peer);
    CHK_TRUE(old_s3_peer != new_s3_peer);
    CHK_FALSE(new_s1_peer->is_busy());
    CHK_FALSE(new_s3_peer->is_busy());
    CHK_FALSE(new_s3_peer->is_leave_flag_set());

    // The delayed response belongs to the election epoch before rejoin. It
    // must not initiate a vote while S2 is catching up with the cluster.
    CHK_TRUE( s2.raftServer->is_catching_up() );
    ulong rejoin_term = s2.raftServer->get_term();
    CHK_TRUE( s2.fNet->handleStaleRespFrom(s1.myEndpoint) );
    CHK_EQ( rejoin_term, s2.raftServer->get_term() );
    CHK_TRUE( s2.raftServer->is_catching_up() );
    CHK_FALSE( s2.raftServer->is_leader() );

    // Finish log synchronization and commit the new configuration.
    for (size_t ii = 0; ii < 4; ++ii)
    {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    for (size_t ii = 0; ii < 2; ++ii)
    {
        s1.fTimer->invoke(timer_task_type::heartbeat_timer);
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }
    CHK_EQ(3, s2.raftServer->get_config()->get_servers().size());

    // A later forced takeover must be able to send votes and win quorum.
    s1.raftServer->yield_leadership(false, s2.myId);
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    s2.fNet->execReqResp();
    CHK_TRUE( s2.raftServer->is_leader() );

    return 0;
}

int rejoin_replaces_abandoned_peers_before_leadership_takeover_test()
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Remove S2, but keep its process and peer objects alive.
    s1.raftServer->remove_srv(s2.myId);
    for (size_t ii = 0; ii < 3; ++ii)
    {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    ptr<peer> old_s1_peer = s2.fNet->getPeer(s2.raftServer.get(), s1.myId);
    ptr<peer> old_s3_peer = s2.fNet->getPeer(s2.raftServer.get(), s3.myId);
    CHK_NONNULL(old_s1_peer.get());
    CHK_NONNULL(old_s3_peer.get());

    // Drive both self-removal timeouts. The second one runs
    // `cancel_schedulers`, abandons every retained peer, and resets the
    // server scheduler.
    CHK_EQ(2, s2.fNet->getStepsToDown(s2.raftServer.get()));
    s2.fTimer->invoke(timer_task_type::election_timer);
    CHK_EQ(1, s2.fNet->getStepsToDown(s2.raftServer.get()));
    s2.fTimer->invoke(timer_task_type::election_timer);
    CHK_EQ(0, s2.fNet->getStepsToDown(s2.raftServer.get()));
    CHK_TRUE(old_s1_peer->is_abandoned());
    CHK_TRUE(old_s3_peer->is_abandoned());

    s1.raftServer->add_srv(*s2.getTestMgr()->get_srv_config());
    s1.fNet->execReqResp();

    ptr<peer> new_s1_peer = s2.fNet->getPeer(s2.raftServer.get(), s1.myId);
    ptr<peer> new_s3_peer = s2.fNet->getPeer(s2.raftServer.get(), s3.myId);
    CHK_NONNULL(new_s1_peer.get());
    CHK_NONNULL(new_s3_peer.get());
    CHK_TRUE(old_s1_peer != new_s1_peer);
    CHK_TRUE(old_s3_peer != new_s3_peer);
    CHK_FALSE(new_s1_peer->is_abandoned());
    CHK_FALSE(new_s3_peer->is_abandoned());

    // Finish log synchronization and commit the new configuration.
    for (size_t ii = 0; ii < 4; ++ii)
    {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    for (size_t ii = 0; ii < 2; ++ii)
    {
        s1.fTimer->invoke(timer_task_type::heartbeat_timer);
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }
    CHK_EQ(3, s2.raftServer->get_config()->get_servers().size());

    // The new peer epoch must be able to request votes and win quorum.
    s1.raftServer->yield_leadership(false, s2.myId);
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    s2.fNet->execReqResp();
    CHK_TRUE( s2.raftServer->is_leader() );

    return 0;
}

int rejoin_clears_pending_self_removal_timeout_test()
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    s1.raftServer->remove_srv(s2.myId);
    for (size_t ii = 0; ii < 3; ++ii)
    {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_EQ(2, s2.fNet->getStepsToDown(s2.raftServer.get()));

    // Enter the interval between the two removal timeouts. The next election
    // timeout would call `cancel_schedulers` if the join did not cancel the
    // pending self-removal.
    s2.fTimer->invoke(timer_task_type::election_timer);
    CHK_EQ(1, s2.fNet->getStepsToDown(s2.raftServer.get()));

    ptr<peer> old_s1_peer = s2.fNet->getPeer(s2.raftServer.get(), s1.myId);
    ptr<peer> old_s3_peer = s2.fNet->getPeer(s2.raftServer.get(), s3.myId);
    CHK_NONNULL(old_s1_peer.get());
    CHK_NONNULL(old_s3_peer.get());
    CHK_FALSE(old_s1_peer->is_abandoned());
    CHK_FALSE(old_s3_peer->is_abandoned());

    s1.raftServer->add_srv(*s2.getTestMgr()->get_srv_config());
    s1.fNet->execReqResp();

    CHK_EQ(0, s2.fNet->getStepsToDown(s2.raftServer.get()));
    ptr<peer> new_s1_peer = s2.fNet->getPeer(s2.raftServer.get(), s1.myId);
    ptr<peer> new_s3_peer = s2.fNet->getPeer(s2.raftServer.get(), s3.myId);
    CHK_NONNULL(new_s1_peer.get());
    CHK_NONNULL(new_s3_peer.get());
    CHK_TRUE(old_s1_peer != new_s1_peer);
    CHK_TRUE(old_s3_peer != new_s3_peer);

    // Fire the already scheduled timeout from the removal epoch. It must not
    // abandon either replacement peer.
    s2.fTimer->invoke(timer_task_type::election_timer);
    CHK_FALSE(new_s1_peer->is_abandoned());
    CHK_FALSE(new_s3_peer->is_abandoned());

    for (size_t ii = 0; ii < 4; ++ii)
    {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    for (size_t ii = 0; ii < 2; ++ii)
    {
        s1.fTimer->invoke(timer_task_type::heartbeat_timer);
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }
    CHK_EQ(3, s2.raftServer->get_config()->get_servers().size());

    s1.raftServer->yield_leadership(false, s2.myId);
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    s2.fNet->execReqResp();
    CHK_TRUE( s2.raftServer->is_leader() );

    return 0;
}

int rejoin_replaces_stale_leave_peer_before_leadership_takeover_test()
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Remove S2, but keep its process and peer objects alive.
    s1.raftServer->remove_srv(s2.myId);
    for (size_t ii = 0; ii < 3; ++ii)
    {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Model an unfinished removal that S2 started while it was leader. The
    // target survives S2's leadership loss and aliases the current peer.
    ptr<peer> old_s1_peer = s2.fNet->getPeer(s2.raftServer.get(), s1.myId);
    CHK_NONNULL(old_s1_peer.get());
    s2.fNet->setSrvToLeave(s2.raftServer.get(), s1.myId,
                           s2.raftServer->get_last_log_idx());
    CHK_TRUE(s2.fNet->getSrvToLeave(s2.raftServer.get()) == old_s1_peer);

    // A pending removal can also own a state-machine snapshot cursor. It must
    // be closed before the old peer is detached.
    ptr<snapshot> snp = cs_new<snapshot>(
        s2.raftServer->get_last_log_idx(),
        s2.raftServer->get_term(),
        s2.raftServer->get_config());
    s2.fNet->setPeerSnapshotInSync(s2.raftServer.get(), s1.myId, snp);
    ptr<snapshot_sync_ctx> sync_ctx = old_s1_peer->get_snapshot_sync_ctx();
    CHK_NONNULL(sync_ctx.get());
    {
        snapshot_sync_ctx::user_snp_ctx_io_guard user_ctx_guard(
            *sync_ctx, *s2.getTestSm());
        CHK_TRUE(user_ctx_guard);
        ptr<buffer> snapshot_data;
        bool is_last_object = false;
        CHK_Z(s2.getTestSm()->read_logical_snp_obj(
            *snp,
            user_ctx_guard.get(),
            0,
            snapshot_data,
            is_last_object));
        CHK_FALSE(user_ctx_guard.finish());
    }
    CHK_EQ(1, s2.getTestSm()->getNumOpenedUserCtxs());

    s1.raftServer->add_srv(*s2.getTestMgr()->get_srv_config());
    s1.fNet->execReqResp();

    ptr<peer> new_s1_peer = s2.fNet->getPeer(s2.raftServer.get(), s1.myId);
    CHK_NONNULL(new_s1_peer.get());
    CHK_TRUE(old_s1_peer != new_s1_peer);
    CHK_FALSE(new_s1_peer->is_abandoned());
    CHK_NULL(s2.fNet->getSrvToLeave(s2.raftServer.get()).get());
    CHK_EQ(3, s2.fNet->getNumVotingMembers(s2.raftServer.get()));
    CHK_EQ(0, s2.getTestSm()->getNumOpenedUserCtxs());

    // Finish log synchronization and commit the new configuration.
    for (size_t ii = 0; ii < 4; ++ii)
    {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    for (size_t ii = 0; ii < 2; ++ii)
    {
        s1.fTimer->invoke(timer_task_type::heartbeat_timer);
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }
    CHK_EQ(3, s2.raftServer->get_config()->get_servers().size());

    // The new peer epoch must be able to request votes and win quorum.
    s1.raftServer->yield_leadership(false, s2.myId);
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    s2.fNet->execReqResp();
    CHK_TRUE( s2.raftServer->is_leader() );

    return 0;
}

int rejoin_discards_pending_removal_config_test()
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Start the same leader-side removal path that handles a leave response.
    // It couples srv_to_leave_, config_changing_, and uncommitted_config_,
    // but does not replicate the removal before the join arrives.
    s2.fNet->removeServerFromCluster(s2.raftServer.get(), s3.myId);

    CHK_TRUE(s2.fNet->getSrvToLeave(s2.raftServer.get()) != nullptr);
    CHK_TRUE(s2.fNet->isConfigChanging(s2.raftServer.get()));
    ptr<cluster_config> pending_removal =
        s2.fNet->getUncommittedConfig(s2.raftServer.get());
    CHK_NONNULL(pending_removal.get());
    CHK_NULL(pending_removal->get_server(s3.myId).get());

    // An established member refuses a join, so S2 waits for a leader without an
    // election timer.
    s2.fNet->disallowElectionTimer(s2.raftServer.get());

    // S1's committed configuration still includes S3. Deliver a join request
    // from that membership epoch to S2 without committing S2's removal.
    ptr<buffer> join_conf_buf = s1.raftServer->get_config()->serialize();
    ptr<req_msg> join_req = cs_new<req_msg>(
        s2.raftServer->get_term(),
        msg_type::join_cluster_request,
        s1.myId,
        s2.myId,
        0,
        s1.raftServer->get_last_log_idx(),
        s1.raftServer->get_target_committed_log_idx());
    join_req->log_entries().push_back(
        cs_new<log_entry>(s2.raftServer->get_term(),
                          join_conf_buf,
                          log_val_type::conf));
    rpc_handler ignore_join_response =
        [](ptr<resp_msg>&, ptr<rpc_exception>&) { return 0; };
    s1.fNet->findClient(s2.myEndpoint)->send(join_req, ignore_join_response);
    CHK_TRUE(s1.fNet->delieverReqTo(s2.myEndpoint));

    CHK_NULL(s2.fNet->getSrvToLeave(s2.raftServer.get()).get());
    CHK_FALSE(s2.fNet->isConfigChanging(s2.raftServer.get()));
    CHK_NULL(s2.fNet->getUncommittedConfig(s2.raftServer.get()).get());

    // The next removal must derive its configuration from the join request,
    // not from S2's stale removal of S3. Thus it keeps S3 while removing S1.
    s2.fNet->removeServerFromCluster(s2.raftServer.get(), s1.myId);
    ptr<cluster_config> next_removal =
        s2.fNet->getUncommittedConfig(s2.raftServer.get());
    CHK_NONNULL(next_removal.get());
    CHK_NULL(next_removal->get_server(s1.myId).get());
    CHK_NONNULL(next_removal->get_server(s2.myId).get());
    CHK_NONNULL(next_removal->get_server(s3.myId).get());

    return 0;
}

int rejoin_cancels_heartbeat_of_leaving_peer_test()
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // The leader S1 starts to remove S3, which keeps S3's peer and its
    // heartbeat task until S3 leaves.
    s1.fNet->removeServerFromCluster(s1.raftServer.get(), s3.myId);
    CHK_NONNULL( s1.fNet->getSrvToLeave(s1.raftServer.get()).get() );
    CHK_EQ( 2, s1.fTimer->getNumPendingTasks(timer_task_type::heartbeat_timer) );

    // An established member refuses a join, so S1 waits for a leader without an
    // election timer.
    s1.fNet->disallowElectionTimer(s1.raftServer.get());

    // A join request of a later term, with a config that still has S3.
    // The join shuts both old peers down, also the leaving one, and no
    // heartbeat task of theirs is left.
    ptr<req_msg> join_req = cs_new<req_msg>(
        s1.raftServer->get_term() + 1,
        msg_type::join_cluster_request,
        s2.myId,
        s1.myId,
        0,
        s2.raftServer->get_last_log_idx(),
        s2.raftServer->get_committed_log_idx());
    join_req->log_entries().push_back(
        cs_new<log_entry>(s1.raftServer->get_term() + 1,
                          s2.raftServer->get_config()->serialize(),
                          log_val_type::conf));
    rpc_handler ignore_join_response =
        [](ptr<resp_msg>&, ptr<rpc_exception>&) { return 0; };
    s2.fNet->findClient(s1.myEndpoint)->send(join_req, ignore_join_response);
    CHK_TRUE( s2.fNet->delieverReqTo(s1.myEndpoint) );
    CHK_NULL( s1.fNet->getSrvToLeave(s1.raftServer.get()).get() );
    CHK_Z( s1.fTimer->getNumPendingTasks(timer_task_type::heartbeat_timer) );

    return 0;
}

// S1 leads S1, S2 and S3, then hands leadership over to S2. On return S2 leads
// in `new_term` > `old_term`, and S3 has voted for S2 and follows it.
static int hand_leadership_to_s2(const std::vector<RaftPkg*>& pkgs,
                                 ulong& old_term,
                                 ulong& new_term)
{
    RaftPkg& s1 = *pkgs[0];
    RaftPkg& s2 = *pkgs[1];
    RaftPkg& s3 = *pkgs[2];

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );
    old_term = s1.raftServer->get_term();

    s1.raftServer->yield_leadership(false, s2.myId);
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    s2.fNet->execReqResp();
    CHK_TRUE( s2.raftServer->is_leader() );

    // Commit S2's first log entry, so that S3 follows S2 and S2 can change
    // the configuration.
    for (size_t ii = 0; ii < 2; ++ii) {
        s2.fTimer->invoke(timer_task_type::heartbeat_timer);
        s2.fNet->execReqResp();
        s2.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }

    new_term = s2.raftServer->get_term();
    CHK_GT( new_term, old_term );
    CHK_FALSE( s2.fNet->isConfigChanging(s2.raftServer.get()) );
    CHK_EQ( new_term, s3.raftServer->get_term() );
    CHK_EQ( s2.myId, s3.getTestMgr()->read_state()->get_voted_for() );
    CHK_EQ( s2.myId, s3.raftServer->get_leader() );
    return 0;
}

int stale_term_join_request_test()
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    ulong old_term = 0;
    ulong new_term = 0;
    CHK_Z( hand_leadership_to_s2(pkgs, old_term, new_term) );

    // S1's join request from `old_term`, sent before S1 lost leadership,
    // arrives at S3. S3 keeps its term, its vote and its leader.
    bool accepted = true;
    CHK_Z( deliver_by_hand(s1, s3, make_join_req(s1, s3, old_term), &accepted) );
    CHK_EQ( new_term, s3.raftServer->get_term() );
    CHK_EQ( new_term, s3.getTestMgr()->read_state()->get_term() );
    CHK_EQ( s2.myId, s3.getTestMgr()->read_state()->get_voted_for() );
    CHK_EQ( s2.myId, s3.raftServer->get_leader() );
    CHK_FALSE( accepted );

    // S3 cannot vote twice in `new_term`: it denies S1 first, then grants S2,
    // which it voted for, a request with the same log position, so the denial
    // is not the log check.
    CHK_Z( deliver_by_hand(s1, s3, make_vote_req(s1, s3, new_term), &accepted) );
    CHK_FALSE( accepted );
    CHK_Z( deliver_by_hand(s2, s3, make_vote_req(s2, s3, new_term), &accepted) );
    CHK_TRUE( accepted );

    return 0;
}

int leader_id_after_higher_term_test()
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_TRUE( s1.raftServer->is_leader_alive() );

    // A vote request of a higher term makes S1 a follower that does not know
    // the next leader yet.
    ulong term = s1.raftServer->get_term();
    ptr<req_msg> vote_req = cs_new<req_msg>(term + 1,
                                            msg_type::request_vote_request,
                                            s2.myId,
                                            s1.myId,
                                            s1.raftServer->get_last_log_term(),
                                            s1.raftServer->get_last_log_idx(),
                                            s1.raftServer->get_committed_log_idx());
    bool accepted = false;
    CHK_Z( deliver_by_hand(s2, s1, vote_req, &accepted) );
    CHK_EQ( term + 1, s1.raftServer->get_term() );
    CHK_FALSE( s1.raftServer->is_leader() );
    CHK_FALSE( s1.raftServer->is_leader_alive() );
    CHK_EQ( -1, s1.raftServer->get_leader() );

    CHK_FALSE( s1.raftServer->request_leadership(s2.myId) );
    CHK_EQ( raft_server::PrioritySetResult::BROADCAST,
            s1.raftServer->set_priority(s2.myId, 10) );

    return 0;
}

static int stale_term_join_mutual_add(bool s2_join_first)
{
    FakeCluster c(2);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";

    // Two single-node clusters whose terms are unrelated: S2's is higher.
    auto init_cb = [&](RaftPkg* pp) {
        if (pp == &s2) {
            pp->getTestMgr()->save_state(srv_state(5, -1, true, false, false));
        }
    };
    CHK_Z( launch_servers( pkgs, nullptr, false, cb_default, init_cb ) );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_TRUE( s2.raftServer->is_leader() );
    CHK_GT( s2.raftServer->get_term(), s1.raftServer->get_term() );
    ulong s2_term = s2.raftServer->get_term();

    // They add each other at the same time, as in `add_node_race_test`.
    // S2 refuses S1's join by term. S1 joins S2 whether S2's join or S2's
    // refusal reaches it first.
    s1.raftServer->add_srv( *(s2.getTestMgr()->get_srv_config()) );
    s2.raftServer->add_srv( *(s1.getTestMgr()->get_srv_config()) );
    if (s2_join_first) {
        // S1 yields to S2's join by term. The refusal then arrives on S1's
        // replaced connection.
        CHK_TRUE( s1.fNet->delieverReqTo(s2_addr) );
        CHK_TRUE( s2.fNet->delieverReqTo(s1_addr) );
        CHK_TRUE( s1.fNet->handleStaleRespFrom(s2_addr) );
        CHK_TRUE( s2.fNet->handleRespFrom(s1_addr) );
    } else {
        CHK_TRUE( s1.fNet->delieverReqTo(s2_addr) );
        CHK_TRUE( s1.fNet->handleRespFrom(s2_addr) );
        CHK_TRUE( s2.fNet->delieverReqTo(s1_addr) );
        CHK_TRUE( s2.fNet->handleRespFrom(s1_addr) );
    }

    // S1 joins S2 in S2's term, with no election and no retry.
    CHK_FALSE( s1.raftServer->is_leader() );
    CHK_TRUE( s1.raftServer->is_catching_up() );
    CHK_EQ( s2.myId, s1.raftServer->get_leader() );
    CHK_EQ( s2_term, s1.raftServer->get_term() );
    CHK_EQ( s2_term, s1.getTestMgr()->read_state()->get_term() );
    CHK_NULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    CHK_TRUE( s2.raftServer->is_leader() );
    CHK_EQ( s2_term, s2.raftServer->get_term() );
    ptr<peer> joining = s2.fNet->getServerToJoin(s2.raftServer.get());
    CHK_NONNULL( joining.get() );
    CHK_EQ( s1.myId, joining->get_id() );

    // S2 commits the two-server configuration in its own term.
    for (size_t ii = 0; ii < 10; ++ii) {
        s2.fNet->execReqResp(s1_addr);
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
        if ( 2 == s2.raftServer->get_config()->get_servers().size() &&
             !s2.fNet->isConfigChanging(s2.raftServer.get()) ) break;
        s2.fTimer->invoke( timer_task_type::heartbeat_timer );
    }
    CHK_NONNULL( s2.raftServer->get_config()->get_server(s1.myId).get() );
    CHK_EQ( 2, s2.raftServer->get_config()->get_servers().size() );
    CHK_FALSE( s2.fNet->isConfigChanging(s2.raftServer.get()) );
    CHK_TRUE( s2.raftServer->is_leader() );
    CHK_EQ( s2_term, s2.raftServer->get_term() );
    CHK_FALSE( s1.raftServer->is_leader() );
    CHK_EQ( s2_term, s1.raftServer->get_term() );
    CHK_EQ( s2.myId, s1.raftServer->get_leader() );

    c.shutdown();

    return 0;
}

// S1's election timer fires after S2's refusal, before S2's join arrives.
static int stale_term_join_mutual_add_after_election()
{
    FakeCluster c(2);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";

    // `ServerJoinFailed` of each server for the other one.
    std::atomic<int> s1_join_failed(0);
    std::atomic<int> s2_join_failed(0);
    auto join_failed_cb = [&](cb_func::Type type, cb_func::Param* param) {
        if (type == cb_func::Type::ServerJoinFailed) {
            if (param->myId == s1.myId && param->peerId == s2.myId) ++s1_join_failed;
            if (param->myId == s2.myId && param->peerId == s1.myId) ++s2_join_failed;
        }
        return cb_default(type, param);
    };
    auto init_cb = [&](RaftPkg* pp) {
        if (pp == &s2) {
            pp->getTestMgr()->save_state(srv_state(5, -1, true, false, false));
        }
    };
    CHK_Z( launch_servers( pkgs, nullptr, false, join_failed_cb, init_cb ) );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_TRUE( s2.raftServer->is_leader() );
    ulong s2_term = s2.raftServer->get_term();
    CHK_GT( s2_term, s1.raftServer->get_term() );

    s1.raftServer->add_srv( *(s2.getTestMgr()->get_srv_config()) );
    s2.raftServer->add_srv( *(s1.getTestMgr()->get_srv_config()) );

    // S2 refuses S1's join by term. S1 steps down, and its add ends.
    CHK_TRUE( s1.fNet->delieverReqTo(s2_addr) );
    CHK_TRUE( s1.fNet->handleRespFrom(s2_addr) );
    CHK_FALSE( s1.raftServer->is_leader() );
    CHK_EQ( s2_term, s1.raftServer->get_term() );
    CHK_EQ( 1, s1_join_failed.load() );

    // S1 is elected above S2's term before S2's join arrives, so S1 refuses
    // it by term. S2 steps down, and its add ends too.
    s1.fTimer->invoke( timer_task_type::election_timer );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_TRUE( s1.raftServer->is_leader() );
    ulong s1_term = s1.raftServer->get_term();
    CHK_GT( s1_term, s2_term );
    CHK_TRUE( s2.fNet->delieverReqTo(s1_addr) );
    CHK_TRUE( s2.fNet->handleRespFrom(s1_addr) );
    CHK_FALSE( s2.raftServer->is_leader() );
    CHK_EQ( s1_term, s2.raftServer->get_term() );
    CHK_EQ( 1, s2_join_failed.load() );
    CHK_EQ( 1, s1_join_failed.load() );
    CHK_NULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    CHK_NULL( s2.fNet->getServerToJoin(s2.raftServer.get()).get() );
    CHK_EQ( 0, s1.fNet->getNumPendingReqs(s2_addr) );
    CHK_EQ( 0, s2.fNet->getNumPendingReqs(s1_addr) );

    // S1, the leader again, adds S2 again, and S2 accepts it in S1's term.
    CHK_TRUE( s1.raftServer->add_srv( *(s2.getTestMgr()->get_srv_config()) )
                  ->get_accepted() );
    for (size_t ii = 0; ii < 10; ++ii) {
        s1.fNet->execReqResp(s2_addr);
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
        if ( 2 == s1.raftServer->get_config()->get_servers().size() &&
             !s1.fNet->isConfigChanging(s1.raftServer.get()) ) break;
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    }
    CHK_EQ( 2, s1.raftServer->get_config()->get_servers().size() );
    CHK_FALSE( s1.fNet->isConfigChanging(s1.raftServer.get()) );
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_EQ( s1_term, s1.raftServer->get_term() );
    CHK_FALSE( s2.raftServer->is_leader() );
    CHK_EQ( s1_term, s2.raftServer->get_term() );
    CHK_EQ( s1.myId, s2.raftServer->get_leader() );
    CHK_EQ( 1, s1_join_failed.load() );

    c.shutdown();

    return 0;
}

int stale_term_join_mutual_add_test()
{
    CHK_Z( stale_term_join_mutual_add(true) );
    CHK_Z( stale_term_join_mutual_add(false) );
    CHK_Z( stale_term_join_mutual_add_after_election() );
    return 0;
}

int stale_term_join_higher_term_joiner_test()
{
    FakeCluster c(2);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    // S2 has a higher term than S1's and lists another server, as with a
    // reused data directory, so it is not elected and its log is empty.
    auto init_cb = [&](RaftPkg* pp) {
        if (pp == &s2) {
            ptr<cluster_config> conf = cs_new<cluster_config>();
            conf->get_servers().push_back(pp->getTestMgr()->get_srv_config());
            conf->get_servers().push_back(cs_new<srv_config>(3, "S3"));
            pp->getTestMgr()->save_config(*conf);
            pp->getTestMgr()->save_state(srv_state(5, -1, true, false, false));
        }
    };
    std::atomic<int> join_failed(0);
    std::atomic<int> join_failed_leader(0);
    auto join_failed_cb = [&](cb_func::Type type, cb_func::Param* param) {
        if ( type == cb_func::Type::ServerJoinFailed &&
             param->myId == s1.myId && param->peerId == s2.myId ) {
            ++join_failed;
            join_failed_leader = param->leaderId;
        }
        return cb_default(type, param);
    };
    CHK_Z( launch_servers( pkgs, nullptr, false, join_failed_cb, init_cb ) );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_FALSE( s2.raftServer->is_leader() );
    CHK_Z( s2.raftServer->get_last_log_idx() );
    CHK_GT( s2.raftServer->get_term(), s1.raftServer->get_term() );
    ulong s2_term = s2.raftServer->get_term();

    // S1 adds S2. S2 refuses the join from S1's lower term.
    s1.raftServer->add_srv( *(s2.getTestMgr()->get_srv_config()) );
    CHK_TRUE( s1.fNet->delieverReqTo(s2.myEndpoint) );
    CHK_EQ( s2_term, s2.raftServer->get_term() );
    CHK_EQ( s2_term, s2.getTestMgr()->read_state()->get_term() );
    CHK_EQ( 2, s2.raftServer->get_config()->get_servers().size() );
    CHK_FALSE( s2.raftServer->is_catching_up() );

    // The refusal carries S2's term: S1 steps down to it and ends the add.
    CHK_Z( join_failed.load() );
    CHK_TRUE( s1.fNet->handleRespFrom(s2.myEndpoint) );
    CHK_FALSE( s1.raftServer->is_leader() );
    CHK_EQ( s2_term, s1.raftServer->get_term() );
    CHK_EQ( s2_term, s1.getTestMgr()->read_state()->get_term() );
    CHK_NULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    CHK_EQ( 0, s1.fNet->getNumPendingReqs(s2.myEndpoint) );
    CHK_EQ( 1, join_failed.load() );
    // S1 knows no leader now, and the callback says so.
    CHK_EQ( -1, join_failed_leader.load() );
    CHK_EQ( -1, s1.raftServer->get_leader() );

    // S1 is elected above S2's term, and the retried add succeeds.
    s1.fTimer->invoke( timer_task_type::election_timer );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_GT( s1.raftServer->get_term(), s2_term );
    CHK_Z( make_group( {&s1, &s2} ) );

    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_FALSE( s2.raftServer->is_leader() );
    CHK_EQ( s1.myId, s2.raftServer->get_leader() );
    CHK_EQ( 2, s1.raftServer->get_config()->get_servers().size() );
    CHK_EQ( s1.raftServer->get_term(), s2.raftServer->get_term() );
    CHK_FALSE( s2.raftServer->is_catching_up() );
    CHK_EQ( s1.raftServer->get_last_log_idx(), s2.raftServer->get_last_log_idx() );
    CHK_EQ( s1.raftServer->get_committed_log_idx(),
            s2.raftServer->get_committed_log_idx() );

    c.shutdown();

    return 0;
}

int stale_term_join_refusal_from_other_server_test()
{
    FakeCluster c({1, 3});
    RaftPkg& s1 = c[1];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    // S3 starts alone in its configuration with a higher term than S1's.
    auto init_cb = [&](RaftPkg* pp) {
        if (pp == &s3) {
            pp->getTestMgr()->save_state(srv_state(5, -1, true, false, false));
        }
    };
    CHK_Z( launch_servers( pkgs, nullptr, false, cb_default, init_cb ) );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_TRUE( s1.raftServer->is_leader() );
    ulong s1_term = s1.raftServer->get_term();
    CHK_GT( s3.raftServer->get_term(), s1_term );

    // S1 adds server 2 at S3's endpoint. S3 refuses the join with its own
    // ID and term, which do not make S1 step down.
    srv_config s2_conf(2, s3.myEndpoint);
    CHK_TRUE( s1.raftServer->add_srv(s2_conf)->get_accepted() );
    CHK_TRUE( s1.fNet->delieverReqTo(s3.myEndpoint) );
    CHK_TRUE( s1.fNet->handleRespFrom(s3.myEndpoint) );
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_EQ( s1_term, s1.raftServer->get_term() );
    CHK_EQ( s1_term, s1.getTestMgr()->read_state()->get_term() );
    CHK_TRUE( s3.raftServer->is_leader() );

    c.shutdown();

    return 0;
}

int stale_term_join_while_adding_test()
{
    FakeCluster c(4);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    RaftPkg& s4 = c[4];
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    ulong old_term = 0;
    ulong new_term = 0;
    CHK_Z( hand_leadership_to_s2(pkgs, old_term, new_term) );

    // S2 is adding S4, and its join request to S4 is not delivered yet.
    CHK_Z( launch_servers( {&s4} ) );
    ptr<raft_result> ret =
        s2.raftServer->add_srv( *(s4.getTestMgr()->get_srv_config()) );
    CHK_TRUE( ret->get_accepted() );
    CHK_EQ( 1, s2.fNet->getNumPendingReqs(s4.myEndpoint) );
    int voted_for = s2.getTestMgr()->read_state()->get_voted_for();

    // S1's join request from `old_term` comes from a lower ID than S2's, but
    // S2 is not adding S1, so S2 keeps its leadership and its term.
    bool accepted = true;
    CHK_Z( deliver_by_hand(s1, s2, make_join_req(s1, s2, old_term), &accepted) );
    CHK_TRUE( s2.raftServer->is_leader() );
    CHK_EQ( new_term, s2.raftServer->get_term() );
    CHK_EQ( voted_for, s2.getTestMgr()->read_state()->get_voted_for() );
    CHK_FALSE( accepted );

    return 0;
}

int join_request_with_bad_config_test()
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    // Each server leads its own single-server cluster.
    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_TRUE( s2.raftServer->is_leader() );

    // S2 is adding S3, and its join request to S3 is not delivered yet.
    ptr<raft_result> ret =
        s2.raftServer->add_srv( *(s3.getTestMgr()->get_srv_config()) );
    CHK_TRUE( ret->get_accepted() );
    ptr<peer> joiner = s2.fNet->getServerToJoin(s2.raftServer.get());
    CHK_NONNULL( joiner.get() );

    ulong term = s2.raftServer->get_term();
    int voted_for = s2.getTestMgr()->read_state()->get_voted_for();
    CHK_NEQ( -1, voted_for );
    CHK_FALSE( s2.raftServer->is_catching_up() );

    // A join request from S1, which has the lower ID, in a newer term,
    // with the last byte of its configuration cut off.
    s1.fNet->create_client(s2.myEndpoint);
    ptr<buffer> cut = drop_last_byte(s1.raftServer->get_config()->serialize());
    ptr<req_msg> bad_req = make_join_req(s1, s2, term + 1);
    bad_req->log_entries()[0] =
        cs_new<log_entry>(term + 1, cut, log_val_type::conf);

    CHK_Z( deliver_by_hand_parse_fails(s1, s2, bad_req) );

    // Nothing changed: S2 still leads in its term with its vote, is not
    // catching up, and is still adding S3.
    CHK_TRUE( s2.raftServer->is_leader() );
    CHK_EQ( s2.myId, s2.raftServer->get_leader() );
    CHK_EQ( term, s2.raftServer->get_term() );
    CHK_EQ( term, s2.getTestMgr()->read_state()->get_term() );
    CHK_EQ( voted_for, s2.getTestMgr()->read_state()->get_voted_for() );
    CHK_FALSE( s2.raftServer->is_catching_up() );
    CHK_FALSE( s2.getTestMgr()->read_state()->is_catching_up() );
    CHK_TRUE( joiner == s2.fNet->getServerToJoin(s2.raftServer.get()) );

    // The same request with the whole configuration is accepted: S2 yields
    // its add to the lower ID and follows S1 in the newer term.
    bool accepted = false;
    CHK_Z( deliver_by_hand(s1, s2, make_join_req(s1, s2, term + 1), &accepted) );
    CHK_TRUE( accepted );
    CHK_FALSE( s2.raftServer->is_leader() );
    CHK_EQ( s1.myId, s2.raftServer->get_leader() );
    CHK_EQ( term + 1, s2.raftServer->get_term() );
    CHK_TRUE( s2.raftServer->is_catching_up() );
    CHK_NULL( s2.fNet->getServerToJoin(s2.raftServer.get()).get() );

    return 0;
}

int stale_term_catch_up_requests_test()
{
    FakeCluster c(4);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    RaftPkg& s4 = c[4];
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    ulong old_term = 0;
    ulong new_term = 0;
    CHK_Z( hand_leadership_to_s2(pkgs, old_term, new_term) );

    // S4 accepts S2's join and catches up under S2 in `new_term`.
    CHK_Z( launch_servers( {&s4} ) );
    CHK_Z( wait_for_sm_exec( {&s4}, COMMIT_TIMEOUT_SEC ) );
    ptr<raft_result> ret =
        s2.raftServer->add_srv( *(s4.getTestMgr()->get_srv_config()) );
    CHK_TRUE( ret->get_accepted() );
    CHK_TRUE( s2.fNet->delieverReqTo(s4.myEndpoint) );
    CHK_TRUE( s2.fNet->handleRespFrom(s4.myEndpoint) );
    CHK_TRUE( s4.getTestMgr()->read_state()->is_catching_up() );
    CHK_EQ( new_term, s4.raftServer->get_term() );

    // Catch-up requests that S1 sent while it was adding S4 in `old_term`
    // arrive now. S4 ignores them.
    s1.fNet->create_client(s4.myEndpoint);
    ulong last_idx = s4.raftServer->get_last_log_idx();
    ulong commit_idx = s4.raftServer->get_target_committed_log_idx();
    ptr<log_store> s1_log = s1.getTestMgr()->load_log_store();
    CHK_GT( s1_log->next_slot(), last_idx + 1 );

    // (a) A log sync request.
    ptr<req_msg> sync_req = cs_new<req_msg>(
        old_term,
        msg_type::sync_log_request,
        s1.myId,
        s4.myId,
        0,
        last_idx,
        s1.raftServer->get_committed_log_idx());
    sync_req->log_entries().push_back(
        cs_new<log_entry>(old_term,
                          s1_log->pack(last_idx + 1,
                                       s1_log->next_slot() - last_idx - 1),
                          log_val_type::log_pack));
    bool accepted = true;
    CHK_Z( deliver_by_hand(s1, s4, sync_req, &accepted) );
    CHK_EQ( last_idx, s4.raftServer->get_last_log_idx() );
    CHK_EQ( commit_idx, s4.raftServer->get_target_committed_log_idx() );
    CHK_FALSE( accepted );

    // (b) The first object of a snapshot newer than S4's commit index.
    ulong snp_idx = s1.raftServer->get_committed_log_idx();
    CHK_GT( snp_idx, s4.raftServer->get_target_committed_log_idx() );
    ptr<snapshot> snp = cs_new<snapshot>(snp_idx,
                                         s1_log->term_at(snp_idx),
                                         s1.raftServer->get_config());
    ptr<buffer> snp_data = buffer::alloc(sizeof(ulong) * 2);
    buffer_serializer bs(snp_data);
    bs.put_u64(1);
    bs.put_u64(snp_idx);
    snapshot_sync_req snp_sync(snp, 0, snp_data, false);
    ptr<req_msg> snp_req = cs_new<req_msg>(
        old_term,
        msg_type::install_snapshot_request,
        s1.myId,
        s4.myId,
        snp->get_last_log_term(),
        snp->get_last_log_idx(),
        s1.raftServer->get_committed_log_idx());
    snp_req->log_entries().push_back(
        cs_new<log_entry>(old_term,
                          snp_sync.serialize(),
                          log_val_type::snp_sync_req));
    CHK_FALSE( s4.getTestMgr()->read_state()->is_receiving_snapshot() );
    accepted = true;
    CHK_Z( deliver_by_hand(s1, s4, snp_req, &accepted) );
    CHK_FALSE( s4.getTestMgr()->read_state()->is_receiving_snapshot() );
    CHK_FALSE( accepted );

    return 0;
}

// Counts the `SaveSnapshot` callbacks of S3, which declines every snapshot.
static std::atomic<size_t> s3_save_snapshot_count(0);

static cb_func::ReturnCode s3_save_snapshot_cb(cb_func::Type type,
                                               cb_func::Param* param)
{
    if (type == cb_func::Type::SaveSnapshot && param && param->myId == 3) {
        ++s3_save_snapshot_count;
        return cb_func::ReturnCode::ReturnNull;
    }
    return cb_default(type, param);
}

int snapshot_without_next_index_test()
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    s3_save_snapshot_count = 0;
    CHK_Z( launch_servers( pkgs, nullptr, false, s3_save_snapshot_cb ) );
    CHK_Z( make_group( pkgs ) );

    raft_params param = s1.raftServer->get_current_params();
    param.return_method_ = raft_params::async_handler;
    s1.raftServer->update_params(param);

    CHK_TRUE( append_test_msg(s1, "before")->get_accepted() );
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    ulong term = s1.raftServer->get_term();
    ulong last_idx = s3.raftServer->get_last_log_idx();
    ulong commit_idx = s3.raftServer->get_target_committed_log_idx();
    ulong start_idx = s3.getTestMgr()->load_log_store()->start_index();
    ptr<snapshot> last_snp = s3.getTestSm()->last_snapshot();
    CHK_FALSE( s3.getTestMgr()->read_state()->is_receiving_snapshot() );
    CHK_EQ( 0, s3_save_snapshot_count.load() );

    // The leader sends, in its term, the objects of a snapshot whose index
    // has no next index.
    ulong snp_idx = std::numeric_limits<ulong>::max();
    ptr<snapshot> snp = cs_new<snapshot>(snp_idx,
                                         term,
                                         s1.raftServer->get_config());
    std::vector< std::pair<ulong, bool> > objects =
        { {0, false}, {0, true}, {1, false}, {1, true} };
    for (auto& obj: objects) {
        ptr<buffer> snp_data = buffer::alloc(sizeof(ulong) * 2);
        buffer_serializer bs(snp_data);
        bs.put_u64(1);
        bs.put_u64(snp_idx);
        snapshot_sync_req snp_sync(snp, obj.first, snp_data, obj.second);
        ptr<req_msg> snp_req = cs_new<req_msg>(
            term,
            msg_type::install_snapshot_request,
            s1.myId,
            s3.myId,
            snp->get_last_log_term(),
            snp->get_last_log_idx(),
            s1.raftServer->get_committed_log_idx());
        snp_req->log_entries().push_back(
            cs_new<log_entry>(term,
                              snp_sync.serialize(),
                              log_val_type::snp_sync_req));
        bool accepted = true;
        CHK_Z( deliver_by_hand(s1, s3, snp_req, &accepted) );
        CHK_EQ( 0, s3_save_snapshot_count.load() );
        CHK_FALSE( accepted );
        CHK_FALSE( s3.getTestMgr()->read_state()->is_receiving_snapshot() );
        CHK_EQ( last_idx, s3.raftServer->get_last_log_idx() );
        CHK_EQ( commit_idx, s3.raftServer->get_target_committed_log_idx() );
        CHK_EQ( start_idx, s3.getTestMgr()->load_log_store()->start_index() );
        CHK_TRUE( last_snp == s3.getTestSm()->last_snapshot() );
    }

    // S3 still replicates from S1.
    CHK_TRUE( append_test_msg(s1, "after")->get_accepted() );
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_GT( s3.raftServer->get_target_committed_log_idx(), commit_idx );
    CHK_EQ( s1.getTestSm()->last_commit_index(),
            s3.getTestSm()->last_commit_index() );

    return 0;
}

int join_drops_unfinished_snapshot_transfer_test(bool keep_apart)
{
    FakeCluster c(4);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    RaftPkg& s4 = c[4];
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    ulong old_term = 0;
    ulong new_term = 0;
    CHK_Z( hand_leadership_to_s2(pkgs, old_term, new_term) );

    // S2 compacts its log, so that it sends a snapshot to a joiner.
    raft_params param = s2.raftServer->get_current_params();
    param.return_method_ = raft_params::async_handler;
    s2.raftServer->update_params(param);
    for (size_t ii = 0; ii < 10; ++ii) {
        ptr<buffer> msg = make_test_msg("test" + std::to_string(ii));
        CHK_TRUE( s2.raftServer->append_entries( {msg} )->get_accepted() );
    }
    s2.fNet->execReqResp();
    s2.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_GT( s2.getTestMgr()->load_log_store()->start_index(), 1 );

    // S4 accepts S2's join and saves the first object of S2's snapshot.
    CHK_Z( launch_servers( {&s4} ) );
    CHK_Z( wait_for_sm_exec( {&s4}, COMMIT_TIMEOUT_SEC ) );
    s4.getTestSm()->setKeepReceivedSnapshotApart(keep_apart);
    ptr<raft_result> ret =
        s2.raftServer->add_srv( *(s4.getTestMgr()->get_srv_config()) );
    CHK_TRUE( ret->get_accepted() );
    CHK_TRUE( s2.fNet->delieverReqTo(s4.myEndpoint) );
    CHK_TRUE( s2.fNet->handleRespFrom(s4.myEndpoint) );
    CHK_TRUE( s2.fNet->delieverReqTo(s4.myEndpoint) );
    CHK_TRUE( s4.getTestMgr()->read_state()->is_receiving_snapshot() );

    // S2 hands leadership to S1 before the transfer ends.
    s2.raftServer->yield_leadership(false, s1.myId);
    s2.fTimer->invoke(timer_task_type::heartbeat_timer);
    for (size_t ii = 0; ii < 2; ++ii) {
        s2.fNet->execReqResp(s1.myEndpoint);
        s2.fNet->execReqResp(s3.myEndpoint);
    }
    s1.fNet->execReqResp();
    CHK_TRUE( s1.raftServer->is_leader() );
    for (size_t ii = 0; ii < 2; ++ii) {
        s1.fTimer->invoke(timer_task_type::heartbeat_timer);
        s1.fNet->execReqResp();
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }
    ulong next_term = s1.raftServer->get_term();
    CHK_GT( next_term, new_term );
    CHK_EQ( new_term, s4.raftServer->get_term() );

    // S1 sends S4 a new join. With a state machine that keeps received
    // objects apart, S4 saves the cleared flag with the new term.
    ret = s1.raftServer->add_srv( *(s4.getTestMgr()->get_srv_config()) );
    CHK_TRUE( ret->get_accepted() );
    CHK_TRUE( s1.fNet->delieverReqTo(s4.myEndpoint) );
    CHK_EQ( next_term, s4.getTestMgr()->read_state()->get_term() );
    CHK_TRUE( s4.getTestMgr()->read_state()->is_catching_up() );
    CHK_EQ( !keep_apart,
            s4.getTestMgr()->read_state()->is_receiving_snapshot() );
    CHK_EQ( !keep_apart, s4.raftServer->is_receiving_snapshot() );

    return 0;
}

int equal_term_join_keeps_vote_test()
{
    FakeCluster c(4);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    RaftPkg& s4 = c[4];
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    ulong old_term = 0;
    ulong new_term = 0;
    CHK_Z( hand_leadership_to_s2(pkgs, old_term, new_term) );

    // S2 removes S3 and adds it again in `new_term`.
    s2.raftServer->remove_srv(s3.myId);
    s2.fNet->execReqResp();
    s2.fNet->execReqResp();
    s2.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_EQ( 2, s2.raftServer->get_config()->get_servers().size() );

    ptr<raft_result> ret =
        s2.raftServer->add_srv( *(s3.getTestMgr()->get_srv_config()) );
    CHK_TRUE( ret->get_accepted() );
    CHK_TRUE( s2.fNet->delieverReqTo(s3.myEndpoint) );
    CHK_TRUE( s2.fNet->handleRespFrom(s3.myEndpoint) );

    // S3 accepted the join, is catching up, and keeps its vote for S2.
    CHK_EQ( new_term, s2.raftServer->get_term() );
    CHK_TRUE( s3.raftServer->is_catching_up() );
    CHK_EQ( new_term, s3.getTestMgr()->read_state()->get_term() );
    CHK_EQ( s2.myId, s3.getTestMgr()->read_state()->get_voted_for() );

    // S3 cannot vote twice in `new_term`: it denies S1, then grants S2, which
    // it voted for, a request with the same log position, so the denial is
    // not the log check.
    bool accepted = true;
    CHK_Z( deliver_by_hand(s1, s3, make_vote_req(s1, s3, new_term), &accepted) );
    CHK_FALSE( accepted );
    CHK_Z( deliver_by_hand(s2, s3, make_vote_req(s2, s3, new_term), &accepted) );
    CHK_TRUE( accepted );

    // S3 finishes catching up and is in S2's configuration again.
    for (size_t ii = 0; ii < 4; ++ii) {
        s2.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    for (size_t ii = 0; ii < 2; ++ii) {
        s2.fTimer->invoke(timer_task_type::heartbeat_timer);
        s2.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }
    CHK_EQ( 3, s2.raftServer->get_config()->get_servers().size() );
    CHK_FALSE( s3.raftServer->is_catching_up() );

    // S4 voted for itself in its own lower term. Joining S2 moves it to
    // `new_term`, where it has not voted.
    CHK_Z( launch_servers( {&s4} ) );
    CHK_Z( wait_for_sm_exec( {&s4}, COMMIT_TIMEOUT_SEC ) );
    CHK_EQ( s4.myId, s4.getTestMgr()->read_state()->get_voted_for() );
    CHK_GT( new_term, s4.raftServer->get_term() );
    ret = s2.raftServer->add_srv( *(s4.getTestMgr()->get_srv_config()) );
    CHK_TRUE( ret->get_accepted() );
    CHK_TRUE( s2.fNet->delieverReqTo(s4.myEndpoint) );
    CHK_TRUE( s2.fNet->handleRespFrom(s4.myEndpoint) );
    CHK_TRUE( s4.getTestMgr()->read_state()->is_catching_up() );
    CHK_EQ( new_term, s4.getTestMgr()->read_state()->get_term() );
    CHK_EQ( -1, s4.getTestMgr()->read_state()->get_voted_for() );

    return 0;
}

// Finishes a join that the joiner has accepted: `leader` syncs its log to the
// joiner and commits the configuration that adds it.
static int finish_join(RaftPkg& leader, const std::vector<RaftPkg*>& pkgs) {
    for (size_t ii = 0; ii < 6; ++ii) {
        // The last rounds tell the joiner that its configuration is committed.
        if (ii >= 4) leader.fTimer->invoke(timer_task_type::heartbeat_timer);
        // One server at a time: the fake network is not safe to use while the
        // commit thread of `leader` adds a peer.
        for (RaftPkg* pp: pkgs) {
            if (pp == &leader) continue;
            leader.fNet->execReqResp(pp->myEndpoint);
            CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
        }
    }
    return 0;
}

// A join request from server `src_id` in `term` that carries `conf`.
static ptr<req_msg> make_join_req_from(int src_id,
                                       RaftPkg& dst,
                                       ulong term,
                                       ptr<cluster_config> conf)
{
    ptr<req_msg> req = cs_new<req_msg>(
        term, msg_type::join_cluster_request, src_id, dst.myId, 0, 1, 1);
    req->log_entries().push_back(
        cs_new<log_entry>(term, conf->serialize(), log_val_type::conf));
    return req;
}

static std::string to_hex(ptr<buffer> buf) {
    std::string ret;
    for (size_t ii = 0; ii < buf->size(); ++ii) {
        char byte[3];
        snprintf(byte, sizeof(byte), "%02x", buf->data_begin()[ii]);
        ret += byte;
    }
    return ret;
}

// Everything that a refused join request must leave as it was, in memory and
// saved. `peer_ids` are the possible members of the cluster.
static std::string membership_of(RaftPkg& pkg, const std::vector<int>& peer_ids) {
    std::stringstream ss;
    ss << "leads " << pkg.raftServer->is_leader()
       << ", leader " << pkg.raftServer->get_leader()
       << ", term " << pkg.raftServer->get_term()
       << ", catching up " << pkg.raftServer->is_catching_up()
       << ", config " << to_hex(pkg.raftServer->get_config()->serialize());
    for (int peer_id: peer_ids) {
        ptr<peer> pp = pkg.fNet->getPeer(pkg.raftServer.get(), peer_id);
        ss << ", peer " << peer_id << " " << pp.get();
        if (pp) ss << " abandoned " << pp->is_abandoned();
    }
    ptr<srv_state> saved = pkg.getTestMgr()->read_state();
    ss << "; saved term " << saved->get_term()
       << ", voted for " << saved->get_voted_for()
       << ", catching up " << saved->is_catching_up()
       << ", config " << to_hex(pkg.getTestMgr()->load_config()->serialize());
    return ss.str();
}

int join_request_at_member_test()
{
    FakeCluster c(4);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    RaftPkg& s4 = c[4];
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};
    const std::vector<int> ids = {s1.myId, s2.myId, s3.myId, s4.myId};

    // S2 leads, and S3 has voted for S2.
    ulong old_term = 0;
    ulong term = 0;
    CHK_Z( hand_leadership_to_s2(pkgs, old_term, term) );

    // A server outside the configuration.
    const int outsider = 999;

    // The leader and a follower refuse every join request, whoever sends it
    // and whatever configuration it carries, and nothing changes.
    for (RaftPkg* dst: {&s2, &s3}) {
        ptr<cluster_config> no_servers = cs_new<cluster_config>();
        ptr<cluster_config> whole = s1.raftServer->get_config();
        ptr<cluster_config> without_dst =
            cluster_config::deserialize(*whole->serialize());
        without_dst->get_servers().remove(without_dst->get_server(dst->myId));
        CHK_EQ( 2, without_dst->get_servers().size() );

        const std::string before = membership_of(*dst, ids);
        for (int src_id: {outsider, s1.myId}) {
            for (ptr<cluster_config> conf: {no_servers, without_dst, whole}) {
                for (ulong req_term: {term, term + 1}) {
                    _msg( "S%d, request from %d with %zu servers in term %zu\n",
                          dst->myId, src_id, conf->get_servers().size(),
                          (size_t)req_term );
                    ptr<req_msg> req =
                        make_join_req_from(src_id, *dst, req_term, conf);
                    ptr<resp_msg> resp = dst->fNet->gotMsg(req);
                    CHK_NONNULL( resp.get() );
                    CHK_FALSE( resp->get_accepted() );
                    CHK_EQ( term, resp->get_term() );
                    CHK_EQ( before, membership_of(*dst, ids) );
                }
            }
        }
    }

    // A refused request does not cancel the add of S4 that S2 has started.
    CHK_Z( launch_servers( {&s4} ) );
    CHK_Z( wait_for_sm_exec( {&s4}, COMMIT_TIMEOUT_SEC ) );
    ptr<raft_result> ret =
        s2.raftServer->add_srv( *(s4.getTestMgr()->get_srv_config()) );
    CHK_TRUE( ret->get_accepted() );
    ptr<peer> joiner = s2.fNet->getServerToJoin(s2.raftServer.get());
    CHK_NONNULL( joiner.get() );
    const std::string before = membership_of(s2, ids);
    ptr<req_msg> req =
        make_join_req_from(outsider, s2, term + 1, s1.raftServer->get_config());
    CHK_FALSE( s2.fNet->gotMsg(req)->get_accepted() );
    CHK_EQ( before, membership_of(s2, ids) );
    CHK_TRUE( joiner == s2.fNet->getServerToJoin(s2.raftServer.get()) );

    // S4 is not a member of another cluster: it accepts the join of S2.
    CHK_TRUE( s2.fNet->delieverReqTo(s4.myEndpoint) );
    CHK_TRUE( s4.raftServer->is_catching_up() );
    CHK_TRUE( s2.fNet->handleRespFrom(s4.myEndpoint) );
    pkgs.push_back(&s4);
    CHK_Z( finish_join(s2, pkgs) );
    CHK_EQ( 4, s2.raftServer->get_config()->get_servers().size() );
    CHK_EQ( 4, s4.raftServer->get_config()->get_servers().size() );
    CHK_FALSE( s4.raftServer->is_catching_up() );

    // All four servers commit a new message.
    raft_params param = s2.raftServer->get_current_params();
    param.return_method_ = raft_params::async_handler;
    s2.raftServer->update_params(param);
    CHK_TRUE( append_test_msg(s2)->get_accepted() );
    const uint64_t idx = s2.raftServer->get_last_log_idx();
    s2.fNet->execReqResp();
    s2.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    for (RaftPkg* pp: pkgs) {
        CHK_EQ( idx, pp->raftServer->get_committed_log_idx() );
    }

    return 0;
}

int join_request_after_restart_while_joining_test()
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    // S3 runs alone at first, so it has a log.
    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( {&s1, &s2} ) );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // S3 restarts in the middle of a join to S1. Its log or its snapshot has
    // the configuration that adds it, and its saved state says it is catching up.
    const ulong s3_term = s3.raftServer->get_term();
    s3.raftServer->shutdown();
    ptr<cluster_config> conf =
        cluster_config::deserialize(*s1.raftServer->get_config()->serialize());
    conf->get_servers().push_back(s3.getTestMgr()->get_srv_config());
    s3.getTestMgr()->save_config(*conf);
    s3.getTestMgr()->save_state( srv_state(s3_term, -1, true, true, false) );
    s3.restartServer();
    s3.fNet->listen(s3.raftServer);
    CHK_TRUE( s3.raftServer->is_catching_up() );
    CHK_GT( s3.getTestMgr()->load_log_store()->next_slot(), 1 );
    CHK_EQ( 3, s3.raftServer->get_config()->get_servers().size() );

    // S1 sends the join again, and S3 accepts it.
    ptr<raft_result> ret =
        s1.raftServer->add_srv( *(s3.getTestMgr()->get_srv_config()) );
    CHK_TRUE( ret->get_accepted() );
    CHK_TRUE( s1.fNet->delieverReqTo(s3.myEndpoint) );
    CHK_TRUE( s1.fNet->getFirstPendingResp(s3.myEndpoint)->get_accepted() );
    CHK_TRUE( s1.fNet->handleRespFrom(s3.myEndpoint) );
    CHK_Z( finish_join(s1, pkgs) );
    CHK_EQ( 3, s1.raftServer->get_config()->get_servers().size() );
    CHK_EQ( 3, s3.raftServer->get_config()->get_servers().size() );
    CHK_FALSE( s3.raftServer->is_catching_up() );

    return 0;
}

int rejoin_after_missed_removal_test()
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // S1 removes S3, which is unreachable, so S3 does not learn of it.
    s1.raftServer->remove_srv(s3.myId);
    s1.fNet->execReqResp(s2.myEndpoint);
    s1.fNet->makeReqFailAll(s3.myEndpoint);
    for (size_t ii = 0; ii < 10; ++ii) {
        s1.fTimer->invoke(timer_task_type::heartbeat_timer);
        s1.fNet->execReqResp(s2.myEndpoint);
        s1.fNet->makeReqFailAll(s3.myEndpoint);
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_EQ( 2, s1.raftServer->get_config()->get_servers().size() );
    CHK_EQ( 2, s2.raftServer->get_config()->get_servers().size() );
    CHK_EQ( 3, s3.raftServer->get_config()->get_servers().size() );

    // S3 is still a member of the cluster that it knows, so it refuses to join.
    ptr<raft_result> ret =
        s1.raftServer->add_srv( *(s3.getTestMgr()->get_srv_config()) );
    CHK_TRUE( ret->get_accepted() );
    CHK_TRUE( s1.fNet->delieverReqTo(s3.myEndpoint) );
    CHK_FALSE( s1.fNet->getFirstPendingResp(s3.myEndpoint)->get_accepted() );
    CHK_TRUE( s1.fNet->handleRespFrom(s3.myEndpoint) );
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_NULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    CHK_EQ( 2, s1.raftServer->get_config()->get_servers().size() );
    CHK_EQ( 3, s3.raftServer->get_config()->get_servers().size() );
    CHK_FALSE( s3.raftServer->is_catching_up() );

    // S3 learns from the answers to its pre-vote that it was removed, and
    // steps down two election timeouts later.
    s3.fTimer->invoke(timer_task_type::election_timer);
    s3.fNet->execReqResp();
    CHK_EQ( 2, s3.fNet->getStepsToDown(s3.raftServer.get()) );
    CHK_TRUE( s3.getTestMgr()->read_state()->is_election_timer_allowed() );
    s3.fTimer->invoke(timer_task_type::election_timer);
    s3.fTimer->invoke(timer_task_type::election_timer);
    CHK_FALSE( s3.getTestMgr()->read_state()->is_election_timer_allowed() );

    // Now it accepts the join.
    ret = s1.raftServer->add_srv( *(s3.getTestMgr()->get_srv_config()) );
    CHK_TRUE( ret->get_accepted() );
    CHK_TRUE( s1.fNet->delieverReqTo(s3.myEndpoint) );
    CHK_TRUE( s1.fNet->getFirstPendingResp(s3.myEndpoint)->get_accepted() );
    CHK_TRUE( s1.fNet->handleRespFrom(s3.myEndpoint) );
    CHK_Z( finish_join(s1, pkgs) );
    CHK_EQ( 3, s1.raftServer->get_config()->get_servers().size() );
    CHK_EQ( 3, s3.raftServer->get_config()->get_servers().size() );
    CHK_FALSE( s3.raftServer->is_catching_up() );

    return 0;
}

int stale_term_leave_request_test()
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    ulong old_term = 0;
    ulong new_term = 0;
    CHK_Z( hand_leadership_to_s2(pkgs, old_term, new_term) );

    // S1's leave request from `old_term` arrives at S3. S3 does not step down
    // after the two election timeouts that a removal waits for.
    ptr<req_msg> leave_req = cs_new<req_msg>(
        old_term,
        msg_type::leave_cluster_request,
        s1.myId,
        s3.myId,
        0,
        s1.raftServer->get_last_log_idx(),
        s1.raftServer->get_committed_log_idx());
    bool accepted = true;
    CHK_Z( deliver_by_hand(s1, s3, leave_req, &accepted) );
    CHK_EQ( 0, s3.fNet->getStepsToDown(s3.raftServer.get()) );
    s3.fTimer->invoke(timer_task_type::election_timer);
    s3.fTimer->invoke(timer_task_type::election_timer);
    CHK_TRUE( s3.getTestMgr()->read_state()->is_election_timer_allowed() );
    CHK_FALSE( accepted );

    return 0;
}

int stale_term_leader_notifications_test()
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    ulong old_term = 0;
    ulong new_term = 0;
    CHK_Z( hand_leadership_to_s2(pkgs, old_term, new_term) );

    // S1's out-of-log-range warning from `old_term` does not mark S3 out of
    // log range.
    out_of_log_msg ool_msg;
    ool_msg.start_idx_of_leader_ = s1.raftServer->get_last_log_idx() + 1;
    bool accepted = false;
    CHK_Z( deliver_by_hand(
               s1, s3,
               make_notification_req(s1, s3, old_term,
                                     custom_notification_msg::out_of_log_range_warning,
                                     ool_msg.serialize()), &accepted) );
    CHK_FALSE( s3.fNet->isServerOutOfLogRange(s3.raftServer.get()) );

    // S1's leadership takeover request from `old_term` does not make S3 start
    // an election.
    CHK_EQ( 0, s3.fNet->getNumPendingReqs(s1.myEndpoint) );
    CHK_EQ( 0, s3.fNet->getNumPendingReqs(s2.myEndpoint) );
    CHK_Z( deliver_by_hand(
               s1, s3,
               make_notification_req(s1, s3, old_term,
                                     custom_notification_msg::leadership_takeover), &accepted) );
    CHK_EQ( new_term, s3.raftServer->get_term() );
    CHK_FALSE( s3.raftServer->is_leader() );
    CHK_EQ( 0, s3.fNet->getNumPendingReqs(s1.myEndpoint) );
    CHK_EQ( 0, s3.fNet->getNumPendingReqs(s2.myEndpoint) );

    return 0;
}

// S1 leads S1, S2 and S3 in `old_term` and is adding S4: S4 accepted S1's
// join, and S1's first catch-up request to S4 is held. S2 is then elected in
// `new_term` without S1 hearing of it, and S4 accepts S2's join.
static int depose_s1_while_adding_s4(const std::vector<RaftPkg*>& pkgs,
                                     RaftPkg& s4,
                                     raft_params* params,
                                     size_t num_appends,
                                     ulong& old_term,
                                     ulong& new_term)
{
    RaftPkg& s1 = *pkgs[0];
    RaftPkg& s2 = *pkgs[1];
    RaftPkg& s3 = *pkgs[2];

    CHK_Z( launch_servers( pkgs, params ) );
    CHK_Z( make_group( pkgs ) );
    for (RaftPkg* pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }
    for (size_t ii = 0; ii < num_appends; ++ii) {
        CHK_TRUE( append_one(s1, 1)->get_accepted() );
    }
    CHK_Z( drain_and_commit(s1, pkgs) );

    CHK_Z( launch_servers( {&s4}, params ) );
    CHK_Z( wait_for_sm_exec( {&s4}, COMMIT_TIMEOUT_SEC ) );
    old_term = s1.raftServer->get_term();
    CHK_TRUE( s1.raftServer->add_srv( *(s4.getTestMgr()->get_srv_config()) )
                  ->get_accepted() );
    CHK_TRUE( s1.fNet->delieverReqTo(s4.myEndpoint) );
    CHK_TRUE( s1.fNet->handleRespFrom(s4.myEndpoint) );
    CHK_TRUE( s4.raftServer->is_catching_up() );
    CHK_EQ( 1, s1.fNet->getNumPendingReqs(s4.myEndpoint) );
    CHK_EQ( old_term, s1.fNet->getFirstPendingReq(s4.myEndpoint)->get_term() );

    // S2 is elected with S3's vote and commits its first log entry. Nothing
    // is delivered from or to S1 from now on.
    s3.fTimer->invoke( timer_task_type::election_timer );
    s2.fTimer->invoke( timer_task_type::election_timer );
    for (size_t ii = 0; ii < 10 && !s2.raftServer->is_leader(); ++ii) {
        s2.fNet->execReqResp(s3.myEndpoint);
    }
    CHK_TRUE( s2.raftServer->is_leader() );
    for (size_t ii = 0; ii < 10; ++ii) {
        s2.fNet->execReqResp(s3.myEndpoint);
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
        if (!s2.fNet->isConfigChanging(s2.raftServer.get())) break;
        s2.fTimer->invoke( timer_task_type::heartbeat_timer );
    }
    new_term = s2.raftServer->get_term();
    CHK_GT( new_term, old_term );
    CHK_FALSE( s2.fNet->isConfigChanging(s2.raftServer.get()) );
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_EQ( old_term, s1.raftServer->get_term() );
    CHK_NONNULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    CHK_EQ( 1, s1.fNet->getNumPendingReqs(s4.myEndpoint) );

    // S4 accepts S2's join.
    CHK_TRUE( s2.raftServer->add_srv( *(s4.getTestMgr()->get_srv_config()) )
                  ->get_accepted() );
    CHK_TRUE( s2.fNet->execReqResp(s4.myEndpoint) );
    CHK_EQ( new_term, s4.raftServer->get_term() );
    return 0;
}

int stale_term_log_sync_reply_steps_down_test()
{
    FakeCluster c(4);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    RaftPkg& s4 = c[4];
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    // No snapshots, so S1's held request is a log pack.
    raft_params params;
    params.with_election_timeout_lower(0);
    params.with_election_timeout_upper(10000);
    params.with_hb_interval(5000);
    params.with_client_req_timeout(1000000);
    params.with_reserved_log_items(0);
    params.with_snapshot_enabled(0);
    params.with_log_sync_stopping_gap(1);
    params.with_log_sync_batch_size(1);

    ulong old_term = 0;
    ulong new_term = 0;
    CHK_Z( depose_s1_while_adding_s4(pkgs, s4, &params, 3, old_term, new_term) );
    CHK_EQ( msg_type::sync_log_request,
            s1.fNet->getFirstPendingReq(s4.myEndpoint)->get_type() );

    // S2 completes adding S4, so S4's log goes past S1's commit index.
    for (size_t ii = 0; ii < 50; ++ii) {
        s2.fNet->execReqResp(s4.myEndpoint);
        s2.fNet->execReqResp(s3.myEndpoint);
        CHK_Z( wait_for_sm_exec( {&s2, &s3, &s4}, COMMIT_TIMEOUT_SEC ) );
        if ( s2.raftServer->get_config()->get_server(s4.myId) &&
             !s2.fNet->isConfigChanging(s2.raftServer.get()) &&
             !s4.raftServer->is_catching_up() ) break;
        s2.fTimer->invoke( timer_task_type::heartbeat_timer );
    }
    CHK_NONNULL( s2.raftServer->get_config()->get_server(s4.myId).get() );
    CHK_FALSE( s2.fNet->isConfigChanging(s2.raftServer.get()) );
    CHK_FALSE( s4.raftServer->is_catching_up() );
    CHK_GT( s4.raftServer->get_last_log_idx(),
            s1.raftServer->get_target_committed_log_idx() );
    ulong s1_last = s1.raftServer->get_last_log_idx();

    // S1's pack arrives late. S4 refuses it, and S1 steps down without
    // sending anything more or appending the new configuration.
    CHK_TRUE( s1.fNet->delieverReqTo(s4.myEndpoint) );
    CHK_TRUE( s1.fNet->handleRespFrom(s4.myEndpoint) );
    CHK_FALSE( s1.raftServer->is_leader() );
    CHK_EQ( new_term, s1.raftServer->get_term() );
    CHK_EQ( new_term, s1.getTestMgr()->read_state()->get_term() );
    CHK_NULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    CHK_EQ( 0, s1.fNet->getNumPendingReqs(s4.myEndpoint) );
    CHK_EQ( s1_last, s1.raftServer->get_last_log_idx() );
    CHK_FALSE( s1.fNet->isConfigChanging(s1.raftServer.get()) );
    CHK_NULL( s1.fNet->getUncommittedConfig(s1.raftServer.get()).get() );
    CHK_EQ( new_term, s4.raftServer->get_term() );
    CHK_EQ( s2.myId, s4.raftServer->get_leader() );

    return 0;
}

int stale_term_snapshot_reply_steps_down_test()
{
    FakeCluster c(4);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    RaftPkg& s4 = c[4];
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    // S1 has compacted its log into a snapshot, so S1's held request is the
    // first snapshot chunk. S2's own catch-up request to S4 stays undelivered.
    ulong old_term = 0;
    ulong new_term = 0;
    CHK_Z( depose_s1_while_adding_s4(pkgs, s4, nullptr, 10, old_term, new_term) );
    CHK_GT( s1.getTestMgr()->load_log_store()->start_index(),
            s4.getTestMgr()->load_log_store()->next_slot() );
    CHK_EQ( msg_type::install_snapshot_request,
            s1.fNet->getFirstPendingReq(s4.myEndpoint)->get_type() );
    ulong s1_last = s1.raftServer->get_last_log_idx();

    // S1's chunk arrives late. S4 refuses it, and S1 steps down without
    // restarting the snapshot.
    CHK_TRUE( s1.fNet->delieverReqTo(s4.myEndpoint) );
    CHK_TRUE( s1.fNet->handleRespFrom(s4.myEndpoint) );
    CHK_FALSE( s1.raftServer->is_leader() );
    CHK_EQ( new_term, s1.raftServer->get_term() );
    CHK_EQ( new_term, s1.getTestMgr()->read_state()->get_term() );
    CHK_NULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    CHK_EQ( 0, s1.fNet->getNumPendingReqs(s4.myEndpoint) );
    CHK_EQ( s1_last, s1.raftServer->get_last_log_idx() );
    CHK_FALSE( s1.fNet->isConfigChanging(s1.raftServer.get()) );
    CHK_NULL( s1.fNet->getUncommittedConfig(s1.raftServer.get()).get() );
    CHK_EQ( new_term, s4.raftServer->get_term() );
    CHK_FALSE( s4.raftServer->is_receiving_snapshot() );

    return 0;
}

int deferred_free_from_replaced_rpc_cannot_free_new_request_test()
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Model a non-streamed append response that has deferred its release of
    // busy_flag_, followed by recreation of its RPC client before the stale
    // callback completes.
    s1.fNet->setPeerFree(s1.raftServer.get(), s2.myId);
    CHK_TRUE( s1.fNet->makePeerBusy(s1.raftServer.get(), s2.myId) );
    uint64_t old_rpc_id =
        s1.fNet->markPeerDeferredFree(s1.raftServer.get(), s2.myId);
    CHK_TRUE(old_rpc_id);
    CHK_TRUE( s1.fNet->forceRecreatePeerRpc(s1.raftServer.get(), s2.myId) );

    // A new request owns the deferred release on the replacement client. A
    // late callback from the old client must not clear its busy flag.
    CHK_TRUE( s1.fNet->makePeerBusy(s1.raftServer.get(), s2.myId) );
    uint64_t new_rpc_id =
        s1.fNet->markPeerDeferredFree(s1.raftServer.get(), s2.myId);
    CHK_TRUE(new_rpc_id);
    CHK_TRUE(old_rpc_id != new_rpc_id);
    CHK_FALSE( s1.fNet->consumePeerDeferredFree(
        s1.raftServer.get(), s2.myId, old_rpc_id) );
    CHK_TRUE( s1.fNet->isPeerBusy(s1.raftServer.get(), s2.myId) );
    CHK_TRUE( s1.fNet->consumePeerDeferredFree(
        s1.raftServer.get(), s2.myId, new_rpc_id) );
    CHK_FALSE( s1.fNet->isPeerBusy(s1.raftServer.get(), s2.myId) );

    return 0;
}

int removed_peer_response_during_rejoin_test()
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Remove S2, then S3, so S1's active configuration becomes {S1} while
    // S2 retains its old peer object for S3.
    s1.raftServer->remove_srv(s2.myId);
    for (size_t ii = 0; ii < 3; ++ii)
    {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Keep an accepted pre-vote response from S3 in flight on S2's original
    // peer object. S3 will later be removed from S2's configuration. S2 is
    // out of the configuration of S1 now, so no request of S1 ends this
    // pre-vote.
    ulong stale_prevote_term = s2.raftServer->get_term();
    s2.fNet->requestPreVote(s2.raftServer.get());
    CHK_TRUE( s2.fNet->delieverReqTo(s3.myEndpoint) );
    ptr<resp_msg> stale_prevote_resp = cs_new<resp_msg>(
        stale_prevote_term,
        msg_type::pre_vote_response,
        s3.myId,
        s2.myId);
    stale_prevote_resp->accept(1);
    CHK_TRUE( s2.fNet->replaceLastPendingResp(
        s3.myEndpoint, stale_prevote_resp) );

    s1.raftServer->remove_srv(s3.myId);
    for (size_t ii = 0; ii < 3; ++ii)
    {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Rejoin S2 into {S1, S2}. The join request reconfigures S2 and removes
    // S3 from peers_, but the callback above still owns the old S3 object.
    s1.raftServer->add_srv(*s2.getTestMgr()->get_srv_config());
    s1.fNet->execReqResp();
    CHK_TRUE( s2.raftServer->is_catching_up() );

    // Start a pre-vote in the rejoined configuration without delivering S1's
    // request. An accepted response from removed S3 must not complete it and
    // start an election while S2 is catching up.
    s2.fNet->requestPreVote(s2.raftServer.get());
    ulong rejoin_term = s2.raftServer->get_term();
    CHK_TRUE( s2.fNet->handleRespFrom(s3.myEndpoint) );
    CHK_EQ( rejoin_term, s2.raftServer->get_term() );
    CHK_TRUE( s2.raftServer->is_catching_up() );
    CHK_FALSE( s2.raftServer->is_leader() );

    return 0;
}

int late_vote_resp_after_stop_test()
{
    FakeCluster c(3);
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    const uint64_t term = s2.raftServer->get_term();

    // From here S1 is unreachable. S3 times out and its pre-vote is lost,
    // so S3 grants pre-votes.
    s3.fTimer->invoke( timer_task_type::election_timer );
    s3.fNet->makeReqFailAll(s1_addr);
    s3.fNet->makeReqFailAll(s2_addr);

    // S2 times out and wins its pre-vote with S3.
    s2.fTimer->invoke( timer_task_type::election_timer );
    s2.fNet->makeReqFailAll(s1_addr);
    CHK_TRUE( s2.fNet->delieverReqTo(s3_addr) );
    CHK_TRUE( s2.fNet->handleRespFrom(s3_addr) );
    CHK_EQ( term + 1, s2.raftServer->get_term() );

    // S3 grants the vote, the answer is still in flight.
    s2.fNet->makeReqFailAll(s1_addr);
    CHK_TRUE( s2.fNet->delieverReqTo(s3_addr) );
    CHK_EQ( term + 1, s3.raftServer->get_term() );
    CHK_FALSE( s2.raftServer->is_leader() );
    const uint64_t last_idx = s2.raftServer->get_last_log_idx();

    // The answer arrives after S2 started to shut down: it must not make S2
    // the leader.
    s2.raftServer->stop_server();
    CHK_TRUE( s2.fNet->handleRespFrom(s3_addr) );
    CHK_FALSE( s2.raftServer->is_leader() );
    CHK_EQ( last_idx, s2.raftServer->get_last_log_idx() );

    return 0;
}

int late_leave_event_after_stop_test(bool by_heartbeat)
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // The leave request to S3 is queued.
    s1.raftServer->remove_srv(s3.myId);
    const uint64_t last_idx = s1.raftServer->get_last_log_idx();
    const int32 leave_limit = raft_server::get_raft_limits().leave_limit_;

    if (by_heartbeat) {
        // S3 never answers. Every heartbeat counts towards the leave limit,
        // the next one would force the removal.
        for (int32 ii = 0; ii < leave_limit - 1; ++ii) {
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
            CHK_TRUE( s1.fNet->execReqResp(s2_addr) );
        }
        ptr<peer> p3 = s1.fNet->getPeer(s1.raftServer.get(), 3);
        CHK_NONNULL( p3.get() );
        CHK_EQ( leave_limit - 1, p3->get_hb_cnt_since_leave() );
    } else {
        // S3 accepts to leave, the answer is still in flight.
        CHK_TRUE( s1.fNet->delieverReqTo(s3_addr) );
    }
    CHK_EQ( last_idx, s1.raftServer->get_last_log_idx() );
    CHK_NULL( s1.fNet->getSrvToLeave(s1.raftServer.get()).get() );

    // The event arrives after S1 started to shut down: it must not remove S3.
    s1.raftServer->stop_server();
    if (by_heartbeat) {
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    } else {
        CHK_TRUE( s1.fNet->handleRespFrom(s3_addr) );
    }
    CHK_EQ( last_idx, s1.raftServer->get_last_log_idx() );
    CHK_NULL( s1.fNet->getSrvToLeave(s1.raftServer.get()).get() );
    CHK_NONNULL( s1.fNet->getPeer(s1.raftServer.get(), 3).get() );

    return 0;
}

int stale_joiner_response_after_role_change_test()
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Create enough committed log entries for adding S2 to require a
    // sync_log_request instead of immediately proposing the new config.
    for (size_t ii = 0; ii < 3; ++ii)
    {
        CHK_TRUE( append_one(s1, 1)->get_accepted() );
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    s1.raftServer->add_srv(*s2.getTestMgr()->get_srv_config());
    CHK_TRUE( s1.fNet->delieverReqTo(s2.myEndpoint) );
    CHK_TRUE( s1.fNet->handleRespFrom(s2.myEndpoint) );
    CHK_TRUE( s1.fNet->delieverReqTo(s2.myEndpoint) );
    CHK_EQ(1, s1.fNet->getNumPendingResps(s2.myEndpoint));

    // Abandon the S2 join while its sync_log_response is still pending, then
    // regain leadership and start adding S3.
    s1.fNet->forceBecomeFollower(s1.raftServer.get());
    s1.fNet->forceBecomeLeader(s1.raftServer.get());
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    ptr<raft_result> add_s3 =
        s1.raftServer->add_srv(*s3.getTestMgr()->get_srv_config());
    CHK_TRUE( add_s3->get_accepted() );
    ulong s3_next_log_idx =
        s1.fNet->getServerToJoinNextLogIdx(s1.raftServer.get());
    ulong s3_matched_idx =
        s1.fNet->getServerToJoinMatchedIdx(s1.raftServer.get());

    // The response retained S2's old peer object. It must be rejected instead
    // of applying S2's progress to the current S3 join.
    CHK_TRUE( s1.fNet->handleRespFrom(s2.myEndpoint) );
    CHK_EQ( s3_next_log_idx,
            s1.fNet->getServerToJoinNextLogIdx(s1.raftServer.get()) );
    CHK_EQ( s3_matched_idx,
            s1.fNet->getServerToJoinMatchedIdx(s1.raftServer.get()) );

    return 0;
}

int log_sync_pre_commits_entries_test()
{
    FakeCluster c(2);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    // `RaftPkg` defaults without snapshots, so only the log sync and
    // append_entries carry entries to S2. Each log sync pack has one entry.
    raft_params params;
    params.with_election_timeout_lower(0);
    params.with_election_timeout_upper(10000);
    params.with_hb_interval(5000);
    params.with_client_req_timeout(1000000);
    params.with_reserved_log_items(0);
    params.with_snapshot_enabled(0);
    params.with_log_sync_stopping_gap(1);
    params.with_log_sync_batch_size(1);
    CHK_Z( launch_servers( pkgs, &params ) );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    for (size_t ii = 0; ii < 3; ++ii)
    {
        CHK_TRUE( append_one(s1, 1)->get_accepted() );
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    s1.raftServer->add_srv(*s2.getTestMgr()->get_srv_config());
    CHK_TRUE( s1.fNet->delieverReqTo(s2.myEndpoint) );
    CHK_TRUE( s1.fNet->handleRespFrom(s2.myEndpoint) );

    // Each pack starts right after the previous one.
    std::vector< ptr<req_msg> > packs;
    for (size_t ii = 0; ii < 10; ++ii)
    {
        ptr<req_msg> sync_req = s1.fNet->getFirstPendingReq(s2.myEndpoint);
        if ( !sync_req ||
             sync_req->get_type() != msg_type::sync_log_request ) break;
        if (!packs.empty())
        {
            CHK_EQ( packs.back()->get_last_log_idx() + 1,
                    sync_req->get_last_log_idx() );
        }
        packs.push_back(sync_req);
        CHK_TRUE( s1.fNet->delieverReqTo(s2.myEndpoint) );
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
        CHK_TRUE( s1.fNet->handleRespFrom(s2.myEndpoint) );
    }
    CHK_GTEQ( packs.size(), 2 );

    // A late copy of the first pack, as the leader resends a request after
    // an RPC error. S2 has committed past its start, so it keeps its log.
    uint64_t s2_last_idx = s2.getTestMgr()->load_log_store()->next_slot() - 1;
    uint64_t s2_commit_idx = s2.raftServer->get_committed_log_idx();
    CHK_GT( s2_commit_idx, packs[0]->get_last_log_idx() + 1 );
    ptr<resp_msg> late_resp = s2.fNet->gotMsg(packs[0]);
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_TRUE( late_resp->get_accepted() );
    CHK_EQ( s2_commit_idx + 1, late_resp->get_next_idx() );
    CHK_EQ( s2_last_idx,
            s2.getTestMgr()->load_log_store()->next_slot() - 1 );
    CHK_EQ( s2_commit_idx, s2.raftServer->get_committed_log_idx() );

    // Finish the join.
    for (size_t ii = 0; ii < 20; ++ii)
    {
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
        if ( !s1.fNet->getNumPendingReqs(s2.myEndpoint) &&
             !s1.fNet->getNumPendingResps(s2.myEndpoint) ) break;
    }
    // Heartbeats carry the new configuration's commit to S2.
    for (size_t ii = 0; ii < 2; ++ii)
    {
        s1.fTimer->invoke(timer_task_type::heartbeat_timer);
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }
    CHK_NONNULL( s1.raftServer->get_config()->get_server(s2.myId).get() );
    CHK_FALSE( s2.raftServer->is_catching_up() );

    const std::list<uint64_t>& idxs = s2.getTestSm()->getPreCommitIdxs();
    std::string idxs_str;
    for (uint64_t idx: idxs) idxs_str += std::to_string(idx) + " ";
    _msg("S2 pre-commit indices: %s\n", idxs_str.c_str());

    // S2 committed only entries it had pre-committed, with the same payload.
    CHK_Z( s2.getTestSm()->getNumCommitsWithoutPreCommit() );
    // Every entry S2 committed was pre-committed, with the leader's payload.
    CHK_TRUE( s2.getTestSm()->isSame(*s1.getTestSm(), true) );
    // Nothing was pre-committed twice, and pre-commits came in log order.
    std::set<uint64_t> idxs_set(idxs.begin(), idxs.end());
    CHK_EQ( idxs.size(), idxs_set.size() );
    CHK_TRUE( std::is_sorted(idxs.begin(), idxs.end()) );

    return 0;
}

// S1 leads S1, S2 and S3, pre-commits `tail_len` entries that nobody else
// receives and is removed by S2, whose cluster then commits entries that
// replace that tail. S1 has committed up to `idx_before_div` and its log ends
// at `idx_after_div`.
static int rejoiner_with_replaced_tail(RaftPkg& s1,
                                       RaftPkg& s2,
                                       RaftPkg& s3,
                                       size_t log_sync_batch_size,
                                       size_t tail_len,
                                       raft_params& params,
                                       uint64_t& idx_before_div,
                                       uint64_t& idx_after_div,
                                       cb_func::func_type callback = cb_default)
{
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};
    const std::string& s1_addr = s1.myEndpoint;
    const std::string& s2_addr = s2.myEndpoint;
    const std::string& s3_addr = s3.myEndpoint;

    params.with_election_timeout_lower(0);
    params.with_election_timeout_upper(10000);
    params.with_hb_interval(5000);
    params.with_client_req_timeout(1000000);
    params.with_reserved_log_items(0);
    params.with_snapshot_enabled(0);
    params.with_log_sync_stopping_gap(1);
    params.with_log_sync_batch_size((int32)log_sync_batch_size);
    CHK_Z( launch_servers( pkgs, &params, false, callback ) );
    CHK_Z( make_group( pkgs ) );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    for (auto& entry: pkgs)
    {
        raft_params param = entry->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        entry->raftServer->update_params(param);
    }

    for (size_t ii = 0; ii < 3; ++ii)
    {
        CHK_TRUE( append_one(s1, 1)->get_accepted() );
    }
    for (size_t ii = 0; ii < 3; ++ii)
    {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    idx_before_div =
        s1.getTestMgr()->load_log_store()->next_slot() - 1;
    CHK_EQ( idx_before_div, s1.raftServer->get_committed_log_idx() );

    // S1 pre-commits a tail that nobody else receives.
    for (size_t ii = 0; ii < tail_len; ++ii)
    {
        ptr<buffer> msg = make_test_msg("more" + std::to_string(ii));
        s1.raftServer->append_entries( {msg} );
    }
    idx_after_div =
        s1.getTestMgr()->load_log_store()->next_slot() - 1;
    CHK_EQ( idx_before_div + tail_len, idx_after_div );
    CHK_EQ( idx_after_div, s1.getTestSm()->getPreCommitIdxs().back() );

    // S2 becomes the leader with S3's vote.
    s2.fTimer->invoke( timer_task_type::election_timer );
    s3.fTimer->invoke( timer_task_type::election_timer );
    for (size_t ii = 0; ii < 4; ++ii)
    {
        s2.fNet->execReqResp( s3_addr );
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_TRUE( s2.raftServer->is_leader() );
    s2.fNet->makeReqFailAll( s1_addr );
    s3.fNet->makeReqFailAll( s1_addr );
    s3.fNet->makeReqFailAll( s2_addr );

    // S2 removes S1, which does not respond.
    s2.raftServer->remove_srv( s1.myId );
    s2.fNet->execReqResp( s3_addr );
    s2.fNet->makeReqFailAll( s1_addr );
    for (size_t ii = 0; ii < 10; ++ii)
    {
        s2.fTimer->invoke( timer_task_type::heartbeat_timer );
        s2.fNet->execReqResp( s3_addr );
        s2.fNet->makeReqFailAll( s1_addr );
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    {
        std::vector< ptr<srv_config> > configs;
        s2.raftServer->get_srv_config_all(configs);
        CHK_EQ( 2, configs.size() );
    }

    // The cluster commits entries that replace S1's tail.
    const size_t MORE2 = tail_len + 2;
    for (size_t ii = 0; ii < MORE2; ++ii)
    {
        ptr<buffer> msg = make_test_msg("diverged" + std::to_string(ii));
        s2.raftServer->append_entries( {msg} );
    }
    for (size_t ii = 0; ii < 3; ++ii)
    {
        s2.fNet->execReqResp( s3_addr );
        s2.fNet->makeReqFailAll( s1_addr );
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_GT( s2.raftServer->get_committed_log_idx(), idx_after_div + 1 );

    // An established member refuses a join, so S1 waits for a leader without an
    // election timer.
    s1.fNet->disallowElectionTimer(s1.raftServer.get());
    return 0;
}

int log_sync_rolls_back_replaced_entries_test(size_t log_sync_batch_size)
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    raft_params params;
    uint64_t idx_before_div = 0;
    uint64_t idx_after_div = 0;
    const size_t MORE1 = 3;
    CHK_Z( rejoiner_with_replaced_tail( s1, s2, s3, log_sync_batch_size, MORE1,
                                        params, idx_before_div, idx_after_div ) );

    // S2 adds S1 back; the log sync starts inside S1's pre-committed tail.
    s2.raftServer->add_srv( *s1.getTestMgr()->get_srv_config() );
    CHK_TRUE( s2.fNet->delieverReqTo( s1_addr ) );
    CHK_TRUE( s2.fNet->handleRespFrom( s1_addr ) );

    ptr<req_msg> sync_req = s2.fNet->getFirstPendingReq( s1_addr );
    CHK_NONNULL( sync_req.get() );
    CHK_EQ( msg_type::sync_log_request, sync_req->get_type() );
    CHK_GTEQ( idx_after_div, sync_req->get_last_log_idx() + 1 );
    if (log_sync_batch_size < MORE1)
    {
        // The first pack is shorter than S1's tail from its start.
        buffer& pack = sync_req->log_entries()[0]->get_buf();
        pack.pos(0);
        uint64_t pack_len = pack.get_int();
        pack.pos(0);
        CHK_GT( idx_after_div - sync_req->get_last_log_idx(), pack_len );
    }
    CHK_TRUE( s2.fNet->delieverReqTo( s1_addr ) );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Finish the join.
    CHK_TRUE( s2.fNet->handleRespFrom( s1_addr ) );
    for (size_t ii = 0; ii < 20; ++ii)
    {
        s2.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
        if ( !s2.fNet->getNumPendingReqs(s1_addr) &&
             !s2.fNet->getNumPendingResps(s1_addr) ) break;
    }
    for (size_t ii = 0; ii < 2; ++ii)
    {
        s2.fTimer->invoke(timer_task_type::heartbeat_timer);
        s2.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }
    CHK_NONNULL( s2.raftServer->get_config()->get_server(s1.myId).get() );
    CHK_FALSE( s1.raftServer->is_catching_up() );

    const std::list<uint64_t>& r_idxs = s1.getTestSm()->getRollbackIdxs();
    const std::list<uint64_t>& p_idxs = s1.getTestSm()->getPreCommitIdxs();
    std::string r_str, p_str;
    for (uint64_t idx: r_idxs) r_str += std::to_string(idx) + " ";
    for (uint64_t idx: p_idxs) p_str += std::to_string(idx) + " ";
    _msg("S1 rollback indices: %s\n", r_str.c_str());
    _msg("S1 pre-commit indices: %s\n", p_str.c_str());

    // S1 committed and rolled back only entries it had pre-committed, with
    // the same payload, and pre-committed no index twice without a rollback.
    CHK_Z( s1.getTestSm()->getNumCommitsWithoutPreCommit() );
    CHK_Z( s1.getTestSm()->getNumRollbacksWithoutPreCommit() );
    CHK_Z( s1.getTestSm()->getNumRepeatedPreCommits() );
    // S1 pre-committed and committed what the cluster did.
    CHK_TRUE( s1.getTestSm()->isSame(*s2.getTestSm(), true) );
    // S1 rolled back its replaced tail, backwards.
    CHK_EQ( MORE1, r_idxs.size() );
    for (uint64_t idx: r_idxs)
    {
        CHK_EQ( idx_after_div--, idx );
    }
    CHK_EQ( idx_before_div, idx_after_div );

    return 0;
}

// Counts the `ServerJoinFailed` callbacks of S2.
static std::atomic<int> s2_log_sync_join_failed_count(0);

static cb_func::ReturnCode s2_log_sync_join_failed_cb(cb_func::Type type,
                                                      cb_func::Param* param)
{
    if (type == cb_func::Type::ServerJoinFailed && param && param->myId == 2) {
        ++s2_log_sync_join_failed_count;
    }
    return cb_default(type, param);
}

int log_sync_refusal_from_joiner_without_state_test()
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    raft_params params;
    uint64_t idx_before_div = 0;
    uint64_t idx_after_div = 0;
    const size_t MORE1 = 3;
    s2_log_sync_join_failed_count = 0;
    CHK_Z( rejoiner_with_replaced_tail( s1, s2, s3, 1, MORE1,
                                        params, idx_before_div, idx_after_div,
                                        s2_log_sync_join_failed_cb ) );

    // The join answer starts the sync at S1's commit index + 1, far enough
    // from S2's commit index to send a pack. A sync from the end of S1's tail
    // would be done.
    uint64_t commit2 = s2.raftServer->get_committed_log_idx();
    uint64_t start = idx_before_div + 1;
    uint64_t tail_next = idx_after_div + 1;
    int32 gap = (int32)(commit2 - tail_next + 1);
    CHK_GTEQ( commit2 - start, (uint64_t)gap );
    raft_params p2 = s2.raftServer->get_current_params();
    p2.log_sync_stop_gap_ = gap;
    s2.raftServer->update_params(p2);

    // S2 adds S1 back and sends the first pack.
    s2.raftServer->add_srv( *s1.getTestMgr()->get_srv_config() );
    CHK_TRUE( s2.fNet->delieverReqTo( s1_addr ) );
    CHK_TRUE( s2.fNet->handleRespFrom( s1_addr ) );
    ptr<req_msg> sync_req = s2.fNet->getFirstPendingReq( s1_addr );
    CHK_NONNULL( sync_req.get() );
    CHK_EQ( msg_type::sync_log_request, sync_req->get_type() );
    CHK_EQ( start, sync_req->get_last_log_idx() + 1 );
    uint64_t s2_last = s2.raftServer->get_last_log_idx();
    CHK_FALSE( s2.fNet->isConfigChanging( s2.raftServer.get() ) );

    // S1 loses the Raft state that the join saved, but keeps its log.
    s1.raftServer->shutdown();
    s1.getTestMgr()->save_state( srv_state() );
    raft_server::init_options opt(false, true, true);
    opt.raft_callback_ = cb_default;
    s1.restartServer( &params, opt );
    s1.fNet->listen( s1.raftServer );
    CHK_FALSE( s1.raftServer->is_catching_up() );
    ptr<log_store> s1_log = s1.getTestMgr()->load_log_store();
    CHK_EQ( tail_next, s1_log->next_slot() );
    CHK_NEQ( s2.getTestMgr()->load_log_store()->term_at(start),
             s1_log->term_at(start) );

    // S1 refuses the pack with the end of its tail.
    CHK_TRUE( s2.fNet->delieverReqTo( s1_addr ) );
    ptr<resp_msg> resp = s2.fNet->getFirstPendingResp( s1_addr );
    CHK_NONNULL( resp.get() );
    CHK_FALSE( resp->get_accepted() );
    CHK_EQ( tail_next, resp->get_next_idx() );
    CHK_TRUE( s2.fNet->handleRespFrom( s1_addr ) );

    // S2 ends the join at once, without taking the refusal as progress or
    // adding a config for S1.
    CHK_NULL( s2.fNet->getServerToJoin( s2.raftServer.get() ).get() );
    CHK_EQ( 1, s2_log_sync_join_failed_count.load() );
    CHK_FALSE( s2.fNet->isConfigChanging( s2.raftServer.get() ) );
    CHK_NULL( s2.fNet->getUncommittedConfig( s2.raftServer.get() ).get() );
    CHK_EQ( s2_last, s2.raftServer->get_last_log_idx() );
    CHK_EQ( 0, s2.fNet->getNumPendingReqs( s3_addr ) );
    CHK_EQ( 0, s2.fNet->getNumPendingReqs( s1_addr ) );

    // S2 adds S1 again at once, and the new join starts at S1's commit
    // index + 1.
    CHK_TRUE( s2.raftServer->add_srv( *s1.getTestMgr()->get_srv_config() )
                  ->get_accepted() );
    CHK_TRUE( s2.fNet->delieverReqTo( s1_addr ) );
    CHK_TRUE( s2.fNet->handleRespFrom( s1_addr ) );
    sync_req = s2.fNet->getFirstPendingReq( s1_addr );
    CHK_NONNULL( sync_req.get() );
    CHK_EQ( msg_type::sync_log_request, sync_req->get_type() );
    CHK_EQ( start, sync_req->get_last_log_idx() + 1 );

    // Finish the join.
    for (size_t ii = 0; ii < 20; ++ii)
    {
        s2.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
        if ( !s2.fNet->getNumPendingReqs(s1_addr) &&
             !s2.fNet->getNumPendingResps(s1_addr) ) break;
    }
    for (size_t ii = 0; ii < 2; ++ii)
    {
        s2.fTimer->invoke(timer_task_type::heartbeat_timer);
        s2.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }
    CHK_NONNULL( s2.raftServer->get_config()->get_server(s1.myId).get() );
    CHK_FALSE( s1.raftServer->is_catching_up() );
    CHK_EQ( 1, s2_log_sync_join_failed_count.load() );

    // S1 rolled back its replaced tail, backwards, and its state machine is
    // the same as S2's.
    const std::list<uint64_t>& r_idxs = s1.getTestSm()->getRollbackIdxs();
    CHK_EQ( MORE1, r_idxs.size() );
    uint64_t r_expected = idx_after_div;
    for (uint64_t idx: r_idxs)
    {
        CHK_EQ( r_expected--, idx );
    }
    CHK_EQ( idx_before_div, r_expected );
    CHK_Z( s1.getTestSm()->getNumCommitsWithoutPreCommit() );
    CHK_Z( s1.getTestSm()->getNumRollbacksWithoutPreCommit() );
    CHK_Z( s1.getTestSm()->getNumRepeatedPreCommits() );
    CHK_TRUE( s1.getTestSm()->isSame(*s2.getTestSm(), true) );

    return 0;
}

// With `lose_last_ack`, the accepted response to the last snapshot object
// is lost, so the join heartbeat sends that object again and S1 answers with
// the marker of a snapshot that it has committed.
int log_sync_after_snapshot_rolls_back_kept_tail_test(bool lose_last_ack)
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";
    // S2 is the leader.
    std::vector<RaftPkg*> pkgs = {&s2, &s1, &s3};

    // Snapshots are created only by `create_snapshot` below.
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
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    for (auto& entry: pkgs)
    {
        raft_params param = entry->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        entry->raftServer->update_params(param);
    }

    for (size_t ii = 0; ii < 3; ++ii)
    {
        CHK_TRUE( append_one(s2, 1)->get_accepted() );
    }
    for (size_t ii = 0; ii < 3; ++ii)
    {
        s2.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    s2.fTimer->invoke( timer_task_type::heartbeat_timer );
    s2.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    uint64_t idx_before_tail =
        s2.getTestMgr()->load_log_store()->next_slot() - 1;
    CHK_EQ( idx_before_tail, s1.raftServer->get_committed_log_idx() );

    // The entries up to the snapshot reach S3 only.
    CHK_TRUE( s2.fNet->makePeerBusy(s2.raftServer.get(), s1.myId) );
    const size_t NUM_SNP = 2;
    std::vector< ptr<buffer> > snp_msgs;
    for (size_t ii = 0; ii < NUM_SNP; ++ii)
    {
        ptr<buffer> msg = make_test_msg("snp" + std::to_string(ii));
        snp_msgs.push_back(msg);
    }
    s2.raftServer->append_entries( snp_msgs );

    // S1 receives them with the entries after them, while S2 has not
    // committed any of them, so S1 pre-commits a tail of S2's term.
    const size_t NUM_TAIL = 3;
    for (size_t ii = 0; ii < NUM_TAIL; ++ii)
    {
        ptr<buffer> msg = make_test_msg("tail" + std::to_string(ii));
        s2.raftServer->append_entries( {msg} );
    }
    s2.fNet->setPeerFree(s2.raftServer.get(), s1.myId);
    s2.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_TRUE( s2.fNet->delieverReqTo( s1_addr ) );
    uint64_t idx_after_tail =
        s1.getTestMgr()->load_log_store()->next_slot() - 1;
    CHK_EQ( idx_before_tail + NUM_SNP + NUM_TAIL, idx_after_tail );
    CHK_EQ( idx_before_tail, s1.raftServer->get_committed_log_idx() );

    // S2 commits the entries that S3 has, and its snapshot ends there. S1
    // has the same entry at the snapshot index, so the install keeps S1's
    // tail above it.
    CHK_TRUE( s2.fNet->delieverReqTo( s3_addr ) );
    CHK_TRUE( s2.fNet->handleRespFrom( s3_addr ) );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    uint64_t snp_idx = s2.raftServer->create_snapshot();
    CHK_EQ( idx_before_tail + NUM_SNP, snp_idx );
    CHK_EQ( snp_idx + 1, s2.getTestMgr()->load_log_store()->start_index() );
    CHK_TRUE( s2.fNet->handleRespFrom( s1_addr ) );
    s2.fNet->makeReqFailAll( s1_addr );

    // S2 removes S1, which does not respond.
    s2.raftServer->remove_srv( s1.myId );
    s2.fNet->execReqResp( s3_addr );
    s2.fNet->makeReqFailAll( s1_addr );
    for (size_t ii = 0; ii < 10; ++ii)
    {
        s2.fTimer->invoke( timer_task_type::heartbeat_timer );
        s2.fNet->execReqResp( s3_addr );
        s2.fNet->makeReqFailAll( s1_addr );
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    {
        std::vector< ptr<srv_config> > configs;
        s2.raftServer->get_srv_config_all(configs);
        CHK_EQ( 2, configs.size() );
    }

    // The cluster commits more entries.
    const size_t MORE = 3;
    for (size_t ii = 0; ii < MORE; ++ii)
    {
        ptr<buffer> msg = make_test_msg("more" + std::to_string(ii));
        s2.raftServer->append_entries( {msg} );
    }
    for (size_t ii = 0; ii < 3; ++ii)
    {
        s2.fNet->execReqResp( s3_addr );
        s2.fNet->makeReqFailAll( s1_addr );
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    uint64_t last_idx = s2.getTestMgr()->load_log_store()->next_slot() - 1;
    CHK_GT( last_idx, idx_after_tail );
    CHK_EQ( last_idx, s2.raftServer->get_committed_log_idx() );

    // An established member refuses a join, so S1 waits for a leader without an
    // election timer.
    s1.fNet->disallowElectionTimer(s1.raftServer.get());

    // S2 adds S1 back. S1's next index is compacted on S2, so S1 receives
    // the snapshot first.
    size_t s1_calls_before_join =
        s1.getTestSm()->getPreCommitsAndRollbacks().size();
    s2.raftServer->add_srv( *s1.getTestMgr()->get_srv_config() );
    CHK_TRUE( s2.fNet->delieverReqTo( s1_addr ) );
    CHK_TRUE( s2.fNet->handleRespFrom( s1_addr ) );

    ptr<req_msg> req = s2.fNet->getFirstPendingReq( s1_addr );
    CHK_NONNULL( req.get() );
    CHK_EQ( msg_type::install_snapshot_request, req->get_type() );
    auto is_last_object = [](ptr<req_msg>& r) {
        return snapshot_sync_req::deserialize
                   ( r->log_entries()[0]->get_buf() )->is_done();
    };
    bool last_ack_lost = false;
    for (size_t ii = 0; ii < 50; ++ii)
    {
        if (lose_last_ack && is_last_object(req)) {
            // S1 installs the snapshot and keeps its tail, but S2 gets an
            // RPC error instead of the accepted response.
            ptr<resp_msg> done_resp = s1.fNet->gotMsg( req );
            CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
            CHK_NONNULL( done_resp.get() );
            CHK_TRUE( done_resp->get_accepted() );
            CHK_EQ( snp_idx, s1.raftServer->get_last_snapshot_idx() );
            CHK_EQ( snp_idx, s1.raftServer->get_committed_log_idx() );
            CHK_EQ( idx_after_tail,
                    s1.getTestMgr()->load_log_store()->next_slot() - 1 );
            CHK_TRUE( s2.fNet->makeReqFail( s1_addr ) );
            CHK_Z( s2.fNet->getNumPendingReqs( s1_addr ) );

            // The join heartbeat sends the last object again, and S1
            // declines it with the marker and the end of its kept tail.
            s2.fTimer->invoke( timer_task_type::heartbeat_timer );
            req = s2.fNet->getFirstPendingReq( s1_addr );
            CHK_NONNULL( req.get() );
            CHK_EQ( msg_type::install_snapshot_request, req->get_type() );
            CHK_TRUE( is_last_object(req) );
            CHK_TRUE( s2.fNet->delieverReqTo( s1_addr ) );
            CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
            ptr<resp_msg> marker = s2.fNet->getFirstPendingResp( s1_addr );
            CHK_NONNULL( marker.get() );
            CHK_FALSE( marker->get_accepted() );
            CHK_NONNULL( marker->get_ctx().get() );
            CHK_EQ( 1, marker->get_ctx()->size() );
            CHK_EQ( idx_after_tail + 1, marker->get_next_idx() );
            last_ack_lost = true;
        } else {
            CHK_TRUE( s2.fNet->delieverReqTo( s1_addr ) );
            CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
        }
        CHK_TRUE( s2.fNet->handleRespFrom( s1_addr ) );
        req = s2.fNet->getFirstPendingReq( s1_addr );
        CHK_NONNULL( req.get() );
        if (req->get_type() != msg_type::install_snapshot_request) break;
    }
    CHK_EQ( lose_last_ack, last_ack_lost );

    // S1 kept the part of its tail above the snapshot, and the log sync
    // starts right after the snapshot.
    CHK_EQ( snp_idx, s1.raftServer->get_last_snapshot_idx() );
    CHK_EQ( idx_after_tail,
            s1.getTestMgr()->load_log_store()->next_slot() - 1 );
    CHK_EQ( msg_type::sync_log_request, req->get_type() );
    CHK_EQ( snp_idx, req->get_last_log_idx() );
    CHK_TRUE( s2.fNet->delieverReqTo( s1_addr ) );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Finish the join.
    CHK_TRUE( s2.fNet->handleRespFrom( s1_addr ) );
    for (size_t ii = 0; ii < 20; ++ii)
    {
        s2.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
        if ( !s2.fNet->getNumPendingReqs(s1_addr) &&
             !s2.fNet->getNumPendingResps(s1_addr) ) break;
    }
    for (size_t ii = 0; ii < 2; ++ii)
    {
        s2.fTimer->invoke(timer_task_type::heartbeat_timer);
        s2.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }
    CHK_NONNULL( s2.raftServer->get_config()->get_server(s1.myId).get() );
    CHK_FALSE( s1.raftServer->is_catching_up() );

    const std::list<std::pair<bool, uint64_t>>& calls =
        s1.getTestSm()->getPreCommitsAndRollbacks();
    std::list<std::pair<bool, uint64_t>> join_calls
        ( std::next(calls.begin(), s1_calls_before_join), calls.end() );
    std::string calls_str;
    for (auto& call: join_calls)
    {
        calls_str += call.first ? "p" : "r";
        calls_str += std::to_string(call.second) + " ";
    }
    _msg("S1 pre-commits (p) and rollbacks (r) in the join: %s\n",
         calls_str.c_str());

    // S1 committed and rolled back only entries it had pre-committed, with
    // the same payload, and pre-committed no index twice without a rollback.
    CHK_Z( s1.getTestSm()->getNumCommitsWithoutPreCommit() );
    CHK_Z( s1.getTestSm()->getNumRollbacksWithoutPreCommit() );
    CHK_Z( s1.getTestSm()->getNumRepeatedPreCommits() );
    // S1 rolled back its tail above the snapshot from the top down, then
    // pre-committed the cluster's entries, except the config that removed it.
    ptr<log_store> s2_log = s2.getTestMgr()->load_log_store();
    std::list<std::pair<bool, uint64_t>> expected_calls;
    for (uint64_t idx = idx_after_tail; idx > snp_idx; --idx)
    {
        expected_calls.emplace_back(false, idx);
    }
    for (uint64_t idx = snp_idx + 1; idx <= last_idx; ++idx)
    {
        if (s2_log->entry_at(idx)->get_val_type() != log_val_type::app_log) {
            continue;
        }
        expected_calls.emplace_back(true, idx);
    }
    CHK_TRUE( expected_calls == join_calls );
    // `TestSm::apply_snapshot` keeps S1's pre-commits below the snapshot, so
    // compare the commits only.
    CHK_TRUE( s1.getTestSm()->isSame(*s2.getTestSm()) );

    return 0;
}

// Makes S1 decline one snapshot object.
static std::atomic<bool> s1_declines_snapshot(false);

static cb_func::ReturnCode s1_decline_snapshot_cb(cb_func::Type type,
                                                  cb_func::Param* param)
{
    if ( type == cb_func::Type::SaveSnapshot && param && param->myId == 1 &&
         s1_declines_snapshot.exchange(false) ) {
        return cb_func::ReturnCode::ReturnNull;
    }
    return cb_default(type, param);
}

int declined_join_snapshot_test(size_t sync_done_at_tail)
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    raft_params params;
    uint64_t idx_before_div = 0;
    uint64_t idx_after_div = 0;
    const size_t MORE1 = 3;
    s1_declines_snapshot = false;
    CHK_Z( rejoiner_with_replaced_tail( s1, s2, s3, 1000, MORE1,
                                        params, idx_before_div, idx_after_div,
                                        s1_decline_snapshot_cb ) );

    // S2's log starts at the end of S1's tail: the join answer, S1's commit
    // index + 1, needs the snapshot, the end of S1's tail does not.
    uint64_t commit2 = s2.raftServer->get_committed_log_idx();
    uint64_t start = idx_before_div + 1;
    uint64_t tail_next = idx_after_div + 1;
    raft_params p2 = s2.raftServer->get_current_params();
    p2.reserved_log_items_ = (int32)(commit2 - idx_after_div);
    if (sync_done_at_tail) {
        // A sync from the end of S1's tail would be done.
        p2.log_sync_stop_gap_ = (int32)(commit2 - tail_next + 1);
    }
    s2.raftServer->update_params(p2);
    uint64_t snp_idx = s2.raftServer->create_snapshot();
    CHK_EQ( commit2, snp_idx );
    CHK_EQ( tail_next, s2.getTestMgr()->load_log_store()->start_index() );
    CHK_GTEQ( commit2 - start, (uint64_t)p2.log_sync_stop_gap_ );

    // S2 adds S1 back and sends the snapshot.
    s2.raftServer->add_srv( *s1.getTestMgr()->get_srv_config() );
    CHK_TRUE( s2.fNet->delieverReqTo( s1_addr ) );
    CHK_TRUE( s2.fNet->handleRespFrom( s1_addr ) );
    ptr<req_msg> req = s2.fNet->getFirstPendingReq( s1_addr );
    CHK_NONNULL( req.get() );
    CHK_EQ( msg_type::install_snapshot_request, req->get_type() );
    ulong next_before =
        s2.fNet->getServerToJoinNextLogIdx( s2.raftServer.get() );
    uint64_t s2_last = s2.raftServer->get_last_log_idx();

    // S1 declines the snapshot, with the end of its tail.
    s1_declines_snapshot = true;
    CHK_TRUE( s2.fNet->delieverReqTo( s1_addr ) );
    CHK_FALSE( s1_declines_snapshot.load() );
    ptr<resp_msg> resp = s2.fNet->getFirstPendingResp( s1_addr );
    CHK_NONNULL( resp.get() );
    CHK_FALSE( resp->get_accepted() );
    CHK_EQ( tail_next, resp->get_next_idx() );
    CHK_NULL( resp->get_ctx().get() );
    size_t num_hb_tasks =
        s2.fTimer->getNumPendingTasks( timer_task_type::heartbeat_timer );
    CHK_TRUE( s2.fNet->handleRespFrom( s1_addr ) );

    // S2 neither adds S1 nor takes the decline as S1's progress, and the
    // heartbeat task of the join, already armed, sends the snapshot again
    // from the start.
    CHK_EQ( num_hb_tasks,
            s2.fTimer->getNumPendingTasks( timer_task_type::heartbeat_timer ) );
    CHK_FALSE( s2.fNet->isConfigChanging( s2.raftServer.get() ) );
    CHK_NULL( s2.fNet->getUncommittedConfig( s2.raftServer.get() ).get() );
    CHK_EQ( s2_last, s2.raftServer->get_last_log_idx() );
    CHK_EQ( next_before,
            s2.fNet->getServerToJoinNextLogIdx( s2.raftServer.get() ) );
    CHK_Z( s2.fNet->getNumPendingReqs( s1_addr ) );
    CHK_FALSE( s2.fNet->hasServerToJoinSnapshotSyncCtx( s2.raftServer.get() ) );
    s2.fTimer->invoke( timer_task_type::heartbeat_timer );
    req = s2.fNet->getFirstPendingReq( s1_addr );
    CHK_NONNULL( req.get() );
    CHK_EQ( msg_type::install_snapshot_request, req->get_type() );
    CHK_Z( snapshot_sync_req::deserialize
               ( req->log_entries()[0]->get_buf() )->get_offset() );
    CHK_TRUE( s2.fNet->hasServerToJoinSnapshotSyncCtx( s2.raftServer.get() ) );

    // Finish the join.
    for (size_t ii = 0; ii < 50; ++ii)
    {
        s2.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
        if ( !s2.fNet->getNumPendingReqs(s1_addr) &&
             !s2.fNet->getNumPendingResps(s1_addr) ) break;
    }
    for (size_t ii = 0; ii < 2; ++ii)
    {
        s2.fTimer->invoke(timer_task_type::heartbeat_timer);
        s2.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }
    CHK_NONNULL( s2.raftServer->get_config()->get_server(s1.myId).get() );
    CHK_FALSE( s1.raftServer->is_catching_up() );
    CHK_EQ( snp_idx, s1.raftServer->get_last_snapshot_idx() );
    CHK_EQ( s2.raftServer->get_committed_log_idx(),
            s1.raftServer->get_committed_log_idx() );
    // `TestSm::apply_snapshot` keeps S1's pre-commits below the snapshot, so
    // compare the commits only.
    CHK_TRUE( s1.getTestSm()->isSame(*s2.getTestSm()) );

    return 0;
}

int log_sync_pack_past_commit_test()
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    raft_params params;
    uint64_t idx_before_div = 0;
    uint64_t idx_after_div = 0;
    const size_t MORE1 = 3;
    CHK_Z( rejoiner_with_replaced_tail( s1, s2, s3, 1000, MORE1,
                                        params, idx_before_div, idx_after_div ) );
    uint64_t start = idx_before_div + 1;
    uint64_t tail_next = idx_after_div + 1;

    // S2 adds S1 back; the log sync starts at S1's commit index + 1.
    s2.raftServer->add_srv( *s1.getTestMgr()->get_srv_config() );
    CHK_TRUE( s2.fNet->delieverReqTo( s1_addr ) );
    CHK_TRUE( s2.fNet->handleRespFrom( s1_addr ) );
    CHK_TRUE( s1.raftServer->is_catching_up() );
    ptr<req_msg> sync_req = s2.fNet->getFirstPendingReq( s1_addr );
    CHK_NONNULL( sync_req.get() );
    CHK_EQ( msg_type::sync_log_request, sync_req->get_type() );
    CHK_EQ( start, sync_req->get_last_log_idx() + 1 );

    // A pack from the end of S1's tail, as an older leader sends it.
    uint64_t commit2 = s2.raftServer->get_committed_log_idx();
    CHK_GT( commit2, tail_next );
    ptr<req_msg> late = cs_new<req_msg>( s2.raftServer->get_term(),
                                         msg_type::sync_log_request,
                                         s2.myId,
                                         s1.myId,
                                         0,
                                         idx_after_div,
                                         commit2 );
    late->log_entries().push_back
        ( cs_new<log_entry>
          ( s2.raftServer->get_term(),
            s2.getTestMgr()->load_log_store()->pack
                ( tail_next, (int32)(commit2 - idx_after_div) ),
            log_val_type::log_pack ) );
    size_t s1_calls = s1.getTestSm()->getPreCommitsAndRollbacks().size();
    ptr<resp_msg> late_resp = s1.fNet->gotMsg( late );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // S1 applies nothing and asks for its commit index + 1.
    CHK_NONNULL( late_resp.get() );
    CHK_TRUE( late_resp->get_accepted() );
    CHK_EQ( start, late_resp->get_next_idx() );
    CHK_EQ( idx_before_div, s1.raftServer->get_committed_log_idx() );
    CHK_EQ( tail_next, s1.getTestMgr()->load_log_store()->next_slot() );
    CHK_EQ( s1_calls, s1.getTestSm()->getPreCommitsAndRollbacks().size() );

    // Finish the join with S2's pack.
    for (size_t ii = 0; ii < 20; ++ii)
    {
        s2.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
        if ( !s2.fNet->getNumPendingReqs(s1_addr) &&
             !s2.fNet->getNumPendingResps(s1_addr) ) break;
    }
    for (size_t ii = 0; ii < 2; ++ii)
    {
        s2.fTimer->invoke(timer_task_type::heartbeat_timer);
        s2.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }
    CHK_NONNULL( s2.raftServer->get_config()->get_server(s1.myId).get() );
    CHK_FALSE( s1.raftServer->is_catching_up() );

    // S1 rolled back its replaced tail, backwards, and pre-committed and
    // committed what the cluster did.
    const std::list<uint64_t>& r_idxs = s1.getTestSm()->getRollbackIdxs();
    CHK_EQ( MORE1, r_idxs.size() );
    uint64_t r_expected = idx_after_div;
    for (uint64_t idx: r_idxs)
    {
        CHK_EQ( r_expected--, idx );
    }
    CHK_EQ( idx_before_div, r_expected );
    CHK_Z( s1.getTestSm()->getNumCommitsWithoutPreCommit() );
    CHK_Z( s1.getTestSm()->getNumRollbacksWithoutPreCommit() );
    CHK_Z( s1.getTestSm()->getNumRepeatedPreCommits() );
    CHK_TRUE( s1.getTestSm()->isSame(*s2.getTestSm(), true) );

    return 0;
}

// mode 0: a batch size of 0, mode 1: a negative batch size,
// mode 2: a negative stop gap.
int log_sync_never_sends_empty_pack_test(int mode)
{
    bool negative_stop_gap = (mode == 2);
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    raft_params params;
    uint64_t idx_before_div = 0;
    uint64_t idx_after_div = 0;
    const size_t MORE1 = 3;
    CHK_Z( rejoiner_with_replaced_tail( s1, s2, s3,
                                        negative_stop_gap ? 1000 : 0, MORE1,
                                        params, idx_before_div, idx_after_div ) );
    uint64_t start = idx_before_div + 1;
    uint64_t commit2 = s2.raftServer->get_committed_log_idx();
    CHK_GT( commit2, start );

    if (mode)
    {
        raft_params p2 = s2.raftServer->get_current_params();
        if (negative_stop_gap)
        {
            p2.log_sync_stop_gap_ = -1;
        }
        else
        {
            p2.log_sync_batch_size_ = -1;
        }
        s2.raftServer->update_params(p2);
    }

    // S2 adds S1 back; the log sync starts at S1's commit index + 1.
    s2.raftServer->add_srv( *s1.getTestMgr()->get_srv_config() );
    CHK_TRUE( s2.fNet->delieverReqTo( s1_addr ) );
    CHK_TRUE( s2.fNet->handleRespFrom( s1_addr ) );
    CHK_TRUE( s1.raftServer->is_catching_up() );
    ptr<req_msg> sync_req = s2.fNet->getFirstPendingReq( s1_addr );
    CHK_NONNULL( sync_req.get() );
    CHK_EQ( msg_type::sync_log_request, sync_req->get_type() );
    CHK_EQ( start, sync_req->get_last_log_idx() + 1 );

    // Every pack S2 sends to S1 carries at least one log.
    size_t num_packs = 0;
    for (size_t ii = 0; ii < 50; ++ii)
    {
        ptr<req_msg> req = s2.fNet->getFirstPendingReq( s1_addr );
        if ( req && req->get_type() == msg_type::sync_log_request )
        {
            buffer& pack = req->log_entries()[0]->get_buf();
            pack.pos(0);
            int32 pack_len = pack.get_int();
            pack.pos(0);
            CHK_GT( pack_len, 0 );
            if (!negative_stop_gap)
            {
                // A batch size that is not positive sends one log per pack.
                CHK_EQ( 1, pack_len );
            }
            ++num_packs;
        }
        s2.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
        if ( !s2.fNet->getNumPendingReqs(s1_addr) &&
             !s2.fNet->getNumPendingResps(s1_addr) ) break;
    }
    for (size_t ii = 0; ii < 2; ++ii)
    {
        s2.fTimer->invoke(timer_task_type::heartbeat_timer);
        s2.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }

    // A batch size that is not positive sends one pack per log, from `start`
    // to `commit2 - 1`; a negative stop gap sends one pack, then the gap of 0
    // ends the sync.
    CHK_EQ( negative_stop_gap ? 1 : commit2 - start, num_packs );
    CHK_NONNULL( s2.raftServer->get_config()->get_server(s1.myId).get() );
    CHK_FALSE( s1.raftServer->is_catching_up() );

    // S1 rolled back its replaced tail, backwards, and pre-committed and
    // committed what the cluster did.
    const std::list<uint64_t>& r_idxs = s1.getTestSm()->getRollbackIdxs();
    CHK_EQ( MORE1, r_idxs.size() );
    uint64_t r_expected = idx_after_div;
    for (uint64_t idx: r_idxs)
    {
        CHK_EQ( r_expected--, idx );
    }
    CHK_EQ( idx_before_div, r_expected );
    CHK_Z( s1.getTestSm()->getNumCommitsWithoutPreCommit() );
    CHK_Z( s1.getTestSm()->getNumRollbacksWithoutPreCommit() );
    CHK_Z( s1.getTestSm()->getNumRepeatedPreCommits() );
    CHK_TRUE( s1.getTestSm()->isSame(*s2.getTestSm(), true) );

    return 0;
}

int completed_join_response_cannot_affect_later_join_test()
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers(pkgs) );

    // Retain the temporary peer object used to add S2. Committing the
    // membership change replaces it with a different peer in `peers_`.
    s1.raftServer->add_srv(*s2.getTestMgr()->get_srv_config());
    ptr<peer> completed_joiner =
        s1.fNet->getServerToJoin(s1.raftServer.get());
    CHK_NONNULL(completed_joiner.get());

    // Join request/response, configuration commit, then notify S2.
    for (size_t ii = 0; ii < 3; ++ii)
    {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_TRUE(completed_joiner->is_abandoned());

    // Start adding S3. It is now the only peer that an extended log-sync
    // response is allowed to update.
    ptr<raft_result> add_s3 =
        s1.raftServer->add_srv(*s3.getTestMgr()->get_srv_config());
    CHK_TRUE(add_s3->get_accepted());
    ulong s3_next_log_idx =
        s1.fNet->getServerToJoinNextLogIdx(s1.raftServer.get());
    ulong s3_matched_idx =
        s1.fNet->getServerToJoinMatchedIdx(s1.raftServer.get());

    // Model a delayed sync response from the completed S2 join. The peer
    // object is detached, but its RPC generation may still be current.
    ptr<resp_msg> delayed_resp = cs_new<resp_msg>(
        s1.raftServer->get_term(),
        msg_type::sync_log_response,
        s2.myId,
        s1.myId,
        s3_next_log_idx + 1);
    delayed_resp->accept(s3_next_log_idx + 1);
    delayed_resp->set_peer(completed_joiner);
    s1.fNet->handleExtendedResp(s1.raftServer.get(), delayed_resp);

    CHK_EQ(s3_next_log_idx,
           s1.fNet->getServerToJoinNextLogIdx(s1.raftServer.get()));
    CHK_EQ(s3_matched_idx,
           s1.fNet->getServerToJoinMatchedIdx(s1.raftServer.get()));

    return 0;
}

// Only the server being added gets join, log sync and its snapshot requests,
// so a log sync reply from a member is not a reply of the join: it must not
// move the joiner's indexes.
int join_reply_from_member_is_ignored_test()
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*> pkgs = {&s1, &s2};

    CHK_Z( launch_servers({&s1, &s2, &s3}) );
    CHK_Z( make_group(pkgs) );

    CHK_TRUE( s1.raftServer->add_srv(*s3.getTestMgr()->get_srv_config())
                  ->get_accepted() );
    ptr<peer> joiner = s1.fNet->getServerToJoin(s1.raftServer.get());
    CHK_NONNULL( joiner.get() );
    ulong next_idx = joiner->get_next_log_idx();
    ulong matched_idx = joiner->get_matched_idx();

    // A log sync reply from S2, on S2's current peer object.
    ulong forged_next_idx = s1.raftServer->get_last_log_idx() + 1;
    ptr<resp_msg> sync_resp = cs_new<resp_msg>( s1.raftServer->get_term(),
                                                msg_type::sync_log_response,
                                                s2.myId,
                                                s1.myId,
                                                forged_next_idx );
    sync_resp->accept( forged_next_idx );
    sync_resp->set_peer( s1.fNet->getPeer(s1.raftServer.get(), s2.myId) );
    s1.fNet->handleExtendedResp(s1.raftServer.get(), sync_resp);

    CHK_EQ( joiner, s1.fNet->getServerToJoin(s1.raftServer.get()) );
    CHK_EQ( next_idx, joiner->get_next_log_idx() );
    CHK_EQ( matched_idx, joiner->get_matched_idx() );
    CHK_NULL( s1.raftServer->get_config()->get_server(s3.myId).get() );

    return 0;
}

int join_at_other_server_endpoint_test()
{
    FakeCluster c({1, 3});
    RaftPkg& s1 = c[1];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::atomic<int> join_failed(0);
    auto join_failed_cb = [&](cb_func::Type type, cb_func::Param* param) {
        if ( type == cb_func::Type::ServerJoinFailed &&
             param->myId == s1.myId &&
             param->peerId == 2 ) {
            ++join_failed;
        }
        return cb_default(type, param);
    };

    // Each server leads its own cluster. S1 has the higher term, so no
    // term check refuses its join.
    auto init_cb = [&](RaftPkg* pp) {
        if (pp == &s1) {
            pp->getTestMgr()->save_state(srv_state(5, -1, true, false, false));
        }
    };
    CHK_Z( launch_servers( pkgs, nullptr, false, join_failed_cb, init_cb ) );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_TRUE( s3.raftServer->is_leader() );
    ulong s1_term = s1.raftServer->get_term();
    ulong s3_term = s3.raftServer->get_term();
    CHK_GT( s1_term, s3_term );
    ulong s1_last_idx = s1.raftServer->get_last_log_idx();

    // S1 adds server 2 at S3's endpoint. S3 refuses the join, which is
    // addressed to server 2, and stays in its own cluster.
    srv_config s2_conf(2, s3.myEndpoint);
    CHK_TRUE( s1.raftServer->add_srv(s2_conf)->get_accepted() );
    CHK_TRUE( s1.fNet->delieverReqTo(s3.myEndpoint) );
    CHK_TRUE( s3.raftServer->is_leader() );
    CHK_EQ( s3.myId, s3.raftServer->get_leader() );
    CHK_EQ( s3_term, s3.raftServer->get_term() );
    CHK_EQ( s3_term, s3.getTestMgr()->read_state()->get_term() );
    CHK_FALSE( s3.raftServer->is_catching_up() );
    CHK_NONNULL( s3.raftServer->get_config()->get_server(s3.myId).get() );
    CHK_NONNULL( s3.getTestMgr()->load_config()->get_server(s3.myId).get() );
    ptr<resp_msg> refusal = s1.fNet->getFirstPendingResp(s3.myEndpoint);
    CHK_NONNULL( refusal.get() );
    CHK_FALSE( refusal->get_accepted() );
    CHK_EQ( msg_type::join_cluster_response, refusal->get_type() );

    // S1 gets an acceptance from S3 instead, as a server without that check
    // sends, for a joiner that has all of S1's log. S1 drops it, appends no
    // configuration and ends the join.
    ptr<resp_msg> acceptance = cs_new<resp_msg>( refusal->get_term(),
                                                 msg_type::join_cluster_response,
                                                 s3.myId,
                                                 s1.myId );
    acceptance->accept( s1_last_idx + 1 );
    CHK_TRUE( s1.fNet->replaceLastPendingResp(s3.myEndpoint, acceptance) );
    CHK_TRUE( s1.fNet->handleRespFrom(s3.myEndpoint) );
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_EQ( s1_term, s1.raftServer->get_term() );
    CHK_EQ( s1_last_idx, s1.raftServer->get_last_log_idx() );
    CHK_NULL( s1.raftServer->get_config()->get_server(2).get() );
    CHK_NULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    CHK_EQ( 1, join_failed.load() );
    CHK_EQ( 0, s1.fNet->getNumPendingReqs(s3.myEndpoint) );

    // A new join of server 2 is admitted. A log-sync reply from S3 on the
    // joiner's peer, injected as S1 sends no log-sync request here, ends it
    // the same way and does not move the joiner's indexes.
    CHK_TRUE( s1.raftServer->add_srv(s2_conf)->get_accepted() );
    ptr<peer> joiner = s1.fNet->getServerToJoin(s1.raftServer.get());
    CHK_NONNULL( joiner.get() );
    ulong next_idx = joiner->get_next_log_idx();
    ulong matched_idx = joiner->get_matched_idx();
    ulong forged_next_idx = s1_last_idx + 1;
    CHK_GT( forged_next_idx, 1 );
    ptr<resp_msg> sync_resp = cs_new<resp_msg>( refusal->get_term(),
                                                msg_type::sync_log_response,
                                                s3.myId,
                                                s1.myId,
                                                forged_next_idx );
    sync_resp->accept( forged_next_idx );
    sync_resp->set_peer(joiner);
    s1.fNet->handleExtendedResp(s1.raftServer.get(), sync_resp);
    CHK_EQ( s1_last_idx, s1.raftServer->get_last_log_idx() );
    CHK_NULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    CHK_EQ( 2, join_failed.load() );
    CHK_EQ( next_idx, joiner->get_next_log_idx() );
    CHK_EQ( matched_idx, joiner->get_matched_idx() );

    c.shutdown();

    return 0;
}

int vote_from_other_server_at_member_endpoint_test()
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    // S1 and S2 list server 4 at S3's endpoint. S3 runs with ID 3 in a
    // configuration of its own and has an empty log.
    auto member = [](int32 id, const std::string& endpoint) {
        return cs_new<srv_config>( id, 1, endpoint,
                                   "server " + std::to_string(id), false, 50 );
    };
    auto init_cb = [&](RaftPkg* pp) {
        if (pp == &s3) return;
        ptr<cluster_config> conf = cs_new<cluster_config>();
        conf->get_servers().push_back(member(s1.myId, s1.myEndpoint));
        conf->get_servers().push_back(member(s2.myId, s2.myEndpoint));
        conf->get_servers().push_back(member(4, s3.myEndpoint));
        pp->getTestMgr()->save_config(*conf);
    };
    // No election timer fires until S1's below.
    raft_server::init_options opt(false, true, true);
    opt.raft_callback_ = cb_default;
    for (RaftPkg* pp: {&s3, &s2, &s1}) {
        pp->initServer(nullptr, opt, init_cb);
        pp->fNet->listen(pp->raftServer);
    }

    // S3 refuses S1's pre-vote for server 4. A server that does not check
    // the destination grants it, and S1 does not count that grant.
    s1.fTimer->invoke( timer_task_type::election_timer );
    ulong term = s1.raftServer->get_term();
    CHK_EQ( term, s3.raftServer->get_term() );
    CHK_TRUE( s1.fNet->delieverReqTo(s3.myEndpoint) );
    ptr<resp_msg> pre_vote = s1.fNet->getFirstPendingResp(s3.myEndpoint);
    CHK_NONNULL( pre_vote.get() );
    CHK_EQ( msg_type::pre_vote_response, pre_vote->get_type() );
    CHK_FALSE( pre_vote->get_accepted() );
    pre_vote->accept( pre_vote->get_next_idx() );
    CHK_TRUE( s1.fNet->handleRespFrom(s3.myEndpoint) );
    CHK_EQ( term, s1.raftServer->get_term() );
    CHK_EQ( 0, s1.fNet->getNumPendingReqs(s3.myEndpoint) );

    // S3 is elected in its own configuration, in the term of S1's vote.
    s3.fTimer->invoke( timer_task_type::election_timer );
    CHK_TRUE( s3.raftServer->is_leader() );
    CHK_EQ( term + 1, s3.raftServer->get_term() );

    // S1 closed its connection to server 4. With S2's pre-vote, S1 starts
    // the vote on a new one.
    CHK_TRUE( s1.fNet->forceRecreatePeerRpc(s1.raftServer.get(), 4) );
    CHK_TRUE( s1.fNet->delieverReqTo(s2.myEndpoint) );
    CHK_TRUE( s1.fNet->handleRespFrom(s2.myEndpoint) );
    CHK_EQ( term + 1, s1.raftServer->get_term() );

    // S3 refuses S1's vote. Granted, it would be two of three with S1's
    // own, and S1 does not count it.
    CHK_TRUE( s1.fNet->delieverReqTo(s3.myEndpoint) );
    ptr<resp_msg> vote = s1.fNet->getFirstPendingResp(s3.myEndpoint);
    CHK_NONNULL( vote.get() );
    CHK_EQ( msg_type::request_vote_response, vote->get_type() );
    CHK_FALSE( vote->get_accepted() );
    CHK_EQ( term + 1, vote->get_term() );
    CHK_EQ( s3.myId, s3.getTestMgr()->read_state()->get_voted_for() );
    vote->accept( vote->get_next_idx() );
    CHK_TRUE( s1.fNet->handleRespFrom(s3.myEndpoint) );
    CHK_FALSE( s1.raftServer->is_leader() );
    CHK_EQ( -1, s1.raftServer->get_leader() );

    // S2's vote elects S1.
    CHK_TRUE( s1.fNet->delieverReqTo(s2.myEndpoint) );
    CHK_TRUE( s1.fNet->handleRespFrom(s2.myEndpoint) );
    CHK_TRUE( s1.raftServer->is_leader() );
    ulong s1_term = s1.raftServer->get_term();

    // S3 is elected again, in a higher term. It refuses S1's append, and S1
    // does not take its term.
    s3.fNet->forceBecomeFollower( s3.raftServer.get() );
    s3.fTimer->invoke( timer_task_type::election_timer );
    CHK_TRUE( s3.raftServer->is_leader() );
    CHK_GT( s3.raftServer->get_term(), s1_term );
    CHK_TRUE( s1.fNet->delieverReqTo(s3.myEndpoint) );
    ptr<resp_msg> refusal = s1.fNet->getFirstPendingResp(s3.myEndpoint);
    CHK_NONNULL( refusal.get() );
    CHK_EQ( msg_type::append_entries_response, refusal->get_type() );
    CHK_FALSE( refusal->get_accepted() );
    CHK_GT( refusal->get_term(), s1_term );
    CHK_TRUE( s1.fNet->handleRespFrom(s3.myEndpoint) );
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_EQ( s1_term, s1.raftServer->get_term() );
    CHK_EQ( s1_term, s1.getTestMgr()->read_state()->get_term() );

    c.shutdown();

    return 0;
}

int leave_and_log_sync_to_other_server_test()
{
    FakeCluster c({1, 4});
    RaftPkg& s1 = c[1];
    RaftPkg& s4 = c[4];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    // S1 has the higher term, so S4 accepts its join and catches up.
    auto init_cb = [&](RaftPkg* pp) {
        if (pp == &s1) {
            pp->getTestMgr()->save_state(srv_state(5, -1, true, false, false));
        }
    };
    CHK_Z( launch_servers( pkgs, nullptr, false, cb_default, init_cb ) );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_TRUE( s1.raftServer->is_leader() );
    for (size_t ii = 0; ii < 2; ++ii) {
        CHK_TRUE( append_one(s1, 8)->get_accepted() );
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    ulong term = s1.raftServer->get_term();
    CHK_TRUE( s1.raftServer->add_srv( *(s4.getTestMgr()->get_srv_config()) )
                ->get_accepted() );
    CHK_TRUE( s1.fNet->delieverReqTo(s4.myEndpoint) );
    CHK_TRUE( s4.raftServer->is_catching_up() );
    CHK_EQ( term, s4.raftServer->get_term() );

    ulong last_idx = s4.raftServer->get_last_log_idx();
    ptr<log_store> s1_log = s1.getTestMgr()->load_log_store();
    CHK_GT( s1_log->next_slot(), last_idx + 1 );
    auto sync_req = [&](int32 dst) {
        ptr<req_msg> req = cs_new<req_msg>( term,
                                            msg_type::sync_log_request,
                                            s1.myId,
                                            dst,
                                            0,
                                            last_idx,
                                            s1.raftServer->get_committed_log_idx() );
        req->log_entries().push_back(
            cs_new<log_entry>( term,
                               s1_log->pack( last_idx + 1,
                                             s1_log->next_slot() - last_idx - 1 ),
                               log_val_type::log_pack ) );
        return req;
    };
    auto leave_req = [&](int32 dst) {
        return cs_new<req_msg>( term,
                                msg_type::leave_cluster_request,
                                s1.myId,
                                dst,
                                0,
                                s1.raftServer->get_last_log_idx(),
                                s1.raftServer->get_committed_log_idx() );
    };

    // S4 refuses a log sync and a leave request for server 5.
    ptr<req_msg> req = sync_req(5);
    ptr<resp_msg> resp = s4.fNet->gotMsg(req);
    CHK_NONNULL( resp.get() );
    CHK_FALSE( resp->get_accepted() );
    CHK_EQ( msg_type::sync_log_response, resp->get_type() );
    CHK_EQ( last_idx, s4.raftServer->get_last_log_idx() );

    req = leave_req(5);
    resp = s4.fNet->gotMsg(req);
    CHK_NONNULL( resp.get() );
    CHK_FALSE( resp->get_accepted() );
    CHK_EQ( msg_type::leave_cluster_response, resp->get_type() );
    CHK_Z( s4.fNet->getStepsToDown(s4.raftServer.get()) );

    // The same requests for server 4 act.
    req = sync_req(s4.myId);
    resp = s4.fNet->gotMsg(req);
    CHK_NONNULL( resp.get() );
    CHK_TRUE( resp->get_accepted() );
    CHK_GT( s4.raftServer->get_last_log_idx(), last_idx );

    req = leave_req(s4.myId);
    resp = s4.fNet->gotMsg(req);
    CHK_NONNULL( resp.get() );
    CHK_TRUE( resp->get_accepted() );
    CHK_EQ( 2, s4.fNet->getStepsToDown(s4.raftServer.get()) );

    c.shutdown();

    return 0;
}

int request_to_other_server_test()
{
    FakeCluster c(2);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::atomic<int> own_appends(0);
    auto callback = [&](cb_func::Type type, cb_func::Param* param) {
        if (type == cb_func::ReceivedMisbehavingMessage) {
            req_msg* req = static_cast<req_msg*>(param->ctx);
            if (req->get_src() == param->myId) own_appends++;
        }
        return cb_default(type, param);
    };
    CHK_Z( launch_servers(pkgs, nullptr, false, callback) );
    CHK_Z( make_group(pkgs) );

    // S2 refuses each request for server 3 in a higher term, and keeps its
    // term.
    ulong term = s2.raftServer->get_term();
    ulong next_slot = s2.raftServer->get_last_log_idx() + 1;
    std::vector< std::pair<msg_type, msg_type> > types = {
        { msg_type::request_vote_request,
          msg_type::request_vote_response },
        { msg_type::append_entries_request,
          msg_type::append_entries_response },
        { msg_type::sync_log_request,
          msg_type::sync_log_response },
        { msg_type::join_cluster_request,
          msg_type::join_cluster_response },
        { msg_type::leave_cluster_request,
          msg_type::leave_cluster_response },
        { msg_type::install_snapshot_request,
          msg_type::install_snapshot_response },
        { msg_type::ping_request,
          msg_type::ping_response },
        { msg_type::pre_vote_request,
          msg_type::pre_vote_response },
        { msg_type::priority_change_request,
          msg_type::priority_change_response },
        { msg_type::reconnect_request,
          msg_type::reconnect_response },
        { msg_type::custom_notification_request,
          msg_type::custom_notification_response },
        { msg_type::priority_change_request_v2,
          msg_type::priority_change_response },
    };
    for (auto& entry: types) {
        TestSuite::setInfo( "type %s",
                            msg_type_to_string(entry.first).c_str() );
        ptr<req_msg> req = cs_new<req_msg>( term + 1,
                                            entry.first,
                                            s1.myId,
                                            3,
                                            term,
                                            next_slot - 1,
                                            s2.raftServer->get_committed_log_idx() );
        ptr<resp_msg> resp = s2.fNet->gotMsg(req);
        CHK_NONNULL( resp.get() );
        CHK_EQ( entry.second, resp->get_type() );
        CHK_FALSE( resp->get_accepted() );
        CHK_EQ( term, resp->get_term() );
        CHK_EQ( next_slot, resp->get_next_idx() );
        CHK_EQ( term, s2.raftServer->get_term() );
    }
    TestSuite::clearInfo();

    // An append from S1 itself, for server 3, goes on to the misbehaving
    // message callback.
    ptr<req_msg> own_append =
        cs_new<req_msg>( s1.raftServer->get_term(),
                         msg_type::append_entries_request,
                         s1.myId,
                         3,
                         s1.raftServer->get_term(),
                         s1.raftServer->get_last_log_idx(),
                         s1.raftServer->get_committed_log_idx() );
    CHK_NULL( s1.fNet->gotMsg(own_append).get() );
    CHK_EQ( 1, own_appends.load() );

    c.shutdown();

    return 0;
}

int leave_refused_by_other_server_test()
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*> pkgs = {&s1, &s2};

    // As in the vote test, S1 and S2 list server 4 at S3's endpoint.
    auto member = [](int32 id, const std::string& endpoint) {
        return cs_new<srv_config>( id, 1, endpoint,
                                   "server " + std::to_string(id), false, 50 );
    };
    auto init_cb = [&](RaftPkg* pp) {
        if (pp == &s3) return;
        ptr<cluster_config> conf = cs_new<cluster_config>();
        conf->get_servers().push_back(member(s1.myId, s1.myEndpoint));
        conf->get_servers().push_back(member(s2.myId, s2.myEndpoint));
        conf->get_servers().push_back(member(4, s3.myEndpoint));
        pp->getTestMgr()->save_config(*conf);
    };
    raft_server::init_options opt(false, true, true);
    opt.raft_callback_ = cb_default;
    for (RaftPkg* pp: {&s3, &s2, &s1}) {
        pp->initServer(nullptr, opt, init_cb);
        pp->fNet->listen(pp->raftServer);
    }

    // S2 elects S1, and S1 commits its first config.
    s1.fTimer->invoke( timer_task_type::election_timer );
    for (size_t ii = 0; ii < 10; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_FALSE( s1.fNet->isConfigChanging(s1.raftServer.get()) );
    ulong term = s1.raftServer->get_term();

    // S1 closed its connection to server 4 after S3's last answer. On a new
    // one, S3 refuses the leave request for server 4.
    CHK_TRUE( s1.fNet->forceRecreatePeerRpc(s1.raftServer.get(), 4) );
    CHK_TRUE( s1.raftServer->remove_srv(4)->get_accepted() );
    ptr<req_msg> leave = s1.fNet->getFirstPendingReq(s3.myEndpoint);
    CHK_NONNULL( leave.get() );
    CHK_EQ( msg_type::leave_cluster_request, leave->get_type() );
    uint64_t client_id = s1.fNet->findClient(s3.myEndpoint)->get_id();
    CHK_TRUE( s1.fNet->delieverReqTo(s3.myEndpoint) );
    ptr<resp_msg> refusal = s1.fNet->getFirstPendingResp(s3.myEndpoint);
    CHK_NONNULL( refusal.get() );
    CHK_EQ( msg_type::leave_cluster_response, refusal->get_type() );
    CHK_FALSE( refusal->get_accepted() );
    CHK_EQ( s3.myId, refusal->get_src() );
    CHK_TRUE( s1.fNet->handleRespFrom(s3.myEndpoint) );

    // The next heartbeat opens a new connection to S3's endpoint.
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_NEQ( client_id, s1.fNet->findClient(s3.myEndpoint)->get_id() );

    // The leave ends in the force remove: S1 and S2 commit a configuration
    // without server 4.
    for (int ii = 0; ii < raft_server::get_raft_limits().leave_limit_ * 2; ++ii) {
        s1.fNet->execReqResp();
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    }
    for (size_t ii = 0; ii < 10; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_NULL( s1.raftServer->get_config()->get_server(4).get() );
    CHK_NULL( s2.raftServer->get_config()->get_server(4).get() );
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_EQ( term, s1.raftServer->get_term() );

    c.shutdown();

    return 0;
}

int new_joiner_elected_before_sm_catches_up_keeps_itself_in_config_test()
{
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];

    removed_servers.clear();

    std::vector<RaftPkg*> pkgs_12 = {&s1, &s2};
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs_12 ) );
    CHK_Z( make_group( pkgs_12 ) );

    // Start S3 without firing its election timer, so that it joins with an
    // empty log and the leader syncs it from index 1.
    raft_server::init_options opt(false, true, true);
    opt.raft_callback_ = cb_default;
    s3.initServer(nullptr, opt);
    s3.fNet->listen(s3.raftServer);

    for (auto& pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.auto_forwarding_ = true;
        pp->raftServer->update_params(param);
    }

    // S3's state machine stays behind until the end of the test.
    s3.raftServer->pause_state_machine_execution();

    ulong join_conf_idx = s1.raftServer->get_config()->get_log_idx();

    s1.raftServer->add_srv( *(s3.getTestMgr()->get_srv_config()) );
    // Join, log sync, and the config that adds S3.
    for (size_t ii = 0; ii < 3; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs_12, COMMIT_TIMEOUT_SEC) );
    // Replicate the rest of the log to S3.
    for (size_t ii = 0; ii < 2; ++ii) {
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs_12, COMMIT_TIMEOUT_SEC) );
    }

    // S3 holds the whole log, including the config that adds it, but has
    // applied none of it. Its current config is still the join config, which
    // is newer than an unapplied config entry in its log.
    CHK_EQ( 3, s1.raftServer->get_config()->get_servers().size() );
    CHK_EQ( 3, s2.raftServer->get_config()->get_servers().size() );
    ulong add_conf_idx = s1.raftServer->get_config()->get_log_idx();
    ptr<log_store> s3_log = s3.getTestMgr()->load_log_store();
    CHK_EQ( add_conf_idx, s3.raftServer->get_last_log_idx() );
    CHK_TRUE( s3_log->is_conf(add_conf_idx) );
    {
        ptr<cluster_config> add_conf =
            cluster_config::deserialize( s3_log->entry_at(add_conf_idx)->get_buf() );
        CHK_NONNULL( add_conf->get_server(s3.myId).get() );
    }
    CHK_EQ( join_conf_idx, s3.raftServer->get_config()->get_log_idx() );
    CHK_NULL( s3.raftServer->get_config()->get_server(s3.myId).get() );
    bool older_conf_unapplied = false;
    for (ulong ii = s3.raftServer->get_committed_log_idx() + 1;
         ii < join_conf_idx; ++ii) {
        if (s3_log->is_conf(ii)) {
            older_conf_unapplied = true;
        }
    }
    CHK_TRUE( older_conf_unapplied );

    // Transfer the leadership to S3 while its state machine is behind.
    ulong last_idx_before_election = s3.raftServer->get_last_log_idx();
    s1.raftServer->yield_leadership(false, s3.myId);
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    s3.fNet->execReqResp();
    CHK_TRUE( s3.raftServer->is_leader() );

    // The config that S3 appends as the new leader must contain S3.
    ulong leader_conf_idx = s3.raftServer->get_last_log_idx();
    CHK_EQ( last_idx_before_election + 1, leader_conf_idx );
    CHK_TRUE( s3_log->is_conf(leader_conf_idx) );
    {
        ptr<cluster_config> leader_conf =
            cluster_config::deserialize( s3_log->entry_at(leader_conf_idx)->get_buf() );
        CHK_EQ( 3, leader_conf->get_servers().size() );
        CHK_NONNULL( leader_conf->get_server(s1.myId).get() );
        CHK_NONNULL( leader_conf->get_server(s2.myId).get() );
        CHK_NONNULL( leader_conf->get_server(s3.myId).get() );
    }
    ptr<cluster_config> s3_uncommitted =
        s3.fNet->getUncommittedConfig(s3.raftServer.get());
    CHK_NONNULL( s3_uncommitted.get() );
    CHK_EQ( leader_conf_idx, s3_uncommitted->get_log_idx() );

    // A priority change that S3 handles before its state machine applies that
    // config must be based on it as well. S1 forwards it to S3.
    s3.fTimer->invoke( timer_task_type::heartbeat_timer );
    s3.fNet->execReqResp();
    CHK_TRUE( s1.raftServer->is_leader_alive() );
    CHK_SM( s3.raftServer->get_committed_log_idx(), leader_conf_idx );
    // Returns false only because the forwarded request has no result yet
    // (`RESULT_NOT_EXIST_YET`) in async mode.
    CHK_FALSE( s1.raftServer->set_priority_v2(s1.myId, 5) );
    s1.fNet->execReqResp();
    // Replicate and commit the new config.
    s3.fNet->execReqResp();
    s3.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs_12, COMMIT_TIMEOUT_SEC) );
    s3.fTimer->invoke( timer_task_type::heartbeat_timer );
    s3.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs_12, COMMIT_TIMEOUT_SEC) );
    for (RaftPkg* pp: pkgs_12) {
        ptr<cluster_config> conf = pp->raftServer->get_config();
        CHK_EQ( 5, conf->get_server(s1.myId)->get_priority() );
        CHK_EQ( 3, conf->get_servers().size() );
        CHK_NONNULL( conf->get_server(s3.myId).get() );
    }

    // Let S3's state machine catch up.
    s3.raftServer->resume_state_machine_execution();
    for (size_t ii = 0; ii < 2; ++ii) {
        s3.fTimer->invoke( timer_task_type::heartbeat_timer );
        s3.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    CHK_TRUE( s3.raftServer->is_leader() );
    for (RaftPkg* pp: pkgs) {
        ptr<cluster_config> conf = pp->raftServer->get_config();
        CHK_EQ( 3, conf->get_servers().size() );
        CHK_NONNULL( conf->get_server(s3.myId).get() );
        CHK_EQ( 5, conf->get_server(s1.myId)->get_priority() );
    }
    for (int removed_id: removed_servers) {
        CHK_NEQ( s3.myId, removed_id );
    }
    // Applying the config that adds S3 ends its catch-up, although S3 is the
    // leader by then.
    CHK_FALSE( s3.raftServer->is_catching_up() );
    CHK_FALSE( s3.getTestMgr()->read_state()->is_catching_up() );

    return 0;
}

int new_leader_with_unapplied_configs_keeps_installed_config_test()
{
    FakeCluster c(4);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    RaftPkg& s4 = c[4];
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};
    std::vector<RaftPkg*> pkgs_13 = {&s1, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // S4 is only a target for `add_srv`.
    s4.initServer();
    s4.fNet->listen(s4.raftServer);

    // Two config entries that S2 stores but does not apply.
    s2.raftServer->pause_state_machine_execution();
    for (int prio: {60, 70}) {
        CHK_EQ( raft_server::PrioritySetResult::SET,
                s1.raftServer->set_priority(s3.myId, prio) );
        s1.fNet->execReqResp();
        s1.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(pkgs_13, COMMIT_TIMEOUT_SEC) );
    }
    ptr<log_store> s2_log = s2.getTestMgr()->load_log_store();
    ulong conf_idx = s1.raftServer->get_config()->get_log_idx();
    CHK_EQ( conf_idx, s2.raftServer->get_last_log_idx() );
    CHK_TRUE( s2_log->is_conf(conf_idx) );
    size_t unapplied_confs = 0;
    for (ulong ii = s2.raftServer->get_committed_log_idx() + 1;
         ii <= conf_idx; ++ii) {
        if (s2_log->is_conf(ii)) {
            ++unapplied_confs;
        }
    }
    CHK_EQ( 2, unapplied_confs );

    // Restart S2 with the config of the last entry installed at that entry's
    // index, but with the other `async_replication` flag, as ClickHouse Keeper
    // does on startup.
    ptr<cluster_config> installed =
        cluster_config::deserialize( s2_log->entry_at(conf_idx)->get_buf() );
    CHK_FALSE( installed->is_async_replication() );
    installed->set_async_replication(true);
    s2.raftServer->shutdown();
    s2.getTestMgr()->save_config(*installed);
    raft_server::init_options opt(false, true, true);
    opt.raft_callback_ = cb_default;
    s2.restartServer(nullptr, opt);
    s2.fNet->listen(s2.raftServer);
    s2.raftServer->pause_state_machine_execution();
    CHK_EQ( conf_idx, s2.raftServer->get_config()->get_log_idx() );
    CHK_SM( s2.raftServer->get_committed_log_idx(), conf_idx );

    // Transfer the leadership to S2 while its state machine is behind.
    ulong last_idx_before_election = s2.raftServer->get_last_log_idx();
    s1.raftServer->yield_leadership(false, s2.myId);
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    s2.fNet->execReqResp();
    CHK_TRUE( s2.raftServer->is_leader() );

    // The config that S2 appends as the new leader is the installed one.
    ulong leader_conf_idx = s2.raftServer->get_last_log_idx();
    CHK_EQ( last_idx_before_election + 1, leader_conf_idx );
    CHK_TRUE( s2_log->is_conf(leader_conf_idx) );
    {
        ptr<cluster_config> leader_conf =
            cluster_config::deserialize( s2_log->entry_at(leader_conf_idx)->get_buf() );
        CHK_TRUE( leader_conf->is_async_replication() );
        CHK_EQ( 70, leader_conf->get_server(s3.myId)->get_priority() );
    }

    // S2 applies the older config entries while its own one is not replicated
    // yet. A membership change must still wait for that one.
    s2.raftServer->resume_state_machine_execution();
    CHK_Z( wait_for_sm_exec({&s2}, COMMIT_TIMEOUT_SEC) );
    CHK_GTEQ( s2.raftServer->get_committed_log_idx(), conf_idx );
    CHK_SM( s2.raftServer->get_committed_log_idx(), leader_conf_idx );
    CHK_TRUE( s2.fNet->isConfigChanging(s2.raftServer.get()) );
    ptr<raft_result> ret =
        s2.raftServer->add_srv( *(s4.getTestMgr()->get_srv_config()) );
    CHK_EQ( cmd_result_code::CONFIG_CHANGING, ret->get_result_code() );

    // Once that config commits, the next config change can go on.
    s2.fTimer->invoke( timer_task_type::heartbeat_timer );
    s2.fNet->execReqResp();
    s2.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_GTEQ( s2.raftServer->get_committed_log_idx(), leader_conf_idx );
    CHK_FALSE( s2.fNet->isConfigChanging(s2.raftServer.get()) );
    CHK_NULL( s2.fNet->getUncommittedConfig(s2.raftServer.get()).get() );
    for (RaftPkg* pp: pkgs) {
        CHK_TRUE( pp->raftServer->get_config()->is_async_replication() );
    }

    return 0;
}

int multiple_config_change_test() {
    FakeCluster c(4);
    RaftPkg& s1 = c[1];
    RaftPkg& s3 = c[3];
    RaftPkg& s4 = c[4];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";
    std::string s4_addr = "S4";

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Remove two nodes without waiting commit.
    s1.raftServer->remove_srv( s3.getTestMgr()->get_srv_config()->get_id() );

    // Cannot remove multiple servers at once, should return error.
    ptr<raft_result> ret =
        s1.raftServer->remove_srv( s4.getTestMgr()->get_srv_config()->get_id() );
    CHK_GT(0, ret->get_result_code());

    // Priority change is OK.
    CHK_EQ(
        raft_server::PrioritySetResult::SET,
        s1.raftServer->set_priority(s4.getTestMgr()->get_srv_config()->get_id(), 10));

    // Leave req/resp.
    s1.fNet->execReqResp();
    // Leave done, notify to peers.
    s1.fNet->execReqResp();
    // Probably one more.
    s1.fNet->execReqResp();
    // Notify new commit.
    s1.fNet->execReqResp();
    // Wait for bg commit for configuration change.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // S3 should be removed.
    for (RaftPkg* pp: pkgs) {
        if (pp->getTestMgr()->get_srv_config()->get_id() == 3) continue;

        std::vector< ptr< srv_config > > configs_out;
        pp->raftServer->get_srv_config_all(configs_out);

        // Only S1, S2, and S4 should exist.
        CHK_EQ(3, configs_out.size());
        for (auto& entry: configs_out) {
            ptr<srv_config>& s_conf = entry;
            CHK_TRUE( s_conf->get_id() == 1 ||
                      s_conf->get_id() == 2 ||
                      s_conf->get_id() == 4 );
        }

        // S4's priority should be 10.
        ptr<cluster_config> c_conf = pp->raftServer->get_config();
        ptr<srv_config> s4_conf = c_conf->get_server(4);
        CHK_EQ(10, s4_conf->get_priority());
    }

    return 0;
}

int check_priorities(const std::vector<RaftPkg*>& pkgs,
                     const std::vector<int>& priorities) {
    for (auto& entry: pkgs)
        for (size_t ii=1; ii<=pkgs.size(); ++ii)
            CHK_EQ( priorities[ii - 1],
                    entry->raftServer->get_srv_config(ii)->get_priority() );
    return 0;
}

int priority_broadcast_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Set the priority of S2 to 100.
    CHK_EQ( raft_server::PrioritySetResult::SET, s1.raftServer->set_priority(2, 100) );
    // Send priority change reqs.
    s1.fNet->execReqResp();
    // Send reqs again for commit.
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Set the priority of S3 to 50.
    CHK_EQ( raft_server::PrioritySetResult::SET, s1.raftServer->set_priority(3, 50) );
    // Send priority change reqs.
    s1.fNet->execReqResp();
    // Send reqs again for commit.
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Trigger election timer of S2.
    s2.dbgLog(" --- invoke election timer of S2 ---");
    s2.fTimer->invoke( timer_task_type::election_timer );
    // Send pre-vote requests, and probably rejected by S1 and S3.
    s2.fNet->execReqResp();

    // Trigger election timer of S3.
    s3.dbgLog(" --- invoke election timer of S3 ---");
    // It will not initiate vote due to priority.
    s3.fTimer->invoke( timer_task_type::election_timer );

    // Trigger election timer of S3 again.
    s3.dbgLog(" --- invoke election timer of S3 ---");
    // Now it will initiate vote by help of priority decay.
    s3.fTimer->invoke( timer_task_type::election_timer );

    // Send pre-vote requests, it will be rejected by S1, accepted by S2.
    // As a part of resp handling, it will initiate vote request.
    s3.fNet->execReqResp();
    // Send vote requests, S2 will deny due to priority.
    s3.fNet->execReqResp();

    // S1 should be still leader.
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_FALSE( s2.raftServer->is_leader() );
    CHK_FALSE( s3.raftServer->is_leader() );

    CHK_TRUE( s1.raftServer->is_leader_alive() );
    CHK_FALSE( s2.raftServer->is_leader_alive() );
    CHK_FALSE( s3.raftServer->is_leader_alive() );

    // Follower to leader broadcast
    CHK_EQ( raft_server::PrioritySetResult::BROADCAST,
            s2.raftServer->set_priority(1, 101) );
    s2.fNet->execReqResp();
    CHK_Z( check_priorities(pkgs, {101, 100, 50}) );

    // Follower to follower broadcast
    CHK_EQ( raft_server::PrioritySetResult::BROADCAST,
            s3.raftServer->set_priority(2, 102) );
    s3.fNet->execReqResp();
    CHK_Z( check_priorities(pkgs, {101, 102, 50}) );

    // Follower to self broadcast
    CHK_EQ( raft_server::PrioritySetResult::BROADCAST,
            s3.raftServer->set_priority(3, 103) );
    s3.fNet->execReqResp();
    CHK_Z( check_priorities(pkgs, {101, 102, 103}) );

    return 0;
}

int priority_v2_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.auto_forwarding_ = true;
        pp->raftServer->update_params(param);
    }

    CHK_Z( check_priorities(pkgs, {50, 50, 50}) );

    // Set the priority of S2 to 100.
    CHK_TRUE( s1.raftServer->set_priority_v2(2, 100) );
    // Send priority change reqs.
    s1.fNet->execReqResp();
    // Send reqs again for commit.
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_Z( check_priorities(pkgs, {50, 100, 50}) );

    // Set the priority of S3 to 50.
    CHK_TRUE( s1.raftServer->set_priority_v2(3, 42) );
    // Send priority change reqs.
    s1.fNet->execReqResp();
    // Send reqs again for commit.
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_Z( check_priorities(pkgs, {50, 100, 42}) );

    // Send HeartBeat to force is_leader_alive on all peers
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    s1.fNet->execReqResp();

    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_FALSE( s2.raftServer->is_leader() );
    CHK_FALSE( s3.raftServer->is_leader() );
    CHK_TRUE( s1.raftServer->is_leader_alive() );
    CHK_TRUE( s2.raftServer->is_leader_alive() );
    CHK_TRUE( s3.raftServer->is_leader_alive() );

    // Follower to leader broadcast
    CHK_FALSE( s2.raftServer->set_priority_v2(1, 101) );
    // Forward set priority change request
    s2.fNet->execReqResp();
    // Send priority change reqs.
    s1.fNet->execReqResp();
    // Send reqs again for commit.
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_Z( check_priorities(pkgs, {101, 100, 42}) );

    // Follower to self broadcast
    CHK_FALSE( s3.raftServer->set_priority_v2(3, 103) );
    // Forward set priority change request
    s3.fNet->execReqResp();
    // Send priority change reqs.
    s1.fNet->execReqResp();
    // Send reqs again for commit.
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_Z( check_priorities(pkgs, {101, 100, 103}) );

    return 0;
}

int priority_change_after_losing_leadership_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );
    CHK_TRUE( s1.raftServer->is_leader() );

    // A vote request of a higher term makes S1 a follower that does not know
    // the next leader yet.
    uint64_t term = s1.raftServer->get_term();
    uint64_t last_idx = s1.raftServer->get_last_log_idx();
    ptr<req_msg> vote_req = cs_new<req_msg>
                            ( term + 1, msg_type::request_vote_request, 2, 1,
                              s1.raftServer->get_last_log_term(), last_idx,
                              s1.raftServer->get_committed_log_idx() );
    bool accepted = true;
    CHK_Z( deliver_by_hand(s2, s1, vote_req, &accepted) );
    CHK_EQ( term + 1, s1.raftServer->get_term() );
    CHK_FALSE( s1.raftServer->is_leader() );

    CHK_FALSE( s1.raftServer->set_priority_v2(2, 10) );
    CHK_EQ( last_idx, s1.raftServer->get_last_log_idx() );

    CHK_NEQ( raft_server::PrioritySetResult::SET,
             s1.raftServer->set_priority(2, 10) );
    CHK_EQ( last_idx, s1.raftServer->get_last_log_idx() );

    // A priority change forwarded by S3.
    ptr<req_msg> prio_req = cs_new<req_msg>
                            ( term, msg_type::priority_change_request_v2, 3, 1,
                              (ulong)0, (ulong)0, (ulong)0 );
    ptr<buffer> buf = buffer::alloc(sz_int * 2);
    buffer_serializer ss(buf);
    ss.put_i32(2);
    ss.put_i32(10);
    prio_req->log_entries().push_back
        ( cs_new<log_entry>(term, buf, log_val_type::custom) );
    accepted = true;
    CHK_Z( deliver_by_hand(s3, s1, prio_req, &accepted) );
    CHK_FALSE( accepted );
    CHK_EQ( last_idx, s1.raftServer->get_last_log_idx() );

    return 0;
}

int auto_forwarding_to_leader_missing_from_config_test() {
    FakeCluster c(4);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    RaftPkg& s4 = c[4];
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};
    std::vector<RaftPkg*> all_pkgs = {&s1, &s2, &s3, &s4};

    // No snapshots: S3 can learn about S4 only from the log.
    raft_params custom_params;
    custom_params.election_timeout_lower_bound_ = 0;
    custom_params.election_timeout_upper_bound_ = 1000;
    custom_params.heart_beat_interval_ = 500;
    CHK_Z( launch_servers( pkgs, &custom_params ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.auto_forwarding_ = true;
        pp->raftServer->update_params(param);
    }

    // S3 misses some logs.
    s3.fNet->goesOffline();
    for (size_t ii = 0; ii < 5; ++ii) {
        ptr<raft_result> ret = append_one(s1, 8);
        CHK_TRUE( ret->get_accepted() );
    }
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Add S4 while S3 is offline.
    CHK_Z( launch_servers( {&s4}, &custom_params ) );
    s1.raftServer->add_srv( *(s4.getTestMgr()->get_srv_config()) );
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(all_pkgs, COMMIT_TIMEOUT_SEC) );

    {
        raft_params param = s4.raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.auto_forwarding_ = true;
        // One entry per request, so S3 follows S4 before it gets the config adding S4.
        param.max_append_size_ = 1;
        s4.raftServer->update_params(param);
    }
    CHK_EQ( 4, s1.raftServer->get_config()->get_servers().size() );
    CHK_EQ( 4, s4.raftServer->get_config()->get_servers().size() );
    CHK_EQ( 3, s3.raftServer->get_config()->get_servers().size() );

    // S4 becomes the leader.
    s1.raftServer->yield_leadership(false, s4.myId);
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    s4.fNet->execReqResp();
    CHK_TRUE( s4.raftServer->is_leader() );
    s4.fNet->execReqResp();
    s4.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(all_pkgs, COMMIT_TIMEOUT_SEC) );

    // Nothing from the old leader can reach S3 later.
    CHK_Z( s1.fNet->getNumPendingReqs("S3") );
    CHK_Z( s2.fNet->getNumPendingReqs("S3") );
    CHK_Z( s4.fNet->getNumPendingReqs("S3") );

    // S3 follows S4 before it commits the config that adds S4.
    s3.fNet->goesOnline();
    for (size_t ii = 0; ii < 20 && s3.raftServer->get_leader() != 4; ++ii) {
        s4.fTimer->invoke( timer_task_type::heartbeat_timer );
        s4.fNet->execReqResp();
    }
    CHK_EQ( 4, s3.raftServer->get_leader() );
    CHK_NULL( s3.raftServer->get_srv_config(4).get() );

    ptr<raft_result> ret = append_one(s3, 8);
    CHK_FALSE( ret->get_accepted() );
    CHK_EQ( cmd_result_code::NOT_LEADER, ret->get_result_code() );
    CHK_NULL( s3.raftServer->open_client_req_stream(1000).get() );

    // Forwarding works once S3 commits the config.
    for (size_t ii = 0; ii < 30 && !s3.raftServer->get_srv_config(4); ++ii) {
        s4.fTimer->invoke( timer_task_type::heartbeat_timer );
        s4.fNet->execReqResp();
        CHK_Z( wait_for_sm_exec(all_pkgs, COMMIT_TIMEOUT_SEC) );
    }
    CHK_NONNULL( s3.raftServer->get_srv_config(4).get() );

    ret = append_one(s3, 8);
    s3.fNet->execReqResp();
    CHK_TRUE( ret->get_accepted() );
    CHK_EQ( cmd_result_code::OK, ret->get_result_code() );

    return 0;
}

int auto_forwarding_client_creation_failure_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.auto_forwarding_ = true;
        // A leaked connection slot would queue the next request.
        param.auto_forwarding_max_connections_ = 1;
        pp->raftServer->update_params(param);
    }

    auto forward_fails = [&]() {
        for (size_t ii = 0; ii < 2; ++ii) {
            ptr<raft_result> ret = append_one(s2, 8);
            CHK_TRUE( ret->has_result() );
            CHK_FALSE( ret->get_accepted() );
            CHK_EQ( cmd_result_code::NOT_LEADER, ret->get_result_code() );
        }
        return 0;
    };
    auto forward_succeeds = [&]() {
        ptr<raft_result> ret = append_one(s2, 8);
        s2.fNet->execReqResp();
        CHK_TRUE( ret->get_accepted() );
        CHK_EQ( cmd_result_code::OK, ret->get_result_code() );
        return 0;
    };

    // S2 cannot create a client to the leader.
    c.f_base->removeNetwork("S1");
    CHK_Z( forward_fails() );
    c.f_base->addNetwork(s1.fNet);
    CHK_Z( forward_succeeds() );

    // The client is idle again. S2 does not use it once it is abandoned.
    ptr<FakeClient> idle_client = s2.fNet->findClient("S1");
    CHK_NONNULL( idle_client.get() );
    idle_client->setAbandoned(true);
    c.f_base->removeNetwork("S1");
    CHK_Z( forward_fails() );
    CHK_Z( s2.fNet->getNumPendingReqs("S1") );
    c.f_base->addNetwork(s1.fNet);
    CHK_Z( forward_succeeds() );
    CHK_TRUE( s2.fNet->findClient("S1") != idle_client );

    c.shutdown();

    return 0;
}

// Each callback records its stack address: results set in a loop share one
// stack depth, results set by recursion spread over the stack.
void record_stack_addr(ptr<raft_result>& ret, std::vector<uintptr_t>& addrs) {
    raft_result::handler_type handler =
        [&addrs](ptr<buffer>&, ptr<std::exception>&) {
#if defined(__GNUC__)
            // Unlike the address of a local, not moved by ASan's fake stack.
            addrs.push_back( reinterpret_cast<uintptr_t>(__builtin_frame_address(0)) );
#else
            volatile char local = 0;
            addrs.push_back( reinterpret_cast<uintptr_t>(&local) );
#endif
        };
    ret->when_ready(handler);
}

uintptr_t stack_spread(const std::vector<uintptr_t>& addrs) {
    auto min_max = std::minmax_element(addrs.begin(), addrs.end());
    return *min_max.second - *min_max.first;
}

int auto_forwarding_queue_after_abandoned_client_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.auto_forwarding_ = true;
        // One request in flight, the next ones are queued.
        param.auto_forwarding_max_connections_ = 1;
        pp->raftServer->update_params(param);
    }

    ptr<raft_result> ret1 = append_one(s2, 8);
    ptr<raft_result> ret2 = append_one(s2, 8);
    ptr<raft_result> ret3 = append_one(s2, 8);
    CHK_EQ( 1, s2.fNet->getNumPendingReqs("S1") );
    CHK_FALSE( ret2->has_result() );
    CHK_FALSE( ret3->has_result() );

    // The client is abandoned when its request fails, before the handler runs.
    ptr<FakeClient> old_client = s2.fNet->findClient("S1");
    CHK_NONNULL( old_client.get() );
    old_client->setAbandoned(true);
    s2.fNet->makeReqFail("S1");
    CHK_EQ( cmd_result_code::FAILED, ret1->get_result_code() );

    // The queued requests are sent on a new client.
    CHK_FALSE( ret2->has_result() );
    CHK_FALSE( ret3->has_result() );
    CHK_TRUE( s2.fNet->findClient("S1") != old_client );
    CHK_EQ( 1, s2.fNet->getNumPendingReqs("S1") );

    for (size_t ii = 0; ii < 5 && !ret3->has_result(); ++ii) {
        s2.fNet->execReqResp();
    }
    for (auto& ret: {ret2, ret3}) {
        CHK_TRUE( ret->get_accepted() );
        CHK_EQ( cmd_result_code::OK, ret->get_result_code() );
    }
    CHK_Z( s2.fNet->getNumPendingReqs("S1") );

    // No new client can be created: the queued requests fail in a loop, not by
    // recursion, and none is left waiting.
    const size_t NUM_QUEUED = 1000;
    const uintptr_t MAX_STACK_SPREAD = 64 * 1024;
    ret1 = append_one(s2, 8);
    std::vector<ptr<raft_result>> queued;
    std::vector<uintptr_t> stack_addrs;
    for (size_t ii = 0; ii < NUM_QUEUED; ++ii) {
        queued.push_back(append_one(s2, 8));
        record_stack_addr(queued.back(), stack_addrs);
    }
    CHK_FALSE( queued[0]->has_result() );
    old_client = s2.fNet->findClient("S1");
    CHK_NONNULL( old_client.get() );
    old_client->setAbandoned(true);
    c.f_base->removeNetwork("S1");
    s2.fNet->makeReqFail("S1");
    CHK_TRUE( ret1->has_result() );
    CHK_EQ( cmd_result_code::FAILED, ret1->get_result_code() );
    CHK_EQ( NUM_QUEUED, stack_addrs.size() );
    CHK_SM( stack_spread(stack_addrs), MAX_STACK_SPREAD );
    for (auto& ret: queued) {
        CHK_TRUE( ret->has_result() );
        CHK_EQ( cmd_result_code::NOT_LEADER, ret->get_result_code() );
    }

    // The new client fails `send` inline: its request fails, and the rest of
    // the queue fails in a loop.
    c.f_base->addNetwork(s1.fNet);
    ptr<raft_result> ret4 = append_one(s2, 8);
    s2.fNet->execReqResp();
    CHK_TRUE( ret4->get_accepted() );
    CHK_EQ( cmd_result_code::OK, ret4->get_result_code() );
    ret1 = append_one(s2, 8);
    queued.clear();
    stack_addrs.clear();
    for (size_t ii = 0; ii < NUM_QUEUED; ++ii) {
        queued.push_back(append_one(s2, 8));
        record_stack_addr(queued.back(), stack_addrs);
    }
    old_client = s2.fNet->findClient("S1");
    CHK_NONNULL( old_client.get() );
    old_client->setAbandoned(true);
    s2.fNet->setFailSendsInline(true);
    s2.fNet->makeReqFail("S1");
    s2.fNet->setFailSendsInline(false);
    CHK_TRUE( s2.fNet->findClient("S1") != old_client );
    CHK_EQ( cmd_result_code::FAILED, ret1->get_result_code() );
    CHK_EQ( NUM_QUEUED, stack_addrs.size() );
    CHK_SM( stack_spread(stack_addrs), MAX_STACK_SPREAD );
    CHK_EQ( cmd_result_code::FAILED, queued[0]->get_result_code() );
    for (size_t ii = 1; ii < NUM_QUEUED; ++ii) {
        CHK_EQ( cmd_result_code::NOT_LEADER, queued[ii]->get_result_code() );
    }

    // No connection slot is leaked.
    ret4 = append_one(s2, 8);
    s2.fNet->execReqResp();
    CHK_TRUE( ret4->get_accepted() );
    CHK_EQ( cmd_result_code::OK, ret4->get_result_code() );

    return 0;
}

// S3 becomes the leader, and S2 follows it.
int move_leadership_to_s3(RaftPkg& s1, RaftPkg& s2, RaftPkg& s3) {
    s1.raftServer->yield_leadership(false, s3.myId);
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    s3.fNet->execReqResp();
    CHK_TRUE( s3.raftServer->is_leader() );
    for (size_t ii = 0; ii < 5 && s2.raftServer->get_leader() != s3.myId; ++ii) {
        s3.fTimer->invoke( timer_task_type::heartbeat_timer );
        s3.fNet->execReqResp();
    }
    CHK_EQ( s3.myId, s2.raftServer->get_leader() );
    return 0;
}

int auto_forwarding_queue_after_leader_change_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.auto_forwarding_ = true;
        param.auto_forwarding_max_connections_ = 1;
        pp->raftServer->update_params(param);
    }

    ptr<raft_result> ret1 = append_one(s2, 8);
    std::vector<ptr<raft_result>> queued;
    for (size_t ii = 0; ii < 3; ++ii) {
        queued.push_back(append_one(s2, 8));
    }
    CHK_EQ( 1, s2.fNet->getNumPendingReqs("S1") );
    ptr<FakeClient> old_client = s2.fNet->findClient("S1");
    CHK_NONNULL( old_client.get() );

    CHK_Z( move_leadership_to_s3(s1, s2, s3) );

    // The client to the old leader fails, and no other client is in use: the
    // queued requests fail at once, with no new connection to the old leader.
    old_client->setAbandoned(true);
    s2.fNet->makeReqFail("S1");
    CHK_EQ( cmd_result_code::FAILED, ret1->get_result_code() );
    for (auto& ret: queued) {
        CHK_TRUE( ret->has_result() );
        CHK_EQ( cmd_result_code::NOT_LEADER, ret->get_result_code() );
    }
    CHK_TRUE( s2.fNet->findClient("S1") == old_client );

    return 0;
}

void record_error(ptr<raft_result>& ret, std::vector<std::string>& errs) {
    raft_result::handler_type handler =
        [&errs](ptr<buffer>&, ptr<std::exception>& err) {
            errs.push_back( err ? err->what() : "" );
        };
    ret->when_ready(handler);
}

int auto_forwarding_queue_at_shutdown_test() {
    FakeCluster c(3);
    RaftPkg& s2 = c[2];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.auto_forwarding_ = true;
        param.auto_forwarding_max_connections_ = 1;
        pp->raftServer->update_params(param);
    }

    // One request in flight, three queued.
    ptr<raft_result> ret1 = append_one(s2, 8);
    std::vector<ptr<raft_result>> queued;
    for (size_t ii = 0; ii < 3; ++ii) {
        queued.push_back(append_one(s2, 8));
    }
    CHK_EQ( 1, s2.fNet->getNumPendingReqs("S1") );
    CHK_FALSE( queued[0]->has_result() );

    // A handler that forwards again while `shutdown` cancels the queue.
    ptr<raft_result> retry;
    raft_result::handler_type forward_again =
        [&retry, &s2](ptr<buffer>&, ptr<std::exception>&) {
            retry = append_one(s2, 8);
        };
    queued[0]->when_ready(forward_again);
    std::vector<std::string> errs;
    record_error(queued[1], errs);
    record_error(queued[2], errs);

    s2.raftServer->shutdown();

    for (auto& ret: queued) {
        CHK_TRUE( ret->has_result() );
        CHK_FALSE( ret->get_accepted() );
        CHK_EQ( cmd_result_code::CANCELLED, ret->get_result_code() );
    }
    CHK_EQ( 2, errs.size() );
    for (auto& ee: errs) {
        CHK_EQ( std::string("Request cancelled."), ee );
    }
    CHK_NONNULL( retry.get() );
    CHK_TRUE( retry->has_result() );
    CHK_EQ( cmd_result_code::CANCELLED, retry->get_result_code() );
    // The queued requests were never sent.
    CHK_EQ( 1, s2.fNet->getNumPendingReqs("S1") );

    return 0;
}

int auto_forwarding_queue_with_client_in_use_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.auto_forwarding_ = true;
        param.auto_forwarding_max_connections_ = 1;
        pp->raftServer->update_params(param);
    }

    // One request in flight to S1, one queued.
    ptr<raft_result> ret1 = append_one(s2, 8);
    ptr<raft_result> ret2 = append_one(s2, 8);
    CHK_EQ( 1, s2.fNet->getNumPendingReqs("S1") );
    ptr<FakeClient> old_client = s2.fNet->findClient("S1");
    CHK_NONNULL( old_client.get() );

    CHK_Z( move_leadership_to_s3(s1, s2, s3) );

    // One request in flight to S3, one queued.
    ptr<raft_result> ret3 = append_one(s2, 8);
    ptr<raft_result> ret4 = append_one(s2, 8);
    CHK_EQ( 1, s2.fNet->getNumPendingReqs("S3") );
    CHK_FALSE( ret4->has_result() );

    // The client to S1 fails while the client to S3 is in use: the queued
    // requests wait for the client to S3.
    old_client->setAbandoned(true);
    s2.fNet->makeReqFail("S1");
    CHK_EQ( cmd_result_code::FAILED, ret1->get_result_code() );
    CHK_FALSE( ret2->has_result() );
    CHK_FALSE( ret4->has_result() );
    CHK_TRUE( s2.fNet->findClient("S1") == old_client );

    for (size_t ii = 0; ii < 10 && !ret4->has_result(); ++ii) {
        s2.fNet->execReqResp();
    }
    for (auto& ret: {ret2, ret3, ret4}) {
        CHK_TRUE( ret->get_accepted() );
        CHK_EQ( cmd_result_code::OK, ret->get_result_code() );
    }
    CHK_Z( s2.fNet->getNumPendingReqs("S3") );

    return 0;
}

int auto_forwarding_queue_after_stop_test() {
    FakeCluster c(3);
    RaftPkg& s2 = c[2];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.auto_forwarding_ = true;
        param.auto_forwarding_max_connections_ = 1;
        pp->raftServer->update_params(param);
    }

    // One request in flight, three queued.
    ptr<raft_result> ret1 = append_one(s2, 8);
    std::vector<ptr<raft_result>> queued;
    for (size_t ii = 0; ii < 3; ++ii) {
        queued.push_back(append_one(s2, 8));
    }
    CHK_EQ( 1, s2.fNet->getNumPendingReqs("S1") );
    CHK_FALSE( queued[0]->has_result() );

    // A handler that forwards again when its request is cancelled.
    std::vector<std::string> errs;
    ptr<raft_result> retry;
    raft_result::handler_type forward_again =
        [&errs, &retry, &s2](ptr<buffer>&, ptr<std::exception>& err) {
            errs.push_back( err ? err->what() : "" );
            retry = append_one(s2, 8);
        };
    queued[0]->when_ready(forward_again);
    record_error(queued[1], errs);
    record_error(queued[2], errs);

    s2.raftServer->stop_server();

    // A request forwarded now is cancelled at once.
    ptr<raft_result> late = append_one(s2, 8);
    CHK_TRUE( late->has_result() );
    CHK_EQ( cmd_result_code::CANCELLED, late->get_result_code() );
    record_error(late, errs);
    CHK_EQ( 1, errs.size() );

    // The reply of the request in flight cancels the queued requests, and
    // nothing more is sent.
    CHK_TRUE( s2.fNet->execReqResp("S1") );
    CHK_TRUE( ret1->get_accepted() );
    CHK_EQ( cmd_result_code::OK, ret1->get_result_code() );
    for (auto& ret: queued) {
        CHK_TRUE( ret->has_result() );
        CHK_FALSE( ret->get_accepted() );
        CHK_EQ( cmd_result_code::CANCELLED, ret->get_result_code() );
    }
    CHK_EQ( 4, errs.size() );
    for (auto& ee: errs) {
        CHK_EQ( std::string("Request cancelled."), ee );
    }
    CHK_NONNULL( retry.get() );
    CHK_TRUE( retry->has_result() );
    CHK_EQ( cmd_result_code::CANCELLED, retry->get_result_code() );
    CHK_Z( s2.fNet->getNumPendingReqs("S1") );

    return 0;
}

int forwarded_reply_from_other_server_test() {
    FakeCluster c(2);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    // Started later at S1's endpoint, in a configuration of its own.
    RaftPkg s3(c.f_base, 3, "S1");
    std::vector<RaftPkg*> pkgs = {&s1, &s2};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    auto set_params = [](RaftPkg& pp) {
        raft_params param = pp.raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.auto_forwarding_ = true;
        // One request in flight, the next ones are queued.
        param.auto_forwarding_max_connections_ = 1;
        pp.raftServer->update_params(param);
    };
    set_params(s1);
    set_params(s2);

    // A stream to S1 stays usable after S1's reply.
    ulong s1_last = s1.raftServer->get_last_log_idx();
    ptr<client_req_stream> stream = s2.raftServer->open_client_req_stream(1000);
    CHK_NONNULL( stream.get() );
    stream->append( {make_buffer(8)} );
    CHK_TRUE( s2.fNet->execReqResp("S1") );
    CHK_EQ( s1_last + 1, s1.raftServer->get_last_log_idx() );
    CHK_FALSE( stream->is_abandoned() );
    CHK_TRUE( stream->is_idle() );

    // S3 answers at S1's endpoint now, as the leader of its own configuration
    // in S2's term.
    c.f_base->removeNetwork("S1");
    CHK_Z( launch_servers( {&s3} ) );
    set_params(s3);
    CHK_TRUE( s3.raftServer->is_leader() );
    ulong term = s2.raftServer->get_term();
    CHK_EQ( term, s3.raftServer->get_term() );
    CHK_EQ( s1.myId, s2.raftServer->get_leader() );

    // S3 accepts a request that S2 forwards, and S2 fails it.
    ulong s3_last = s3.raftServer->get_last_log_idx();
    ptr<raft_result> ret = append_one(s2, 8);
    ptr<FakeClient> client = s2.fNet->findClient("S1");
    CHK_NONNULL( client.get() );
    CHK_TRUE( s2.fNet->delieverReqTo("S1") );
    CHK_EQ( s3_last + 1, s3.raftServer->get_last_log_idx() );
    ptr<resp_msg> resp = s2.fNet->getFirstPendingResp("S1");
    CHK_NONNULL( resp.get() );
    CHK_TRUE( resp->get_accepted() );
    CHK_EQ( s3.myId, resp->get_src() );
    CHK_TRUE( s2.fNet->handleRespFrom("S1") );
    CHK_TRUE( ret->has_result() );
    CHK_FALSE( ret->get_accepted() );
    CHK_EQ( cmd_result_code::FAILED, ret->get_result_code() );

    // S2 does not use that client again: the next request goes on a new
    // client, and the request queued behind it on another one.
    ptr<raft_result> ret1 = append_one(s2, 8);
    ptr<raft_result> ret2 = append_one(s2, 8);
    ptr<FakeClient> client1 = s2.fNet->findClient("S1");
    CHK_TRUE( client1 != client );
    CHK_EQ( 1, s2.fNet->getNumPendingReqs("S1") );
    CHK_FALSE( ret2->has_result() );
    CHK_TRUE( s2.fNet->execReqResp("S1") );
    CHK_FALSE( ret1->get_accepted() );
    CHK_EQ( cmd_result_code::FAILED, ret1->get_result_code() );
    CHK_FALSE( ret2->has_result() );
    CHK_TRUE( s2.fNet->findClient("S1") != client1 );
    CHK_EQ( 1, s2.fNet->getNumPendingReqs("S1") );
    CHK_TRUE( s2.fNet->execReqResp("S1") );
    CHK_FALSE( ret2->get_accepted() );
    CHK_EQ( cmd_result_code::FAILED, ret2->get_result_code() );

    // A stream opened now is abandoned by S3's acceptance, and the appends
    // queued behind it, as on a pipelined client, are not sent.
    s3_last = s3.raftServer->get_last_log_idx();
    stream = s2.raftServer->open_client_req_stream(1000);
    CHK_NONNULL( stream.get() );
    stream->append( {make_buffer(8)} );
    stream->append( {make_buffer(8)} );
    stream->append( {make_buffer(8)} );
    CHK_EQ( 3, s2.fNet->getNumPendingReqs("S1") );
    CHK_TRUE( s2.fNet->delieverReqTo("S1") );
    CHK_EQ( s3_last + 1, s3.raftServer->get_last_log_idx() );
    resp = s2.fNet->getFirstPendingResp("S1");
    CHK_NONNULL( resp.get() );
    CHK_TRUE( resp->get_accepted() );
    CHK_EQ( cmd_result_code::OK, resp->get_result_code() );
    CHK_TRUE( s2.fNet->handleRespFrom("S1") );
    CHK_TRUE( stream->is_abandoned() );
    CHK_TRUE( stream->is_idle() );
    CHK_EQ( 0, s2.fNet->getNumPendingReqs("S1") );
    CHK_EQ( s3_last + 1, s3.raftServer->get_last_log_idx() );
    CHK_EQ( term, s2.raftServer->get_term() );

    // A client that S3's reply abandoned fails the next request at once,
    // without sending it.
    ptr<rpc_client> cli =
        s2.fNet->createLeaderClient(s2.raftServer.get(), s1.myId);
    CHK_NONNULL( cli.get() );
    ptr<FakeClient> inner = s2.fNet->findClient("S1");
    CHK_NONNULL( inner.get() );
    size_t num_done = 0;
    size_t num_failed = 0;
    rpc_handler handler = [&num_done, &num_failed]
                          (ptr<resp_msg>& resp, ptr<rpc_exception>& err) {
        ++num_done;
        if (err && !resp) ++num_failed;
    };
    ptr<req_msg> req = cs_new<req_msg>
                       ( term, msg_type::client_request, 0, 0,
                         (ulong)0, (ulong)0, (ulong)0 );
    req->log_entries().push_back
        ( cs_new<log_entry>(0, make_buffer(8), log_val_type::app_log) );
    cli->send(req, handler);
    CHK_EQ( 1, s2.fNet->getNumPendingReqs("S1") );
    CHK_TRUE( s2.fNet->execReqResp("S1") );
    CHK_EQ( 1, num_done );
    CHK_EQ( 1, num_failed );
    CHK_TRUE( inner->is_abandoned() );
    // As over a transport whose `abandon` does nothing.
    inner->setAbandoned(false);
    CHK_TRUE( cli->is_abandoned() );
    cli->send(req, handler);
    CHK_EQ( 2, num_done );
    CHK_EQ( 2, num_failed );
    CHK_TRUE( s2.fNet->findClient("S1") == inner );
    CHK_EQ( 0, s2.fNet->getNumPendingReqs("S1") );
    s3.raftServer->shutdown();

    return 0;
}

int follower_with_zero_commit_quorum_test(bool use_bg_thread) {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    // Only S2 has a commit quorum of 0, so S1 still needs an ack to commit.
    {
        raft_params param = s2.raftServer->get_current_params();
        param.custom_commit_quorum_size_ = 1;
        param.use_bg_thread_for_urgent_commit_ = use_bg_thread;
        s2.raftServer->update_params(param);
    }

    // S2 appends a new entry; S1 does not get S2's ack yet.
    CHK_TRUE( append_one(s1, 8)->get_accepted() );
    uint64_t idx = s1.raftServer->get_last_log_idx();
    CHK_TRUE( s1.fNet->delieverReqTo("S2") );
    CHK_FALSE( s2.raftServer->is_leader() );
    CHK_EQ( idx, s2.raftServer->get_last_log_idx() );
    CHK_GT( idx, s1.raftServer->get_committed_log_idx() );
    CHK_GT( idx, s2.raftServer->get_target_committed_log_idx() );

    // A client request reaches S2, as a forwarded one does.
    ptr<req_msg> req = cs_new<req_msg>( 0, msg_type::client_request, 0, 0,
                                        (ulong)0, (ulong)0, (ulong)0 );
    req->log_entries().push_back
        ( cs_new<log_entry>(0, make_buffer(8), log_val_type::app_log) );
    ptr<resp_msg> resp = s2.fNet->gotMsg(req);
    CHK_NONNULL( resp.get() );
    CHK_EQ( cmd_result_code::NOT_LEADER, resp->get_result_code() );

    if (use_bg_thread) {
        // Give the background append thread time to run.
        for (size_t ii = 0; ii < 100; ++ii) {
            if (s2.raftServer->get_target_committed_log_idx() >= idx) break;
            TestSuite::sleep_ms(10);
        }
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // S2 does not apply an entry the leader has not committed.
    CHK_NULL( s2.getTestSm()->getData(idx).get() );
    CHK_GT( idx, s2.raftServer->get_target_committed_log_idx() );

    // The entry is committed everywhere once S1 gets S2's ack.
    CHK_TRUE( s1.fNet->handleRespFrom("S2") );
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    CHK_EQ( idx, s1.raftServer->get_committed_log_idx() );
    CHK_EQ( idx, s2.raftServer->get_committed_log_idx() );
    CHK_NONNULL( s2.getTestSm()->getData(idx).get() );
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    return 0;
}

int priority_broadcast_with_live_leader_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    CHK_EQ( raft_server::PrioritySetResult::SET, s1.raftServer->set_priority(1, 100) );
    s1.fNet->execReqResp(); // Send priority change reqs.
    s1.fNet->execReqResp(); // Send reqs again for commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    CHK_EQ( raft_server::PrioritySetResult::IGNORED,
            s2.raftServer->set_priority(1, 1000) );
    CHK_EQ( raft_server::PrioritySetResult::IGNORED,
            s3.raftServer->set_priority(1, 1000) );

    CHK_EQ( raft_server::PrioritySetResult::BROADCAST,
            s2.raftServer->set_priority(3, 100, true) );
    s2.fNet->execReqResp();

    CHK_EQ( raft_server::PrioritySetResult::BROADCAST,
            s3.raftServer->set_priority(2, 100, true) );
    s3.fNet->execReqResp();

    CHK_Z( check_priorities(pkgs, {100, 100, 100}) );

    return 0;
}

int priority_change_for_unknown_server_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.auto_forwarding_ = true;
        pp->raftServer->update_params(param);
    }

    // Followers forward a priority change only to a live leader.
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    s1.fNet->execReqResp();
    CHK_TRUE( s2.raftServer->is_leader_alive() );

    const int unknown_id = 9;
    uint64_t last_idx = s1.raftServer->get_last_log_idx();

    CHK_FALSE( s1.raftServer->set_priority_v2(unknown_id, 10) );
    CHK_EQ( last_idx, s1.raftServer->get_last_log_idx() );

    CHK_EQ( raft_server::PrioritySetResult::IGNORED,
            s1.raftServer->set_priority(unknown_id, 10) );
    CHK_EQ( last_idx, s1.raftServer->get_last_log_idx() );

    // Forwarded by a follower, for a known server first.
    s2.raftServer->set_priority_v2(3, 42);
    s2.fNet->execReqResp();
    CHK_EQ( last_idx + 1, s1.raftServer->get_last_log_idx() );
    CHK_Z( drain_and_commit(s1, pkgs) );
    CHK_Z( check_priorities(pkgs, {50, 50, 42}) );

    last_idx = s1.raftServer->get_last_log_idx();
    s2.raftServer->set_priority_v2(unknown_id, 10);
    s2.fNet->execReqResp();
    CHK_EQ( last_idx, s1.raftServer->get_last_log_idx() );

    // Nothing is pending, so the removal is not refused.
    ptr<raft_result> ret = s1.raftServer->remove_srv(3);
    CHK_EQ( cmd_result_code::OK, ret->get_result_code() );

    // Leave req/resp: the leader appends the config without S3.
    s1.fNet->execReqResp();
    CHK_EQ( last_idx + 1, s1.raftServer->get_last_log_idx() );
    CHK_NONNULL( s1.raftServer->get_srv_config(3).get() );

    // S3 is still in the committed config, but not in the pending one.
    last_idx = s1.raftServer->get_last_log_idx();
    CHK_FALSE( s1.raftServer->set_priority_v2(3, 10) );
    CHK_EQ( last_idx, s1.raftServer->get_last_log_idx() );

    CHK_Z( drain_and_commit(s1, pkgs) );
    CHK_NULL( s1.raftServer->get_srv_config(3).get() );

    std::vector<RaftPkg*> remaining = {&s1, &s2};
    CHK_TRUE( s1.raftServer->set_priority_v2(2, 100) );
    CHK_Z( drain_and_commit(s1, remaining) );
    CHK_Z( check_priorities(remaining, {50, 100}) );

    return 0;
}

int custom_user_context_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Set custom context into Raft cluster config.
    const std::string CUSTOM_CTX = "hello world";
    s1.raftServer->set_user_ctx(CUSTOM_CTX);
    // Replicate and commit.
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Get from followers.
    CHK_EQ( CUSTOM_CTX, s2.raftServer->get_user_ctx() );
    CHK_EQ( CUSTOM_CTX, s3.raftServer->get_user_ctx() );

    return 0;
}

ptr<srv_config> srv_config_with_aux(RaftPkg& leader,
                                    int32 srv_id,
                                    const std::string& aux)
{
    ptr<srv_config> s_conf = leader.raftServer->get_srv_config(srv_id);
    return cs_new<srv_config>( s_conf->get_id(),
                               s_conf->get_dc_id(),
                               s_conf->get_endpoint(),
                               aux,
                               s_conf->is_learner(),
                               s_conf->get_priority() );
}

int commit_all(RaftPkg& leader, const std::vector<RaftPkg*>& pkgs) {
    CHK_Z( drain_and_commit(leader, pkgs) );
    for (RaftPkg* pp: pkgs) {
        CHK_EQ( leader.raftServer->get_last_log_idx(),
                pp->raftServer->get_committed_log_idx() );
    }
    return 0;
}

int update_srv_config_blocks_overlapping_change_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Flip S3 to learner while the update of S2 is not committed.
    CHK_TRUE( s1.raftServer->update_srv_config(*srv_config_with_aux(s1, 2, "a2")) );
    cmd_result_code rc = s1.raftServer->flip_learner_flag(3, true)->get_result_code();
    CHK_Z( commit_all(s1, pkgs) );
    if (rc == cmd_result_code::CONFIG_CHANGING) {
        CHK_EQ( cmd_result_code::OK,
                s1.raftServer->flip_learner_flag(3, true)->get_result_code() );
        CHK_Z( commit_all(s1, pkgs) );
    }

    for (RaftPkg* pp: pkgs) {
        CHK_EQ( std::string("a2"),
                pp->raftServer->get_config()->get_server(2)->get_aux() );
    }
    for (RaftPkg* pp: pkgs) {
        CHK_TRUE( pp->raftServer->get_config()->get_server(3)->is_learner() );
    }
    CHK_EQ( cmd_result_code::CONFIG_CHANGING, rc );

    // Set a user context while the next update of S2 is not committed.
    CHK_TRUE( s1.raftServer->update_srv_config(*srv_config_with_aux(s1, 2, "b2")) );
    s1.raftServer->set_user_ctx("ctx");
    CHK_Z( commit_all(s1, pkgs) );

    for (RaftPkg* pp: pkgs) {
        CHK_EQ( std::string("b2"),
                pp->raftServer->get_config()->get_server(2)->get_aux() );
    }
    for (RaftPkg* pp: pkgs) {
        CHK_EQ( std::string("ctx"), pp->raftServer->get_user_ctx() );
    }

    return 0;
}

int pending_config_change_is_not_reverted_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Update S2 and set a user context while the flip of S3 is not committed.
    ptr<raft_result> flip = s1.raftServer->flip_learner_flag(3, true);
    CHK_EQ( cmd_result_code::OK, flip->get_result_code() );
    bool flip_accepted = flip->get_accepted();
    bool updated = s1.raftServer->update_srv_config(*srv_config_with_aux(s1, 2, "a2"));
    s1.raftServer->set_user_ctx("ctx");
    CHK_Z( commit_all(s1, pkgs) );
    if (!updated) {
        CHK_TRUE( s1.raftServer->update_srv_config(*srv_config_with_aux(s1, 2, "a2")) );
        CHK_Z( commit_all(s1, pkgs) );
    }

    for (RaftPkg* pp: pkgs) {
        CHK_TRUE( pp->raftServer->get_config()->get_server(3)->is_learner() );
    }
    for (RaftPkg* pp: pkgs) {
        CHK_EQ( std::string("ctx"), pp->raftServer->get_user_ctx() );
    }
    for (RaftPkg* pp: pkgs) {
        CHK_EQ( std::string("a2"),
                pp->raftServer->get_config()->get_server(2)->get_aux() );
    }
    CHK_FALSE( updated );
    CHK_TRUE( flip_accepted );

    // A flip to the current value appends nothing.
    ulong last_idx = s1.raftServer->get_last_log_idx();
    ptr<raft_result> noop_flip = s1.raftServer->flip_learner_flag(3, true);
    CHK_EQ( cmd_result_code::OK, noop_flip->get_result_code() );
    CHK_TRUE( noop_flip->get_accepted() );
    CHK_EQ( last_idx, s1.raftServer->get_last_log_idx() );

    return 0;
}

int config_change_builds_on_pending_user_ctx_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Update S2 while the user context is not committed.
    s1.raftServer->set_user_ctx("c1");
    CHK_TRUE( s1.raftServer->update_srv_config(*srv_config_with_aux(s1, 2, "a2")) );
    CHK_Z( commit_all(s1, pkgs) );

    for (RaftPkg* pp: pkgs) {
        CHK_EQ( std::string("c1"), pp->raftServer->get_user_ctx() );
    }
    for (RaftPkg* pp: pkgs) {
        CHK_EQ( std::string("a2"),
                pp->raftServer->get_config()->get_server(2)->get_aux() );
    }

    // Flip S3 to learner while the next user context is not committed.
    s1.raftServer->set_user_ctx("c2");
    CHK_EQ( cmd_result_code::OK,
            s1.raftServer->flip_learner_flag(3, true)->get_result_code() );
    CHK_Z( commit_all(s1, pkgs) );

    for (RaftPkg* pp: pkgs) {
        CHK_EQ( std::string("c2"), pp->raftServer->get_user_ctx() );
    }
    for (RaftPkg* pp: pkgs) {
        CHK_TRUE( pp->raftServer->get_config()->get_server(3)->is_learner() );
    }
    for (RaftPkg* pp: pkgs) {
        CHK_EQ( std::string("a2"),
                pp->raftServer->get_config()->get_server(2)->get_aux() );
    }

    return 0;
}

// A removal config is a copy, as the configs of the other config writers.
// An in-place priority change (from a v1 priority change request) to the
// committed config does not go into the pending removal config, so not
// into a config built on it either.
int pending_removal_config_is_a_copy_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );
    int32 old_priority = s1.raftServer->get_config()->get_server(2)->get_priority();

    // S3 accepts the leave request, and S1 appends the removal config.
    CHK_TRUE( s1.raftServer->remove_srv(3)->get_accepted() );
    CHK_TRUE( s1.fNet->delieverReqTo(s3.myEndpoint) );
    CHK_TRUE( s1.fNet->handleRespFrom(s3.myEndpoint) );
    ulong removal_idx = s1.raftServer->get_last_log_idx();
    CHK_TRUE( s1.getTestMgr()->get_inmem_log_store()->is_conf(removal_idx) );

    // A v1 priority change of S2 changes S1's committed config in place.
    ptr<buffer> buf = buffer::alloc(sz_int * 2);
    buffer_serializer bs(buf);
    bs.put_i32(s2.myId);
    bs.put_i32(old_priority + 10);
    ptr<req_msg> req = cs_new<req_msg>( s1.raftServer->get_term(),
                                        msg_type::priority_change_request,
                                        s2.myId,
                                        s1.myId,
                                        0,
                                        s2.raftServer->get_last_log_idx(),
                                        s2.raftServer->get_committed_log_idx() );
    req->log_entries().push_back(
        cs_new<log_entry>( s1.raftServer->get_term(), buf,
                           log_val_type::custom ) );
    bool accepted = false;
    CHK_Z( deliver_by_hand(s2, s1, req, &accepted) );
    CHK_TRUE( accepted );
    CHK_EQ( old_priority + 10,
            s1.raftServer->get_config()->get_server(2)->get_priority() );

    // A config built on the pending removal config keeps S2's old priority.
    s1.raftServer->set_user_ctx("c1");
    ulong user_ctx_idx = s1.raftServer->get_last_log_idx();
    CHK_EQ( removal_idx + 1, user_ctx_idx );
    ptr<log_entry> le =
        s1.getTestMgr()->get_inmem_log_store()->entry_at(user_ctx_idx);
    ptr<cluster_config> conf = cluster_config::deserialize(le->get_buf());
    CHK_EQ( std::string("c1"), conf->get_user_ctx() );
    CHK_NULL( conf->get_server(3).get() );
    CHK_EQ( old_priority, conf->get_server(2)->get_priority() );

    return 0;
}

int user_ctx_on_follower_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (RaftPkg* pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    // The follower's call must not take the slot of the leader's next entry.
    s2.raftServer->set_user_ctx("x");
    CHK_TRUE( append_one(s1, 8)->get_accepted() );
    ulong appended_idx = s1.raftServer->get_last_log_idx();
    CHK_Z( commit_all(s1, pkgs) );
    CHK_GTEQ( s1.getTestSm()->last_commit_index(), appended_idx );

    CHK_TRUE( s2.getTestSm()->isSame(*s1.getTestSm()) );
    CHK_EQ( s1.raftServer->get_user_ctx(), s2.raftServer->get_user_ctx() );

    return 0;
}

int config_change_refused_during_handoff_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Start a graceful handoff to S2 and keep it waiting.
    s1.raftServer->yield_leadership(false, s2.myId);
    CHK_TRUE( s1.raftServer->is_leader() );

    ulong last_idx = s1.raftServer->get_last_log_idx();
    CHK_FALSE( s1.raftServer->update_srv_config(*srv_config_with_aux(s1, 2, "a2")) );
    CHK_EQ( last_idx, s1.raftServer->get_last_log_idx() );
    s1.raftServer->set_user_ctx("x");
    CHK_EQ( last_idx, s1.raftServer->get_last_log_idx() );

    return 0;
}

// Runs once, from the next `ServerJoinFailed` callback on S1.
static std::function<void()> on_join_failed;
static std::atomic<int> join_failed_count(0);

static cb_func::ReturnCode join_failed_cb(cb_func::Type type, cb_func::Param* param) {
    if (type == cb_func::Type::ServerJoinFailed && param && param->myId == 1) {
        ++join_failed_count;
        std::function<void()> action;
        std::swap(action, on_join_failed);
        if (action) action();
    }
    return cb_default(type, param);
}

int membership_change_while_joining_test() {
    FakeCluster c(5);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    RaftPkg& s4 = c[4];
    RaftPkg& s5 = c[5];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";
    std::string s4_addr = "S4";
    std::string s5_addr = "S5";

    on_join_failed = nullptr;
    join_failed_count = 0;
    CHK_Z( launch_servers( pkgs, nullptr, false, join_failed_cb ) );
    CHK_Z( make_group( {&s1, &s2} ) );

    raft_params param = s1.raftServer->get_current_params();
    param.return_method_ = raft_params::async_handler;
    s1.raftServer->update_params(param);
    CHK_TRUE( append_one(s1, 8)->get_accepted() );
    CHK_Z( commit_all(s1, {&s1, &s2}) );

    // S3's join is accepted and its log sync is in flight.
    ptr<raft_result> ret = s1.raftServer->add_srv(*s3.getTestMgr()->get_srv_config());
    CHK_TRUE( ret->get_accepted() );
    s1.fNet->execReqResp(s3_addr);
    CHK_EQ( 1, s1.fNet->getNumPendingReqs(s3_addr) );
    CHK_EQ( msg_type::sync_log_request,
            s1.fNet->getFirstPendingReq(s3_addr)->get_type() );

    ulong last_idx = s1.raftServer->get_last_log_idx();
    CHK_EQ( cmd_result_code::SERVER_IS_JOINING,
            s1.raftServer->remove_srv(s2.myId)->get_result_code() );
    CHK_FALSE( s1.raftServer->update_srv_config(*srv_config_with_aux(s1, 2, "a2")) );
    CHK_EQ( cmd_result_code::SERVER_IS_JOINING,
            s1.raftServer->flip_learner_flag(2, true)->get_result_code() );
    CHK_EQ( last_idx, s1.raftServer->get_last_log_idx() );

    // Once S3 has joined, the same changes are accepted one at a time.
    std::vector<RaftPkg*> members = {&s1, &s2, &s3};
    CHK_Z( drain_and_commit(s1, members) );
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_Z( commit_all(s1, members) );
    CHK_NONNULL( s1.raftServer->get_config()->get_server(3).get() );

    CHK_TRUE( s1.raftServer->update_srv_config(*srv_config_with_aux(s1, 2, "a2")) );
    CHK_Z( commit_all(s1, members) );
    CHK_EQ( cmd_result_code::OK,
            s1.raftServer->flip_learner_flag(2, true)->get_result_code() );
    CHK_Z( commit_all(s1, members) );

    // A join with no activity within the sync timeout is abandoned. Its
    // `ServerJoinFailed` callback starts S5's join and runs longer than the
    // sync timeout. S5's join is kept, and it blocks the change again.
    raft_server* leader = s1.raftServer.get();
    ptr<FakeNetwork> leader_net = s1.fNet;
    ptr<srv_config> s5_conf = s5.getTestMgr()->get_srv_config();
    int64_t sync_timeout_ms =
        (int64_t)raft_server::get_raft_limits().response_limit_ *
        s1.raftServer->get_current_params().heart_beat_interval_;
    on_join_failed = [leader, leader_net, s5_conf, sync_timeout_ms]() {
        leader->add_srv(*s5_conf);
        leader_net->ageServerToJoinProgress(leader, sync_timeout_ms + 1);
    };
    ret = s1.raftServer->add_srv(*s4.getTestMgr()->get_srv_config());
    CHK_TRUE( ret->get_accepted() );
    s1.fNet->ageServerToJoinProgress(s1.raftServer.get(), sync_timeout_ms + 1);
    CHK_FALSE( s1.raftServer->update_srv_config(*srv_config_with_aux(s1, 2, "b2")) );
    CHK_EQ( 1, join_failed_count.load() );
    ptr<peer> joiner = s1.fNet->getServerToJoin(s1.raftServer.get());
    CHK_NONNULL( joiner.get() );
    CHK_EQ( s5.myId, joiner->get_id() );
    joiner.reset();

    // When that callback appends a config entry instead, the change is refused too.
    ptr<srv_config> c2_conf = srv_config_with_aux(s1, 2, "c2");
    on_join_failed = [leader, c2_conf]() { leader->update_srv_config(*c2_conf); };
    last_idx = s1.raftServer->get_last_log_idx();
    s1.fNet->ageServerToJoinProgress(s1.raftServer.get(), sync_timeout_ms + 1);
    CHK_EQ( cmd_result_code::CONFIG_CHANGING,
            s1.raftServer->flip_learner_flag(2, false)->get_result_code() );
    CHK_EQ( 2, join_failed_count.load() );
    CHK_NULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );
    CHK_EQ( last_idx + 1, s1.raftServer->get_last_log_idx() );
    CHK_Z( commit_all(s1, members) );
    CHK_EQ( std::string("c2"),
            s1.raftServer->get_config()->get_server(2)->get_aux() );

    CHK_TRUE( s1.raftServer->update_srv_config(*srv_config_with_aux(s1, 2, "b2")) );
    CHK_Z( commit_all(s1, members) );
    CHK_TRUE( s1.raftServer->remove_srv(s2.myId)->get_accepted() );

    return 0;
}

int join_failed_callback_yields_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    on_join_failed = nullptr;
    join_failed_count = 0;
    CHK_Z( launch_servers( pkgs, nullptr, false, join_failed_cb ) );
    CHK_Z( make_group( {&s1, &s2} ) );

    // S3's join has no activity within the sync timeout, and its
    // `ServerJoinFailed` callback starts a leadership handoff.
    raft_server* leader = s1.raftServer.get();
    on_join_failed = [leader]() { leader->yield_leadership(); };
    CHK_TRUE( s1.raftServer->add_srv(*s3.getTestMgr()->get_srv_config())->get_accepted() );
    int64_t sync_timeout_ms =
        (int64_t)raft_server::get_raft_limits().response_limit_ *
        s1.raftServer->get_current_params().heart_beat_interval_;
    s1.fNet->ageServerToJoinProgress(s1.raftServer.get(), sync_timeout_ms + 1);

    ulong last_idx = s1.raftServer->get_last_log_idx();
    CHK_EQ( cmd_result_code::NOT_LEADER,
            s1.raftServer->flip_learner_flag(2, true)->get_result_code() );
    CHK_EQ( 1, join_failed_count.load() );
    CHK_EQ( last_idx, s1.raftServer->get_last_log_idx() );
    CHK_FALSE( s1.raftServer->get_srv_config(2)->is_learner() );

    return 0;
}

// Counts the `ServerJoinFailed` callbacks of S2.
static std::atomic<int> s2_join_failed_count(0);

static cb_func::ReturnCode s2_join_failed_cb(cb_func::Type type,
                                             cb_func::Param* param) {
    if (type == cb_func::Type::ServerJoinFailed && param && param->myId == 2) {
        ++s2_join_failed_count;
    }
    return cb_default(type, param);
}

int refused_join_ends_test() {
    FakeCluster c(4);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    RaftPkg& s4 = c[4];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";

    s2_join_failed_count = 0;
    CHK_Z( launch_servers( pkgs, nullptr, false, s2_join_failed_cb ) );
    CHK_Z( make_group( {&s2, &s3} ) );

    // S1 leads only itself and is adding S4, so it refuses the invitation
    // of S2, whose ID is higher.
    CHK_TRUE( s1.raftServer->add_srv(*s4.getTestMgr()->get_srv_config())
                  ->get_accepted() );
    CHK_TRUE( s2.raftServer->add_srv(*s1.getTestMgr()->get_srv_config())
                  ->get_accepted() );
    s2.fNet->execReqResp(s1_addr);

    // S2's join of S1 ends at once, and S2 accepts the next change.
    CHK_NULL( s2.fNet->getServerToJoin(s2.raftServer.get()).get() );
    CHK_EQ( 1, s2_join_failed_count.load() );
    CHK_TRUE( s2.raftServer->update_srv_config(*srv_config_with_aux(s2, 3, "a3")) );

    return 0;
}

int membership_change_while_leaving_test() {
    FakeCluster c(4);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    RaftPkg& s4 = c[4];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s3_addr = "S3";

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( {&s1, &s2, &s3} ) );

    raft_params param = s1.raftServer->get_current_params();
    param.return_method_ = raft_params::async_handler;
    s1.raftServer->update_params(param);
    std::vector<RaftPkg*> members = {&s1, &s2, &s3};
    CHK_TRUE( append_one(s1, 8)->get_accepted() );
    CHK_Z( commit_all(s1, members) );

    // S3's leave request is sent, and not answered yet.
    CHK_TRUE( s1.raftServer->remove_srv(s3.myId)->get_accepted() );
    CHK_EQ( 1, s1.fNet->getNumPendingReqs(s3_addr) );
    CHK_EQ( msg_type::leave_cluster_request,
            s1.fNet->getFirstPendingReq(s3_addr)->get_type() );

    ulong last_idx = s1.raftServer->get_last_log_idx();
    CHK_EQ( cmd_result_code::SERVER_IS_LEAVING,
            s1.raftServer->add_srv(*s4.getTestMgr()->get_srv_config())
                ->get_result_code() );
    CHK_FALSE( s1.raftServer->update_srv_config(*srv_config_with_aux(s1, 2, "a2")) );
    CHK_EQ( cmd_result_code::SERVER_IS_LEAVING,
            s1.raftServer->flip_learner_flag(2, true)->get_result_code() );
    CHK_EQ( last_idx, s1.raftServer->get_last_log_idx() );
    CHK_NULL( s1.fNet->getServerToJoin(s1.raftServer.get()).get() );

    // Once S3 has left, the same changes are accepted one at a time.
    CHK_Z( drain_and_commit(s1, members) );
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_Z( drain_and_commit(s1, members) );
    CHK_NULL( s1.raftServer->get_config()->get_server(3).get() );

    members = {&s1, &s2};
    CHK_TRUE( s1.raftServer->update_srv_config(*srv_config_with_aux(s1, 2, "a2")) );
    CHK_Z( commit_all(s1, members) );
    CHK_EQ( cmd_result_code::OK,
            s1.raftServer->flip_learner_flag(2, true)->get_result_code() );
    CHK_Z( commit_all(s1, members) );
    CHK_TRUE( s1.raftServer->add_srv(*s4.getTestMgr()->get_srv_config())
                  ->get_accepted() );

    return 0;
}

int follower_reconnect_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Follower 1 (server 2) requests reconnect.
    s2.raftServer->send_reconnect_request();
    s2.fNet->execReqResp();
    // Wait for reconnect timer.
    TestSuite::sleep_ms(3500, "wait for reconnect");

    // Now leader send heartbeat.
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    s1.fNet->execReqResp();

    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    // Append a message using separate thread.
    std::string test_msg = "test";
    ptr<buffer> msg = make_test_msg(test_msg);
    exec_args.setMsg(msg);
    exec_args.eaExecuter.invoke();

    // Wait for executer thread.
    TestSuite::sleep_ms(EXECUTOR_WAIT_MS);

    CHK_NULL( exec_args.getMsg().get() );
    // Packet for pre-commit.
    s1.fNet->execReqResp();
    // Packet for commit.
    s1.fNet->execReqResp();
    // Wait for bg commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Test message should be the same.
    uint64_t last_idx = s1.getTestSm()->last_commit_index();
    CHK_GT(last_idx, 0);
    ptr<buffer> buf = s1.getTestSm()->getData(last_idx);
    CHK_NONNULL( buf.get() );
    buf->pos(0);
    CHK_Z( memcmp(buf->data(), test_msg.data(), test_msg.size()) );

    // State machine should be identical.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );
    c.shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    return 0;
}

int reconnect_request_without_leader_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );
    CHK_TRUE( s1.raftServer->is_leader() );

    // A vote request of a higher term makes S1 a follower.
    ulong term = s1.raftServer->get_term();
    ptr<req_msg> vote_req = cs_new<req_msg>(term + 1,
                                            msg_type::request_vote_request,
                                            s2.myId,
                                            s1.myId,
                                            s1.raftServer->get_last_log_term(),
                                            s1.raftServer->get_last_log_idx(),
                                            s1.raftServer->get_committed_log_idx());
    bool accepted = false;
    CHK_Z( deliver_by_hand(s2, s1, vote_req, &accepted) );
    CHK_FALSE( s1.raftServer->is_leader() );
    size_t to_s2 = s1.fNet->getNumPendingReqs(s2.myEndpoint);
    size_t to_s3 = s1.fNet->getNumPendingReqs(s3.myEndpoint);
    s1.raftServer->send_reconnect_request();
    CHK_EQ( to_s2, s1.fNet->getNumPendingReqs(s2.myEndpoint) );
    CHK_EQ( to_s3, s1.fNet->getNumPendingReqs(s3.myEndpoint) );

    // After an election timeout, S1 is a candidate that knows no leader.
    // Its pre-votes are sent before the baseline is taken.
    s1.fTimer->invoke( timer_task_type::election_timer );
    CHK_EQ( -1, s1.raftServer->get_leader() );
    to_s2 = s1.fNet->getNumPendingReqs(s2.myEndpoint);
    to_s3 = s1.fNet->getNumPendingReqs(s3.myEndpoint);
    s1.raftServer->send_reconnect_request();
    CHK_EQ( to_s2, s1.fNet->getNumPendingReqs(s2.myEndpoint) );
    CHK_EQ( to_s3, s1.fNet->getNumPendingReqs(s3.myEndpoint) );

    return 0;
}

int reconnect_request_to_unknown_leader_test() {
    FakeCluster c(4);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    RaftPkg& s4 = c[4];
    std::vector<RaftPkg*>& pkgs = c.pkgs;
    std::vector<RaftPkg*> members = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( members ) );
    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_NULL( s2.raftServer->get_config()->get_server(s4.myId).get() );

    // S2 accepts an append from S4, which is not in its config, like a
    // follower that lags behind a membership change.
    CHK_NONNULL( s4.fNet->create_client(s2.myEndpoint).get() );
    ptr<req_msg> append_req = cs_new<req_msg>(s2.raftServer->get_term() + 1,
                                              msg_type::append_entries_request,
                                              s4.myId,
                                              s2.myId,
                                              s2.raftServer->get_last_log_term(),
                                              s2.raftServer->get_last_log_idx(),
                                              s2.raftServer->get_committed_log_idx());
    bool accepted = false;
    CHK_Z( deliver_by_hand(s4, s2, append_req, &accepted) );
    CHK_TRUE( accepted );
    CHK_EQ( s4.myId, s2.raftServer->get_leader() );

    size_t to_s1 = s2.fNet->getNumPendingReqs(s1.myEndpoint);
    size_t to_s3 = s2.fNet->getNumPendingReqs(s3.myEndpoint);
    s2.raftServer->send_reconnect_request();
    CHK_EQ( to_s1, s2.fNet->getNumPendingReqs(s1.myEndpoint) );
    CHK_EQ( to_s3, s2.fNet->getNumPendingReqs(s3.myEndpoint) );

    return 0;
}

int join_empty_node_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";
    CHK_Z( launch_servers( pkgs ) );

    // Organize group by using S1 and S2 only.
    CHK_Z( make_group( {&s1, &s2} ) );

    // Append a message using separate thread.
    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    for (size_t ii=0; ii<5; ++ii) {
        ptr<buffer> msg = make_test_msg("test" + std::to_string(ii));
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

    // Now add S3 to leader.
    s1.raftServer->add_srv( *(s3.getTestMgr()->get_srv_config()) );
    s1.fNet->execReqResp(); // join req/resp.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // S1 & S3: commit config.

    s1.fNet->execReqResp(); // req to S2 for new config.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // S2: commit config.

    // First heartbeat to S3, it will initiate snapshot transmission.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->execReqResp();

    // Send the entire snapshot.
    do {
        s1.fNet->execReqResp();
    } while (s3.raftServer->is_receiving_snapshot());

    // Configuration change.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->execReqResp(); // replication.
    s1.fNet->execReqResp(); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->execReqResp(); // replication.
    s1.fNet->execReqResp(); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.
    print_stats(pkgs);

    // State machine should be identical.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );

    // For S3, do not check pre-commit list.
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );
    c.shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    return 0;
}

static int async_handler(std::list<ulong>* idx_list,
                         ptr< cmd_result< ptr<buffer> > >& cmd_result,
                         cmd_result_code expected_code,
                         ptr<buffer>& result,
                         ptr<std::exception>& err)
{
    CHK_EQ( expected_code, cmd_result->get_result_code() );

    if (expected_code == cmd_result_code::OK) {
        result->pos(0);
        ulong idx = result->get_ulong();
        if (idx_list) {
            idx_list->push_back(idx);
        }

    } else {
        CHK_NULL( result.get() );
    }
    return 0;
}

int async_append_handler_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 10;

    // Append messages asynchronously.
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    for (size_t ii=0; ii<NUM; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = make_test_msg(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );

        handlers.push_back(ret);
    }

    // Packet for pre-commit.
    s1.fNet->execReqResp();
    // Packet for commit.
    s1.fNet->execReqResp();
    // Wait for bg commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // One more time to make sure.
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Now all async handlers should have result.
    std::list<ulong> idx_list;
    for (auto& entry: handlers) {
        ptr< cmd_result< ptr<buffer> > > result = entry;
        cmd_result< ptr<buffer> >::handler_type my_handler =
            std::bind( async_handler,
                       &idx_list,
                       result,
                       cmd_result_code::OK,
                       std::placeholders::_1,
                       std::placeholders::_2 );
        result->when_ready( my_handler );
    }

    // Check if all messages are committed.
    for (size_t ii=0; ii<NUM; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        uint64_t idx = s1.getTestSm()->isCommitted(test_msg);
        CHK_GT(idx, 0);
    }

    // State machine should be identical.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    return 0;
}

int tracked_write_committed_during_append_test(bool use_global_mgr) {
    reset_log_files();
    if (use_global_mgr) {
        nuraft_global_mgr::init();
    }
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    // Runs once, inside S1's `AppendLogs` callback of write B.
    std::function<int()> in_append_logs;
    int in_append_logs_rc = -1;
    cb_func::func_type cb = [&](cb_func::Type type, cb_func::Param* param) {
        if (type == cb_func::Type::AppendLogs && in_append_logs) {
            std::function<int()> func = std::move(in_append_logs);
            in_append_logs = nullptr;
            in_append_logs_rc = func();
        }
        return cb_default(type, param);
    };

    std::atomic<bool> got_a(false);
    EventAwaiter ea_a;
    std::atomic<bool> got_b(false);
    EventAwaiter ea_b;

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    TestSuite::GcFunc teardown([&]() {
        for (RaftPkg* pp: {&s2, &s3}) {
            if (pp->raftServer && pp->raftServer->is_state_machine_execution_paused()) {
                pp->raftServer->resume_state_machine_execution();
            }
        }
        for (RaftPkg* pp: pkgs) {
            if (pp->raftServer) pp->raftServer->shutdown();
        }
        f_base->destroy();
        if (use_global_mgr) {
            nuraft_global_mgr::shutdown();
        }
    });

    CHK_Z( launch_servers( pkgs, nullptr, false, cb ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.locking_method_type_ = raft_params::dual_mutex;
        param.return_method_ = raft_params::async_handler;
        param.track_peers_sm_commit_idx_ = true;
        pp->raftServer->update_params(param);
    }

    // S2 and S3 report their state machine commit index.
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_TRUE( s1.fNet->execReqResp() );
    ptr<peer> s2_peer = s1.fNet->getPeer(s1.raftServer.get(), s2.myId);
    ptr<peer> s3_peer = s1.fNet->getPeer(s1.raftServer.get(), s3.myId);
    CHK_NONNULL( s2_peer.get() );
    CHK_NONNULL( s3_peer.get() );
    CHK_GT( s2_peer->get_sm_committed_idx(), (uint64_t)0 );
    CHK_GT( s3_peer->get_sm_committed_idx(), (uint64_t)0 );

    // S2 and S3 apply nothing until both writes are committed, so their
    // reports move the notify target from below A straight to B.
    s2.raftServer->pause_state_machine_execution(COMMIT_TIMEOUT_SEC * 1000);
    s3.raftServer->pause_state_machine_execution(COMMIT_TIMEOUT_SEC * 1000);
    CHK_TRUE( s2.raftServer->is_state_machine_execution_paused() );
    CHK_TRUE( s3.raftServer->is_state_machine_execution_paused() );

    std::string test_msg = "test";
    ptr<buffer> msg_a = buffer::alloc(test_msg.size() + 1);
    msg_a->put(test_msg);
    ptr< cmd_result< ptr<buffer> > > ret_a =
        s1.raftServer->append_entries( {msg_a} );
    CHK_TRUE( ret_a->get_accepted() );
    ulong idx_a = s1.raftServer->get_last_log_idx();
    ulong idx_b = idx_a + 1;
    cmd_result< ptr<buffer> >::handler_type handler_a =
        [&](ptr<buffer>& result, ptr<std::exception>& err) {
            got_a = true;
            ea_a.invoke();
        };
    ret_a->when_ready( handler_a );

    in_append_logs = [&]() -> int {
        CHK_EQ( idx_b, s1.raftServer->get_last_log_idx() );

        // S2 and S3 store A and B and learn that B is committed.
        for (size_t ii = 0; ii < 5; ++ii) {
            if (s2.raftServer->get_target_committed_log_idx() == idx_b &&
                s3.raftServer->get_target_committed_log_idx() == idx_b) {
                break;
            }
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
            CHK_TRUE( s1.fNet->execReqResp() );
        }
        CHK_EQ( idx_b, s2.raftServer->get_target_committed_log_idx() );
        CHK_EQ( idx_b, s3.raftServer->get_target_committed_log_idx() );
        CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );
        CHK_EQ( idx_b, s1.raftServer->get_committed_log_idx() );
        CHK_FALSE( ret_a->has_result() );

        // S2 and S3 apply A and B, then report B.
        s2.raftServer->resume_state_machine_execution();
        s3.raftServer->resume_state_machine_execution();
        CHK_Z( wait_for_sm_exec({&s2, &s3}, COMMIT_TIMEOUT_SEC) );
        for (size_t ii = 0; ii < 3; ++ii) {
            if (s2_peer->get_sm_committed_idx() == idx_b &&
                s3_peer->get_sm_committed_idx() == idx_b) {
                break;
            }
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
            CHK_TRUE( s1.fNet->execReqResp() );
        }
        CHK_EQ( idx_b, s2_peer->get_sm_committed_idx() );
        CHK_EQ( idx_b, s3_peer->get_sm_committed_idx() );

        // The scan that returns A's result has passed B.
        ea_a.wait_ms(COMMIT_TIMEOUT_SEC * 1000);
        CHK_TRUE( got_a );
        return 0;
    };

    ptr<buffer> msg_b = buffer::alloc(test_msg.size() + 1);
    msg_b->put(test_msg);
    ptr< cmd_result< ptr<buffer> > > ret_b =
        s1.raftServer->append_entries( {msg_b} );
    CHK_Z( in_append_logs_rc );
    CHK_TRUE( ret_b->get_accepted() );
    cmd_result< ptr<buffer> >::handler_type handler_b =
        [&](ptr<buffer>& result, ptr<std::exception>& err) {
            got_b = true;
            ea_b.invoke();
        };
    ret_b->when_ready( handler_b );

    // Nothing is delivered from here on.
    ea_b.wait_ms(COMMIT_TIMEOUT_SEC * 1000);
    CHK_TRUE( got_b );
    CHK_EQ( cmd_result_code::OK, ret_b->get_result_code() );
    ptr<buffer> result_b = ret_b->get();
    CHK_NONNULL( result_b.get() );
    result_b->pos(0);
    buffer_serializer bs(result_b);
    CHK_EQ( idx_b, bs.get_u64() );

    return 0;
}

int async_write_committed_during_append_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    // S1 commits and applies the write inside its `AppendLogs` callback.
    ulong idx = 0;
    bool commit_in_append = false;
    int in_append_logs_rc = -1;
    auto commit_on_s1 = [&]() -> int {
        for (size_t ii = 0; ii < 3; ++ii) {
            if (s1.raftServer->get_target_committed_log_idx() == idx) {
                break;
            }
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
            CHK_TRUE( s1.fNet->execReqResp() );
        }
        CHK_EQ( idx, s1.raftServer->get_target_committed_log_idx() );
        CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );
        CHK_EQ( idx, s1.raftServer->get_committed_log_idx() );
        return 0;
    };
    cb_func::func_type cb = [&](cb_func::Type type, cb_func::Param* param) {
        if (type == cb_func::Type::AppendLogs && commit_in_append) {
            commit_in_append = false;
            in_append_logs_rc = commit_on_s1();
        }
        return cb_default(type, param);
    };

    TestSuite::GcFunc teardown([&]() {
        for (RaftPkg* pp: pkgs) {
            if (pp->raftServer) pp->raftServer->shutdown();
        }
        f_base->destroy();
    });

    CHK_Z( launch_servers( pkgs, nullptr, false, cb ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.locking_method_type_ = raft_params::dual_mutex;
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    idx = s1.raftServer->get_last_log_idx() + 1;
    std::string test_msg = "test";
    ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
    msg->put(test_msg);
    commit_in_append = true;
    ptr< cmd_result< ptr<buffer> > > ret =
        s1.raftServer->append_entries( {msg} );
    CHK_FALSE( commit_in_append );
    CHK_Z( in_append_logs_rc );
    CHK_TRUE( ret->get_accepted() );
    CHK_TRUE( ret->has_result() );
    CHK_EQ( cmd_result_code::OK, ret->get_result_code() );
    CHK_NONNULL( ret->get().get() );

    // Nothing holds the result once the client drops it.
    ret.reset();
    CHK_NULL( s1.getTestSm()->getHeldCommitResult(idx).get() );

    return 0;
}

// `mode` bit 0: S1 applies the write before its callback aborts it.
// Bit 1: with `track_peers_sm_commit_idx_`.
// Bit 2: the callback throws instead of returning `ReturnNull`.
int append_logs_abort_releases_result_test(int mode) {
    const bool commit_before_abort = mode & 1;
    const bool track_sm_commit = mode & 2;
    const bool throw_in_callback = mode & 4;
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    ulong idx = 0;
    // S1 commits and applies `idx`.
    auto commit_on_s1 = [&]() -> int {
        for (size_t ii = 0; ii < 3; ++ii) {
            if (s1.raftServer->get_target_committed_log_idx() == idx) {
                break;
            }
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
            CHK_TRUE( s1.fNet->execReqResp() );
        }
        CHK_EQ( idx, s1.raftServer->get_target_committed_log_idx() );
        CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );
        CHK_EQ( idx, s1.raftServer->get_committed_log_idx() );
        return 0;
    };

    // S1's `AppendLogs` callback of the write aborts it.
    bool abort_append = false;
    int in_append_logs_rc = -1;
    cb_func::func_type cb = [&](cb_func::Type type, cb_func::Param* param) {
        if (type == cb_func::Type::AppendLogs && abort_append) {
            abort_append = false;
            in_append_logs_rc = commit_before_abort ? commit_on_s1() : 0;
            if (throw_in_callback) {
                throw std::runtime_error("AppendLogs aborts the write");
            }
            return cb_func::ReturnCode::ReturnNull;
        }
        return cb_default(type, param);
    };

    TestSuite::GcFunc teardown([&]() {
        for (RaftPkg* pp: pkgs) {
            if (pp->raftServer) pp->raftServer->shutdown();
        }
        f_base->destroy();
    });

    CHK_Z( launch_servers( pkgs, nullptr, false, cb ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.locking_method_type_ = raft_params::dual_mutex;
        param.return_method_ = raft_params::blocking;
        param.track_peers_sm_commit_idx_ = track_sm_commit;
        pp->raftServer->update_params(param);
    }

    ptr<peer> s2_peer = s1.fNet->getPeer(s1.raftServer.get(), s2.myId);
    ptr<peer> s3_peer = s1.fNet->getPeer(s1.raftServer.get(), s3.myId);
    CHK_NONNULL( s2_peer.get() );
    CHK_NONNULL( s3_peer.get() );
    if (track_sm_commit) {
        // S2 and S3 report their state machine commit index, so that the
        // notify target stays below the write until they apply it.
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        CHK_TRUE( s1.fNet->execReqResp() );
        CHK_GT( s2_peer->get_sm_committed_idx(), (uint64_t)0 );
        CHK_GT( s3_peer->get_sm_committed_idx(), (uint64_t)0 );
    }

    idx = s1.raftServer->get_last_log_idx() + 1;
    std::string test_msg = "test";
    ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
    msg->put(test_msg);
    abort_append = true;
    ptr< cmd_result< ptr<buffer> > > ret;
    bool thrown = false;
    try {
        ret = s1.raftServer->append_entries( {msg} );
    } catch (const std::runtime_error&) {
        thrown = true;
    }
    CHK_FALSE( abort_append );
    CHK_Z( in_append_logs_rc );
    CHK_EQ( throw_in_callback, thrown );
    if (!throw_in_callback) {
        CHK_EQ( cmd_result_code::BAD_REQUEST, ret->get_result_code() );
    }
    if (!commit_before_abort) {
        CHK_Z( commit_on_s1() );
    }
    CHK_NONNULL( s1.getTestSm()->getData(idx).get() );

    if (track_sm_commit && !commit_before_abort) {
        // The commit keeps the result for the scan.
        CHK_NONNULL( s1.getTestSm()->getHeldCommitResult(idx).get() );

        // S2 and S3 apply the write and report it, so that the scan passes it.
        for (size_t ii = 0; ii < 3; ++ii) {
            if (s2.raftServer->get_target_committed_log_idx() == idx &&
                s3.raftServer->get_target_committed_log_idx() == idx) {
                break;
            }
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
            CHK_TRUE( s1.fNet->execReqResp() );
        }
        CHK_EQ( idx, s2.raftServer->get_target_committed_log_idx() );
        CHK_EQ( idx, s3.raftServer->get_target_committed_log_idx() );
        CHK_Z( wait_for_sm_exec({&s2, &s3}, COMMIT_TIMEOUT_SEC) );
        for (size_t ii = 0; ii < 3; ++ii) {
            if (s2_peer->get_sm_committed_idx() == idx &&
                s3_peer->get_sm_committed_idx() == idx) {
                break;
            }
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
            CHK_TRUE( s1.fNet->execReqResp() );
        }
        CHK_EQ( idx, s2_peer->get_sm_committed_idx() );
        CHK_EQ( idx, s3_peer->get_sm_committed_idx() );

        // The scan runs in S1's commit thread.
        TestSuite::Timer timer(COMMIT_TIMEOUT_SEC * 1000);
        while (s1.getTestSm()->getHeldCommitResult(idx) && !timer.timeout()) {
            TestSuite::sleep_ms(10);
        }
    }

    // Nobody waits for the result, so nothing holds it once it is erased.
    CHK_NULL( s1.getTestSm()->getHeldCommitResult(idx).get() );

    return 0;
}

int async_append_handler_cancel_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 10;

    // Append messages asynchronously.
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    for (size_t ii=0; ii<NUM; ++ii) {
        ptr<buffer> msg = make_test_msg("test" + std::to_string(ii));
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );

        handlers.push_back(ret);
    }

    // Make append request failed.
    s1.fNet->makeReqFail("S2");
    s1.fNet->makeReqFail("S3");

    // S2 initiates leader election.
    // Trigger election timer of S2.
    s2.dbgLog(" --- invoke election timer of S2 ---");
    s2.fTimer->invoke( timer_task_type::election_timer );
    // Send pre-vote requests, and probably rejected by S1 and S3.
    s2.fNet->execReqResp();

    // Trigger election timer of S3.
    s3.dbgLog(" --- invoke election timer of S3 ---");
    s3.fTimer->invoke( timer_task_type::election_timer );

    // Send pre-vote requests, it will be rejected by S1, accepted by S2.
    // As a part of resp handling, it will initiate vote request.
    s3.fNet->execReqResp();
    // Send vote requests, S3 will be elected as a leader.
    s3.fNet->execReqResp();
    // Wait for bg commit for configuration change.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Send new config as a new leader.
    s3.fNet->execReqResp();
    // Follow-up: commit.
    s3.fNet->execReqResp();
    // Wait for bg commit for configuration change.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Now all async handlers should have been cancelled.
    std::list<ulong> idx_list;
    for (auto& entry: handlers) {
        ptr< cmd_result< ptr<buffer> > > result = entry;
        cmd_result< ptr<buffer> >::handler_type my_handler =
            std::bind( async_handler,
                       &idx_list,
                       result,
                       cmd_result_code::CANCELLED,
                       std::placeholders::_1,
                       std::placeholders::_2 );
        result->when_ready( my_handler );
    }

    // Append message to the old leader should fail immediately.
    {
        ptr<buffer> msg = make_test_msg("test" + std::to_string(999));
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        auto fail_handler = [&](cmd_result< ptr<buffer> >& res,
                                ptr<std::exception>& exp) -> int {
            CHK_EQ( cmd_result_code::NOT_LEADER, res.get_result_code() );
            return 0;
        };
        ret->when_ready( fail_handler );
    }

    c.shutdown();

    return 0;
}

// A server that is stopping commits nothing, so the global commit worker must
// not take it again: it would spin, and its queue entry would keep the server
// alive.
int global_commit_worker_drops_stopped_server_test() {
    reset_log_files();
    nuraft_global_config g_config;
    g_config.num_commit_threads_ = 1;
    nuraft_global_mgr::init(g_config);
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();
    TestSuite::GcFunc teardown([&]() { nuraft_global_mgr::shutdown(); });

    std::weak_ptr<raft_server> weak_server;
    {
        RaftPkg s1(f_base, 1, "S1");
        std::vector<RaftPkg*> pkgs = {&s1};

        CHK_Z( launch_servers( pkgs ) );
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
        CHK_TRUE( s1.raftServer->is_leader() );
        weak_server = s1.raftServer;

        raft_params param = s1.raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        s1.raftServer->update_params(param);

        // Commit an entry that the paused state machine does not execute, so
        // the server still has commit work when it stops.
        s1.raftServer->pause_state_machine_execution();
        CHK_TRUE( append_one(s1, 4)->get_accepted() );
        CHK_GT( s1.raftServer->get_target_committed_log_idx(),
                s1.raftServer->get_committed_log_idx() );

        s1.raftServer->shutdown();

        // Resuming asks the worker for a commit, as any late wake-up does.
        s1.raftServer->resume_state_machine_execution();
        s1.raftServer.reset();
    }
    f_base->destroy();

    // The worker must have dropped its reference. With the server queued
    // again and again, it never does.
    wait_until( [&]() -> bool { return weak_server.expired(); }, 2000 );
    CHK_TRUE( weak_server.expired() );
    return 0;
}

// `mode` 0: the voters report last; 1: the leader applies last;
// 2: the leader applies last and two state machines are the quorum;
// 3: as 2, but S3 does not apply the entry, so S1 and S2 return it;
// 4: as 3, but the leader applies first, so S2's report returns it.
int global_commit_worker_result_test(size_t mode) {
    bool leader_applies_last = mode >= 1 && mode <= 3;
    bool s3_lags = mode >= 3;
    reset_log_files();
    nuraft_global_config g_config;
    g_config.num_commit_threads_ = 1;
    nuraft_global_mgr::init(g_config);
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";
    std::string s4_addr = "S4";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    RaftPkg s4(f_base, 4, s4_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    std::atomic<bool> got_result(false);
    EventAwaiter ea_result;

    TestSuite::GcFunc teardown([&]() {
        if (s1.raftServer && s1.raftServer->is_state_machine_execution_paused()) {
            s1.raftServer->resume_state_machine_execution();
        }
        if (s3.raftServer && s3.raftServer->is_state_machine_execution_paused()) {
            s3.raftServer->resume_state_machine_execution();
        }
        for (RaftPkg* pp: pkgs) {
            if (pp->raftServer) pp->raftServer->shutdown();
        }
        if (s4.raftServer) s4.raftServer->shutdown();
        f_base->destroy();
        nuraft_global_mgr::shutdown();
    });

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // S4: a single-node cluster served by the same commit worker.
    CHK_Z( launch_servers( {&s4} ) );
    CHK_Z( wait_for_sm_exec({&s4}, COMMIT_TIMEOUT_SEC) );
    CHK_TRUE( s4.raftServer->is_leader() );
    raft_params s4_param = s4.raftServer->get_current_params();
    s4_param.return_method_ = raft_params::async_handler;
    s4.raftServer->update_params(s4_param);

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.track_peers_sm_commit_idx_ = true;
        if (mode >= 2) {
            param.custom_commit_quorum_size_ = 2;
        }
        pp->raftServer->update_params(param);
    }

    // S2 and S3 report their state machine commit index.
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_TRUE( s1.fNet->execReqResp() );
    ptr<peer> s2_peer = s1.fNet->getPeer(s1.raftServer.get(), s2.myId);
    ptr<peer> s3_peer = s1.fNet->getPeer(s1.raftServer.get(), s3.myId);
    CHK_NONNULL( s2_peer.get() );
    CHK_NONNULL( s3_peer.get() );
    CHK_GT( s2_peer->get_sm_committed_idx(), (uint64_t)0 );
    CHK_GT( s3_peer->get_sm_committed_idx(), (uint64_t)0 );
    ulong committed_idx = s1.raftServer->get_committed_log_idx();

    if (leader_applies_last) {
        s1.raftServer->pause_state_machine_execution(COMMIT_TIMEOUT_SEC * 1000);
        CHK_TRUE( s1.raftServer->is_state_machine_execution_paused() );
    }
    if (s3_lags) {
        // S3 keeps answering, but its state machine does not apply the entry.
        s3.raftServer->pause_state_machine_execution(COMMIT_TIMEOUT_SEC * 1000);
        CHK_TRUE( s3.raftServer->is_state_machine_execution_paused() );
    }

    std::string test_msg = "test";
    ptr<buffer> msg = make_test_msg(test_msg);
    ptr< cmd_result< ptr<buffer> > > ret =
        s1.raftServer->append_entries( {msg} );
    CHK_TRUE( ret->get_accepted() );
    ulong idx = s1.raftServer->get_last_log_idx();
    CHK_EQ( committed_idx + 1, idx );
    cmd_result< ptr<buffer> >::handler_type handler =
        [&](ptr<buffer>& result, ptr<std::exception>& err) {
            got_result = true;
            ea_result.invoke();
        };
    ret->when_ready( handler );

    // With one commit worker, S4's commit runs after the work queued
    // before it.
    auto fence_commit_worker = [&]() -> int {
        ptr<buffer> s4_msg = buffer::alloc(test_msg.size() + 1);
        s4_msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > s4_ret =
            s4.raftServer->append_entries( {s4_msg} );
        CHK_TRUE( s4_ret->get_accepted() );
        CHK_EQ( s4.raftServer->get_last_log_idx(),
                s4.raftServer->get_target_committed_log_idx() );
        CHK_Z( wait_for_sm_exec({&s4}, COMMIT_TIMEOUT_SEC) );
        return 0;
    };

    // S2 and S3 store the entry, and S1 commits it.
    CHK_TRUE( s1.fNet->execReqResp() );
    CHK_EQ( idx, s1.raftServer->get_target_committed_log_idx() );

    if (!leader_applies_last) {
        CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );
        CHK_EQ( idx, s1.raftServer->get_committed_log_idx() );
        // S1's pass, and the notify scan after it, are over.
        CHK_Z( fence_commit_worker() );
        CHK_FALSE( ret->has_result() );
    }

    // S2 (and S3, unless it lags) apply the entry and report it.
    CHK_TRUE( s1.fNet->execReqResp() );
    if (s3_lags) {
        CHK_Z( wait_for_sm_exec({&s2}, COMMIT_TIMEOUT_SEC) );
    } else {
        CHK_Z( wait_for_sm_exec({&s2, &s3}, COMMIT_TIMEOUT_SEC) );
    }
    for (size_t ii = 0; ii < 3; ++ii) {
        if (s2_peer->get_sm_committed_idx() == idx &&
            (s3_lags || s3_peer->get_sm_committed_idx() == idx)) {
            break;
        }
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        CHK_TRUE( s1.fNet->execReqResp() );
    }
    CHK_EQ( idx, s2_peer->get_sm_committed_idx() );
    if (s3_lags) {
        // S3 is in the list, behind the entry.
        CHK_GT( s3_peer->get_sm_committed_idx(), (uint64_t)0 );
        CHK_GT( idx, s3_peer->get_sm_committed_idx() );
    } else {
        CHK_EQ( idx, s3_peer->get_sm_committed_idx() );
    }

    if (leader_applies_last) {
        // The requests S1 queued while paused are served before S4's
        // commit, so none of them can start S1's pass.
        CHK_Z( fence_commit_worker() );

        CHK_EQ( idx - 1, s1.raftServer->get_committed_log_idx() );
        CHK_FALSE( ret->has_result() );
        s1.raftServer->resume_state_machine_execution();
        CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );
    }

    // Nothing is delivered from here on: the commit worker alone must
    // return the result.
    ea_result.wait_ms(COMMIT_TIMEOUT_SEC * 1000);
    CHK_TRUE( got_result );
    CHK_EQ( cmd_result_code::OK, ret->get_result_code() );
    // The leader's state machine returns the log index.
    ptr<buffer> result = ret->get();
    CHK_NONNULL( result.get() );
    buffer_serializer bs(result);
    CHK_EQ( idx, bs.get_u64() );
    if (s3_lags) {
        // Returned by S1 and S2 alone.
        CHK_GT( idx, s3.raftServer->get_committed_log_idx() );
    }

    return 0;
}

int apply_config_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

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

    // Make S3 offline.
    s3.fNet->goesOffline();

    // Append some logs.
    const size_t NUM = 10;
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    for (size_t ii=0; ii<NUM; ++ii) {
        ptr<buffer> msg = make_test_msg("test" + std::to_string(ii));
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );

        handlers.push_back(ret);
    }

    // Packet for pre-commit.
    s1.fNet->execReqResp();
    // Packet for commit.
    s1.fNet->execReqResp();
    // Wait for bg commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // One more time to make sure.
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // All handlers should be OK.
    for (auto& entry: handlers) {
        CHK_TRUE( entry->has_result() );
        CHK_EQ( cmd_result_code::OK, entry->get_result_code() );
    }

    // Add S4.
    std::string s4_addr = "S4";
    RaftPkg s4(c.f_base, 4, s4_addr);
    CHK_Z( launch_servers( {&s4} ) );

    // Add to leader.
    s1.raftServer->add_srv( *(s4.getTestMgr()->get_srv_config()) );

    // Join req/resp.
    s1.fNet->execReqResp();
    // Add new server, notify existing peers.
    // After getting response, it will make configuration commit.
    s1.fNet->execReqResp();
    // Notify new commit.
    s1.fNet->execReqResp();
    // Wait for bg commit for configuration change.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Now heartbeat to new node is enabled.

    // Heartbeat.
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    // Heartbeat req/resp, to finish the catch-up phase.
    s1.fNet->execReqResp();
    // Need one-more req/resp.
    s1.fNet->execReqResp();
    // Wait for bg commit for new node.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Set the priority of S3 to 85.
    CHK_EQ( s1.raftServer->set_priority(3, 85), raft_server::PrioritySetResult::SET );
    // Send priority change reqs.
    s1.fNet->execReqResp();
    // Send reqs again for commit.
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Set the priority of S4 to 100.
    CHK_EQ( s1.raftServer->set_priority(4, 100), raft_server::PrioritySetResult::SET );
    // Send priority change reqs.
    s1.fNet->execReqResp();
    // Send reqs again for commit.
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Remove S2.
    s1.raftServer->remove_srv( s2.getTestMgr()->get_srv_config()->get_id() );

    // Leave req/resp.
    s1.fNet->execReqResp();
    // Leave done, notify to peers.
    s1.fNet->execReqResp();
    // Notify new commit.
    s1.fNet->execReqResp();
    // Wait for bg commit for configuration change.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Heartbeat.
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    print_stats(pkgs);

    // Shutdown S3, and do offline replay of pending configs.

    std::string err_msg;
    {   // NULL argument should fail.
        ptr<log_entry> le;
        ptr<state_mgr> smgr;
        CHK_FALSE( raft_server::apply_config_log_entry( le, smgr, err_msg ) );
    }

    size_t last_s3_commit = s3.sm->last_commit_index();
    ptr<log_store> s1_log_store = s1.sMgr->load_log_store();
    size_t last_log_idx = s1_log_store->next_slot() - 1;

    s3.raftServer->shutdown();
    for (size_t ii=last_s3_commit+1; ii<=last_log_idx; ++ii) {
        ptr<log_entry> le = s1_log_store->entry_at(ii);
        bool expected_ok = (le->get_val_type() == log_val_type::conf);

        bool ret_ok = raft_server::apply_config_log_entry(le, s3.sMgr, err_msg);
        CHK_EQ(expected_ok, ret_ok);
    }

    // S3 and S1 (leader) should have exactly the same config.
    ptr<cluster_config> s1_conf = s1.sMgr->load_config();
    ptr<cluster_config> s3_conf = s3.sMgr->load_config();
    ptr<buffer> s1_conf_buf = s1_conf->serialize();
    ptr<buffer> s3_conf_buf = s3_conf->serialize();
    CHK_EQ( s1_conf_buf->size(), s3_conf_buf->size() );
    CHK_Z( memcmp( s1_conf_buf->data_begin(),
                   s3_conf_buf->data_begin(),
                   s1_conf_buf->size() ) );
    s4.raftServer->shutdown();

    return 0;
}

int custom_term_counter_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    auto custom_term = [](ulong cur_term) -> ulong {
        // Increase by 10.
        return (cur_term / 10) + 10;
    };
    for (RaftPkg* rp: pkgs) {
        rp->raftServer->set_inc_term_func(custom_term);
    }

    // Trigger election timer of S2.
    s2.dbgLog(" --- invoke election timer of S2 ---");
    s2.fTimer->invoke( timer_task_type::election_timer );
    // Send pre-vote requests, and probably rejected by S1 and S3.
    s2.fNet->execReqResp();

    // Trigger election timer of S3.
    s3.dbgLog(" --- invoke election timer of S3 ---");
    s3.fTimer->invoke( timer_task_type::election_timer );

    // Send pre-vote requests, it will be rejected by S1, accepted by S2.
    // As a part of resp handling, it will initiate vote request.
    s3.fNet->execReqResp();
    // Send vote requests, S3 will be elected as a leader.
    s3.fNet->execReqResp();
    // Wait for bg commit for configuration change.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Send new config as a new leader.
    s3.fNet->execReqResp();
    // Follow-up: commit.
    s3.fNet->execReqResp();
    // Wait for bg commit for configuration change.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    CHK_FALSE( s1.raftServer->is_leader() );
    CHK_FALSE( s2.raftServer->is_leader() );
    CHK_TRUE( s3.raftServer->is_leader() );

    // Check S3's term. It should be 10.
    CHK_EQ( 10, s3.raftServer->get_term() );

    return 0;
}

int config_log_replay_test() {
    FakeCluster c(4);
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    RaftPkg& s4 = c[4];

    removed_servers.clear();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";
    std::string s4_addr = "S4";

    std::vector<RaftPkg*>& pkgs = c.pkgs;
    std::vector<RaftPkg*> pkgs_123 = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 10000;
        param.reserved_log_items_ = 10000;
        param.log_sync_stop_gap_ = 10000;
        param.max_append_size_ = 100;
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 10;

    for (auto ss: {&s2, &s3}) {
        // Add each server.
        s1.raftServer->add_srv( *(ss->getTestMgr()->get_srv_config()) );
        for (size_t ii = 0; ii < NUM; ++ii) {
            s1.fNet->execReqResp();
        }
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

        // A few heartbeats.
        for (size_t ii = 0; ii < NUM; ++ii) {
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
            for (size_t jj = 0; jj < 3; ++jj) {
                s1.fNet->execReqResp();
            }
        }
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

        // Append a few logs.
        std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
        for (size_t ii=0; ii<NUM; ++ii) {
            ptr<buffer> msg = make_test_msg("test" + std::to_string(ii));
            ptr< cmd_result< ptr<buffer> > > ret =
                s1.raftServer->append_entries( {msg} );

            CHK_TRUE( ret->get_accepted() );

            handlers.push_back(ret);
        }

        for (size_t ii = 0; ii < NUM; ++ii) {
            s1.fNet->execReqResp();
        }
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

        // All handlers should be OK.
        for (auto& entry: handlers) {
            CHK_TRUE( entry->has_result() );
            CHK_EQ( cmd_result_code::OK, entry->get_result_code() );
        }
    }

    // S1-3 should have the same data.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    // Remember the log index of S4.
    uint64_t last_committed_index = s4.raftServer->get_committed_log_idx();

    // Also remember the last config of the leader.
    uint64_t last_config_index = s1.raftServer->get_config()->get_log_idx();

    {   // Reduce the batch size of the leader.
        raft_params param = s1.raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.max_append_size_ = 1;
        s1.raftServer->update_params(param);
    }

    // Add S4 to S1, and do log catch-up until the last config index.
    s1.raftServer->add_srv( *(s4.getTestMgr()->get_srv_config()) );
    for (size_t ii = 0; ii < 3; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Send just one heartbeat (so as not to reach the config index).
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    for (size_t jj = 0; jj < 3; ++jj) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Now stop S4 and rollback state machine.
    s4.raftServer->shutdown();
    TestSuite::_msgt("truncate");
    s4.getTestSm()->truncateData(last_committed_index);
    launch_servers({&s4}, nullptr, true);

    // Send heartbeat.
    for (size_t ii = 0; ii < NUM * 100; ++ii) {
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        for (size_t jj = 0; jj < 3; ++jj) {
            s1.fNet->execReqResp();
        }

        uint64_t s4_idx = s4.raftServer->get_last_log_idx();
        if (s4_idx >= last_config_index) {
            break;
        }
    }

    // Remove server shouldn't have happened.
    CHK_Z(removed_servers.size());

    // More heartbeats.
    for (size_t ii = 0; ii < NUM; ++ii) {
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        for (size_t jj = 0; jj < 3; ++jj) {
            s1.fNet->execReqResp();
        }
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Confirm the data consistency.
    CHK_OK( s4.getTestSm()->isSame( *s1.getTestSm() ) );

    // S4 should have all peer info.
    std::vector<ptr<srv_config>> configs_out;
    s4.raftServer->get_srv_config_all(configs_out);
    CHK_EQ(pkgs.size(), configs_out.size());

    return 0;
}

int full_consensus_synth_test() {
    FakeCluster c(5);
    RaftPkg& s1 = c[1];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";
    std::string s4_addr = "S4";
    std::string s5_addr = "S5";

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.use_full_consensus_among_healthy_members_ = true;
        param.leadership_expiry_ = -1; // Leadership never expires.
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 10;

    // Append messages asynchronously.
    auto append_msg = [&]() {
        std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
        for (size_t ii=0; ii<NUM; ++ii) {
            ptr<buffer> msg = make_test_msg("test" + std::to_string(ii));
            ptr< cmd_result< ptr<buffer> > > ret =
                s1.raftServer->append_entries( {msg} );

            CHK_TRUE( ret->get_accepted() );

            handlers.push_back(ret);
        }
        return 0;
    };
    append_msg();

    // Send messages to S2-4 only.
    for (size_t ii = 0; ii < NUM; ++ii) {
        for (auto addr: {s2_addr, s3_addr, s4_addr}) {
            s1.fNet->execReqResp(addr);
        }
    }
    // Wait for bg commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Above messages shouldn't be committed, as S5 is still considered healthy,
    // and it needs the consensus from all members.
    CHK_GT( s1.raftServer->get_last_log_idx(),
            s1.raftServer->get_target_committed_log_idx() );

    // Set short heartbeat.
    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.heart_beat_interval_ = 10;
        pp->raftServer->update_params(param);
    }

    // Mimic 25 heartbeats (S2-4 only).
    for (size_t ii = 0; ii < 25; ++ii) {
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        for (auto addr: {s2_addr, s3_addr, s4_addr}) {
            s1.fNet->execReqResp(addr);
            s1.fNet->execReqResp(addr);
        }
        TestSuite::sleep_ms(10);
    }

    // Now above messages should be committed, as S5 is unhealthy.
    CHK_EQ( s1.raftServer->get_last_log_idx(),
            s1.raftServer->get_target_committed_log_idx() );

    // Mimic 25 heartbeats (S2 only).
    for (size_t ii = 0; ii < 25; ++ii) {
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        for (auto addr: {s2_addr}) {
            s1.fNet->execReqResp(addr);
            s1.fNet->execReqResp(addr);
        }
        TestSuite::sleep_ms(10);
    }

    // Append entries.
    append_msg();

    // Send messages to S2 only.
    for (size_t ii = 0; ii < NUM; ++ii) {
        for (auto addr: {s2_addr}) {
            s1.fNet->execReqResp(addr);
        }
    }

    // Commit shouldn't happen.
    CHK_GT( s1.raftServer->get_last_log_idx(),
            s1.raftServer->get_target_committed_log_idx() );

    c.shutdown();

    return 0;
}

int tracked_result_handler_writes_test(bool global_worker) {
    reset_log_files();
    if (global_worker) {
        nuraft_global_config g_config;
        g_config.num_commit_threads_ = 1;
        nuraft_global_mgr::init(g_config);
    }
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();
    std::string s1_addr = "S1";
    RaftPkg s1(f_base, 1, s1_addr);

    auto append = [&](const std::string& str) {
        ptr<buffer> msg = buffer::alloc(str.size() + 1);
        msg->put(str);
        return s1.raftServer->append_entries( {msg} );
    };
    ptr< cmd_result< ptr<buffer> > > ret_other;
    ptr< cmd_result< ptr<buffer> > > ret_own;
    std::atomic<bool> other_returned(false);
    std::atomic<bool> handler_done(false);
    EventAwaiter ea_other_returned;
    EventAwaiter ea_handler_done;
    EventAwaiter ea_own_result;
    std::thread writer;

    TestSuite::GcFunc teardown([&]() {
        // After `shutdown`, no handler starts the writer.
        if (s1.raftServer) s1.raftServer->shutdown();
        if (writer.joinable()) writer.join();
        f_base->destroy();
        if (global_worker) nuraft_global_mgr::shutdown();
    });

    CHK_Z( launch_servers( {&s1} ) );
    CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );
    CHK_TRUE( s1.raftServer->is_leader() );
    raft_params param = s1.raftServer->get_current_params();
    param.return_method_ = raft_params::async_handler;
    param.track_peers_sm_commit_idx_ = true;
    s1.raftServer->update_params(param);

    // Paused, so that the handler is installed before the result is set.
    s1.raftServer->pause_state_machine_execution(COMMIT_TIMEOUT_SEC * 1000);
    CHK_TRUE( s1.raftServer->is_state_machine_execution_paused() );
    ptr< cmd_result< ptr<buffer> > > ret = append("first");
    CHK_TRUE( ret->get_accepted() );
    CHK_FALSE( ret->has_result() );

    ret->when_ready([&](ptr<buffer>& result, ptr<std::exception>& err) {
        if (err) return;
        // Another thread writes to S1 while this handler runs.
        writer = std::thread([&]() {
            ret_other = append("other");
            other_returned = true;
            ea_other_returned.invoke();
        });
        ea_other_returned.wait_ms(COMMIT_TIMEOUT_SEC * 1000);
        if (other_returned) {
            // The handler itself writes to S1 (would never return if the
            // other write could not).
            ret_own = append("own");
            ret_own->when_ready([&](ptr<buffer>& r, ptr<std::exception>& e) {
                ea_own_result.invoke();
            });
        }
        handler_done = true;
        ea_handler_done.invoke();
    });

    s1.raftServer->resume_state_machine_execution();
    CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );

    ea_handler_done.wait_ms(2 * COMMIT_TIMEOUT_SEC * 1000);
    CHK_TRUE( handler_done );
    CHK_EQ( cmd_result_code::OK, ret->get_result_code() );
    CHK_TRUE( other_returned );
    CHK_TRUE( ret_other->get_accepted() );
    CHK_NONNULL( ret_own.get() );
    CHK_TRUE( ret_own->get_accepted() );

    // The thread that ran the handler is not stuck: both writes get a result.
    ea_own_result.wait_ms(COMMIT_TIMEOUT_SEC * 1000);
    CHK_TRUE( ret_own->has_result() );
    CHK_EQ( cmd_result_code::OK, ret_own->get_result_code() );
    CHK_TRUE( ret_other->has_result() );
    CHK_EQ( cmd_result_code::OK, ret_other->get_result_code() );
    return 0;
}

int shutdown_waits_for_tracked_result_handler_test() {
    reset_log_files();
    nuraft_global_config g_config;
    g_config.num_commit_threads_ = 1;
    nuraft_global_mgr::init(g_config);
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();
    std::string s1_addr = "S1";
    RaftPkg s1(f_base, 1, s1_addr);

    auto append = [&](const std::string& str) {
        ptr<buffer> msg = buffer::alloc(str.size() + 1);
        msg->put(str);
        return s1.raftServer->append_entries( {msg} );
    };
    std::atomic<bool> handler_started(false);
    std::atomic<bool> dropped(false);
    std::atomic<bool> woken_by_drop(false);
    std::atomic<bool> handler_done(false);
    EventAwaiter ea_handler_started;
    EventAwaiter ea_dropped;
    bool s1_stopped = false;

    TestSuite::GcFunc teardown([&]() {
        ea_dropped.invoke();
        if (s1.raftServer && !s1_stopped) s1.raftServer->shutdown();
        f_base->destroy();
        nuraft_global_mgr::shutdown();
    });

    CHK_Z( launch_servers( {&s1} ) );
    CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );
    CHK_TRUE( s1.raftServer->is_leader() );
    raft_params param = s1.raftServer->get_current_params();
    param.return_method_ = raft_params::async_handler;
    param.track_peers_sm_commit_idx_ = true;
    s1.raftServer->update_params(param);

    // Paused, so that the handler is installed before the result is set.
    s1.raftServer->pause_state_machine_execution(COMMIT_TIMEOUT_SEC * 1000);
    CHK_TRUE( s1.raftServer->is_state_machine_execution_paused() );
    ptr< cmd_result< ptr<buffer> > > ret = append("first");
    CHK_TRUE( ret->get_accepted() );
    CHK_FALSE( ret->has_result() );

    ret->when_ready([&](ptr<buffer>& result, ptr<std::exception>& err) {
        if (err) return;
        handler_started = true;
        ea_handler_started.invoke();
        // Held until the drop in `shutdown`, then long enough that a
        // `shutdown` that does not wait for it returns first.
        ea_dropped.wait_ms(COMMIT_TIMEOUT_SEC * 1000);
        woken_by_drop = dropped.load();
        TestSuite::sleep_ms(200);
        handler_done = true;
    });

    s1.raftServer->resume_state_machine_execution();
    CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );

    ea_handler_started.wait_ms(COMMIT_TIMEOUT_SEC * 1000);
    CHK_TRUE( handler_started );

    // Pending until `shutdown` drops it: the only commit worker is running
    // the handler.
    ptr< cmd_result< ptr<buffer> > > ret_pending = append("pending");
    CHK_TRUE( ret_pending->get_accepted() );
    CHK_FALSE( ret_pending->has_result() );
    ret_pending->when_ready([&](ptr<buffer>& r, ptr<std::exception>& e) {
        dropped = true;
        ea_dropped.invoke();
    });

    s1.raftServer->shutdown();
    s1_stopped = true;
    bool done_at_return = handler_done;
    CHK_TRUE( done_at_return );
    CHK_TRUE( woken_by_drop );
    CHK_EQ( cmd_result_code::OK, ret->get_result_code() );
    CHK_EQ( cmd_result_code::CANCELLED, ret_pending->get_result_code() );
    return 0;
}

int shutdown_cancels_tracked_result_handler_write_test() {
    reset_log_files();
    nuraft_global_config g_config;
    g_config.num_commit_threads_ = 1;
    nuraft_global_mgr::init(g_config);
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();
    std::string s1_addr = "S1";
    RaftPkg s1(f_base, 1, s1_addr);

    auto append = [&](const std::string& str) {
        ptr<buffer> msg = buffer::alloc(str.size() + 1);
        msg->put(str);
        return s1.raftServer->append_entries( {msg} );
    };
    ptr< cmd_result< ptr<buffer> > > ret_pending;
    ptr< cmd_result< ptr<buffer> > > ret_own;
    std::atomic<bool> hook_armed(false);
    std::atomic<bool> in_window(false);
    std::atomic<bool> dropped(false);
    std::atomic<bool> released_by_drop(false);
    std::atomic<bool> writer_done(false);
    EventAwaiter ea_in_window;
    EventAwaiter ea_dropped;
    EventAwaiter ea_writer_done;
    std::thread writer;
    bool s1_stopped = false;

    // Holds the armed write before its log append, so before its result is
    // registered, until `shutdown` has dropped the pending results.
    auto hold_write = [&](cb_func::Type t, cb_func::Param* p) -> cb_func::ReturnCode {
        if (t == cb_func::Type::PreAppendLogLeader && hook_armed.exchange(false)) {
            in_window = true;
            ea_in_window.invoke();
            ea_dropped.wait_ms(COMMIT_TIMEOUT_SEC * 1000);
            released_by_drop = dropped.load();
        }
        return cb_default(t, p);
    };

    TestSuite::GcFunc teardown([&]() {
        ea_dropped.invoke();
        // After `shutdown`, no handler starts the writer.
        if (s1.raftServer && !s1_stopped) s1.raftServer->shutdown();
        if (writer.joinable()) writer.join();
        f_base->destroy();
        nuraft_global_mgr::shutdown();
    });

    CHK_Z( launch_servers( {&s1}, nullptr, false, hold_write ) );
    CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );
    CHK_TRUE( s1.raftServer->is_leader() );
    raft_params param = s1.raftServer->get_current_params();
    param.return_method_ = raft_params::async_handler;
    param.track_peers_sm_commit_idx_ = true;
    s1.raftServer->update_params(param);

    // Paused, so that the handler is installed before the result is set.
    s1.raftServer->pause_state_machine_execution(COMMIT_TIMEOUT_SEC * 1000);
    CHK_TRUE( s1.raftServer->is_state_machine_execution_paused() );
    ptr< cmd_result< ptr<buffer> > > ret = append("first");
    CHK_TRUE( ret->get_accepted() );
    CHK_FALSE( ret->has_result() );

    ret->when_ready([&](ptr<buffer>& result, ptr<std::exception>& err) {
        if (err) return;
        // The writes run in another thread, so that a server where a handler
        // cannot write fails this test instead of hanging it.
        writer = std::thread([&]() {
            // Pending until `shutdown` drops it: the only commit worker is
            // running this handler.
            ret_pending = append("pending");
            ret_pending->when_ready([&](ptr<buffer>& r, ptr<std::exception>& e) {
                dropped = true;
                ea_dropped.invoke();
            });
            hook_armed = true;
            ret_own = append("own");
            writer_done = true;
            ea_writer_done.invoke();
        });
        ea_writer_done.wait_ms(2 * COMMIT_TIMEOUT_SEC * 1000);
    });

    // No `wait_for_sm_exec` here: it would also wait for the writes of the
    // handler, which the worker commits only after the hook timed out.
    s1.raftServer->resume_state_machine_execution();
    ea_in_window.wait_ms(COMMIT_TIMEOUT_SEC * 1000);
    CHK_TRUE( in_window );

    s1.raftServer->shutdown();
    s1_stopped = true;
    CHK_TRUE( writer_done );
    CHK_TRUE( released_by_drop );
    CHK_TRUE( ret_pending->has_result() );
    CHK_EQ( cmd_result_code::CANCELLED, ret_pending->get_result_code() );
    CHK_NONNULL( ret_own.get() );
    CHK_TRUE( ret_own->get_accepted() );
    // It reaches the registration after the drop, and no pass runs after
    // `stopping_`.
    CHK_TRUE( ret_own->has_result() );
    CHK_EQ( cmd_result_code::CANCELLED, ret_own->get_result_code() );
    return 0;
}

int tracked_result_handler_holds_one_worker_test() {
    reset_log_files();
    nuraft_global_config g_config;
    g_config.num_commit_threads_ = 2;
    nuraft_global_mgr::init(g_config);
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();
    std::string s1_addr = "S1";
    RaftPkg s1(f_base, 1, s1_addr);

    auto append = [&](const std::string& str) {
        ptr<buffer> msg = buffer::alloc(str.size() + 1);
        msg->put(str);
        return s1.raftServer->append_entries( {msg} );
    };
    std::atomic<bool> handler_started(false);
    EventAwaiter ea_handler_started;
    EventAwaiter ea_release;
    EventAwaiter ea_second_result;

    TestSuite::GcFunc teardown([&]() {
        ea_release.invoke();
        if (s1.raftServer) s1.raftServer->shutdown();
        f_base->destroy();
        nuraft_global_mgr::shutdown();
    });

    CHK_Z( launch_servers( {&s1} ) );
    CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );
    CHK_TRUE( s1.raftServer->is_leader() );
    raft_params param = s1.raftServer->get_current_params();
    param.return_method_ = raft_params::async_handler;
    param.track_peers_sm_commit_idx_ = true;
    s1.raftServer->update_params(param);

    // Paused, so that the handler is installed before the result is set.
    s1.raftServer->pause_state_machine_execution(COMMIT_TIMEOUT_SEC * 1000);
    CHK_TRUE( s1.raftServer->is_state_machine_execution_paused() );
    ptr< cmd_result< ptr<buffer> > > ret = append("first");
    CHK_TRUE( ret->get_accepted() );
    CHK_FALSE( ret->has_result() );

    ret->when_ready([&](ptr<buffer>& result, ptr<std::exception>& err) {
        if (err) return;
        handler_started = true;
        ea_handler_started.invoke();
        ea_release.wait_ms(2 * COMMIT_TIMEOUT_SEC * 1000);
    });

    s1.raftServer->resume_state_machine_execution();
    CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );

    ea_handler_started.wait_ms(COMMIT_TIMEOUT_SEC * 1000);
    CHK_TRUE( handler_started );

    // The other worker commits this write while the handler runs, and its
    // result waits for the running scan.
    ptr< cmd_result< ptr<buffer> > > ret2 = append("second");
    CHK_TRUE( ret2->get_accepted() );
    ret2->when_ready([&](ptr<buffer>& r, ptr<std::exception>& e) {
        ea_second_result.invoke();
    });
    CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );
    CHK_FALSE( ret2->has_result() );

    ea_release.invoke();
    ea_second_result.wait_ms(COMMIT_TIMEOUT_SEC * 1000);
    CHK_TRUE( ret2->has_result() );
    CHK_EQ( cmd_result_code::OK, ret2->get_result_code() );
    CHK_EQ( cmd_result_code::OK, ret->get_result_code() );
    return 0;
}

int extended_append_entries_api_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.leadership_expiry_ = -1; // Leadership never expires.
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 10;

    uint64_t cur_term = s1.raftServer->get_term();
    uint64_t last_log_idx = s1.raftServer->get_last_log_idx();
    void* context = static_cast< void * >(&s1);

    uint64_t num_cb_invoked = 0;
    uint64_t num_log_idx_mismatch = 0;
    uint64_t num_context_mismatch = 0;
    auto ext_callback = [&](const raft_server::req_ext_cb_params& params) {
        if ( last_log_idx + 1 != params.log_idx ||
             cur_term != params.log_term ) {
            num_log_idx_mismatch++;
        }

        if (context != params.context) { ++num_context_mismatch; }

        last_log_idx++;
        num_cb_invoked++;
    };

    auto append_msg = [&](uint64_t exp_term, bool exp_accepted) {
        std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
        for (size_t ii=0; ii<NUM; ++ii) {
            ptr<buffer> msg = make_test_msg("test" + std::to_string(ii));

            raft_server::req_ext_params ext_params;
            ext_params.expected_term_ = exp_term;
            ext_params.after_precommit_ = ext_callback;
            ext_params.context_ = context;

            ptr< cmd_result< ptr<buffer> > > ret =
                s1.raftServer->append_entries_ext( {msg}, ext_params );

            CHK_EQ( exp_accepted, ret->get_accepted() );

            handlers.push_back(ret);
        }
        return 0;
    };

    // Append messages with different expected term.
    CHK_Z( append_msg(cur_term + 1, false) );

    // Callback should not have been invoked.
    CHK_Z( num_cb_invoked );

    // Append messages with correct term.
    CHK_Z( append_msg(cur_term, true) );

    // Callback should have been invoked.
    CHK_EQ( NUM, num_cb_invoked );
    // Log index should match.
    CHK_Z( num_log_idx_mismatch );
    // Callback should have invoked with correct context
    CHK_Z( num_context_mismatch );

    c.shutdown();

    return 0;
}

int uncommitted_log_entry_limit_rejects_client_appends_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );
    set_uncommitted_limits(pkgs, 2);

    CHK_TRUE( append_one(s1, 1)->get_accepted() );
    CHK_TRUE( append_one(s1, 1)->get_accepted() );
    uint64_t last_log_idx = s1.raftServer->get_last_log_idx();
    ptr<raft_result> rejected = append_one(s1, 1);
    CHK_FALSE( rejected->get_accepted() );
    CHK_EQ( cmd_result_code::TIMEOUT, rejected->get_result_code() );
    CHK_EQ( last_log_idx, s1.raftServer->get_last_log_idx() );
    return 0;
}

int uncommitted_log_entry_limit_rejects_whole_batch_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );
    set_uncommitted_limits(pkgs, 2);

    uint64_t callback_count = 0;
    raft_server::req_ext_params ext_params;
    ext_params.after_precommit_ = [&](const raft_server::req_ext_cb_params&) {
        callback_count++;
    };

    std::vector<ptr<buffer>> batch = {make_buffer(1), make_buffer(1), make_buffer(1)};
    uint64_t last_log_idx = s1.raftServer->get_last_log_idx();
    ptr<raft_result> rejected = s1.raftServer->append_entries_ext(batch, ext_params);
    CHK_FALSE( rejected->get_accepted() );
    CHK_EQ( cmd_result_code::TIMEOUT, rejected->get_result_code() );
    CHK_EQ( last_log_idx, s1.raftServer->get_last_log_idx() );
    CHK_Z( callback_count );

    CHK_TRUE( append_one(s1, 1)->get_accepted() );
    CHK_TRUE( append_one(s1, 1)->get_accepted() );
    rejected = append_one(s1, 1);
    CHK_FALSE( rejected->get_accepted() );
    CHK_EQ( cmd_result_code::TIMEOUT, rejected->get_result_code() );
    c.shutdown();

    return 0;
}

int uncommitted_log_entry_limit_accepts_after_commit_catches_up_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );
    set_uncommitted_limits(pkgs, 2);

    CHK_TRUE( append_one(s1, 1)->get_accepted() );
    CHK_TRUE( append_one(s1, 1)->get_accepted() );
    ptr<raft_result> rejected = append_one(s1, 1);
    CHK_FALSE( rejected->get_accepted() );
    CHK_EQ( cmd_result_code::TIMEOUT, rejected->get_result_code() );

    CHK_Z( drain_and_commit(s1, pkgs) );
    CHK_TRUE( append_one(s1, 1)->get_accepted() );
    return 0;
}

int uncommitted_log_limit_allows_control_append_and_counts_it_test() {
    FakeCluster c(3);
    RaftPkg& s1 = c[1];
    std::vector<RaftPkg*>& pkgs = c.pkgs;

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );
    set_uncommitted_limits(pkgs, 2);

    CHK_TRUE( append_one(s1, 8)->get_accepted() );
    uint64_t last_log_idx = s1.raftServer->get_last_log_idx();
    ptr<raft_result> rejected = append_batch(s1, {8, 8});
    CHK_FALSE( rejected->get_accepted() );
    CHK_EQ( cmd_result_code::TIMEOUT, rejected->get_result_code() );
    CHK_EQ( last_log_idx, s1.raftServer->get_last_log_idx() );

    s1.raftServer->set_user_ctx("ctx");
    CHK_EQ( last_log_idx + 1, s1.raftServer->get_last_log_idx() );

    rejected = append_one(s1, 8);
    CHK_FALSE( rejected->get_accepted() );
    CHK_EQ( cmd_result_code::TIMEOUT, rejected->get_result_code() );
    CHK_EQ( last_log_idx + 1, s1.raftServer->get_last_log_idx() );

    CHK_Z( drain_and_commit(s1, pkgs) );
    CHK_TRUE( append_one(s1, 8)->get_accepted() );
    return 0;
}

}  // namespace raft_server_test;
using namespace raft_server_test;

int main(int argc, char** argv) {
    TestSuite ts(argc, argv);

    ts.options.printTestMessage = true;

    // Disable reconnection timer for deterministic test.
    debugging_options::get_instance().disable_reconn_backoff_ = true;

    ts.doTest( "make group test",
               make_group_test );

    ts.doTest( "blocking commit timeout result test",
               blocking_commit_timeout_result_test );

    ts.doTest( "wait for sm exec early wakeup test",
               wait_for_sm_exec_early_wakeup_test );

    ts.doTest( "init options test",
               init_options_test );

    ts.doTest( "update params test",
               update_params_test );

    ts.doTest( "add node error cases test",
               add_node_error_cases_test );

    ts.doTest( "add node race test",
               add_node_race_test );

    ts.doTest( "join cancels pending client requests test",
               join_cancels_pending_client_requests_test );

    ts.doTest( "remove node test",
               remove_node_test );

    ts.doTest( "remove node error cases test",
               remove_node_error_cases_test );

    ts.doTest( "remove and then add test",
               remove_and_then_add_test );

    ts.doTest( "rejoin clears busy peers before leadership takeover test",
               rejoin_clears_busy_peers_before_leadership_takeover_test );

    ts.doTest( "rejoin replaces abandoned peers before leadership takeover test",
               rejoin_replaces_abandoned_peers_before_leadership_takeover_test );

    ts.doTest( "rejoin clears pending self removal timeout test",
               rejoin_clears_pending_self_removal_timeout_test );

    ts.doTest( "rejoin replaces stale leave peer before leadership takeover test",
               rejoin_replaces_stale_leave_peer_before_leadership_takeover_test );

    ts.doTest( "rejoin discards pending removal config test",
               rejoin_discards_pending_removal_config_test );

    ts.doTest( "rejoin cancels heartbeat of leaving peer test",
               rejoin_cancels_heartbeat_of_leaving_peer_test );

    ts.doTest( "stale term join request test",
               stale_term_join_request_test );

    ts.doTest( "leader id after higher term test",
               leader_id_after_higher_term_test );

    ts.doTest( "stale term join mutual add test",
               stale_term_join_mutual_add_test );

    ts.doTest( "stale term join higher term joiner test",
               stale_term_join_higher_term_joiner_test );

    ts.doTest( "stale term join refusal from other server test",
               stale_term_join_refusal_from_other_server_test );

    ts.doTest( "stale term join while adding test",
               stale_term_join_while_adding_test );

    ts.doTest( "join request with bad config test",
               join_request_with_bad_config_test );

    ts.doTest( "stale term catch up requests test",
               stale_term_catch_up_requests_test );

    ts.doTest( "snapshot without next index test",
               snapshot_without_next_index_test );

    ts.doTest( "join drops unfinished snapshot transfer test",
               join_drops_unfinished_snapshot_transfer_test,
               TestRange<bool>( {false, true} ) );

    ts.doTest( "equal term join keeps vote test",
               equal_term_join_keeps_vote_test );

    ts.doTest( "join request at member test",
               join_request_at_member_test );

    ts.doTest( "join request after restart while joining test",
               join_request_after_restart_while_joining_test );

    ts.doTest( "rejoin after missed removal test",
               rejoin_after_missed_removal_test );

    ts.doTest( "stale term leave request test",
               stale_term_leave_request_test );

    ts.doTest( "stale term leader notifications test",
               stale_term_leader_notifications_test );

    ts.doTest( "stale term log sync reply steps down test",
               stale_term_log_sync_reply_steps_down_test );

    ts.doTest( "stale term snapshot reply steps down test",
               stale_term_snapshot_reply_steps_down_test );

    ts.doTest( "deferred free from replaced RPC cannot free new request test",
               deferred_free_from_replaced_rpc_cannot_free_new_request_test );

    ts.doTest( "removed peer response during rejoin test",
               removed_peer_response_during_rejoin_test );

    ts.doTest( "late vote answer after stop test",
               late_vote_resp_after_stop_test );

    ts.doTest( "late leave event after stop test",
               late_leave_event_after_stop_test,
               TestRange<bool>({false, true}) );

    ts.doTest( "stale joiner response after role change test",
               stale_joiner_response_after_role_change_test );

    ts.doTest( "log sync pre-commits entries test",
               log_sync_pre_commits_entries_test );

    // One pack, and packs shorter than the joiner's replaced tail.
    ts.doTest( "log sync rolls back replaced entries test",
               log_sync_rolls_back_replaced_entries_test,
               TestRange<size_t>( {1000, 2} ) );

    ts.doTest( "log sync refused by a joiner that lost its state test",
               log_sync_refusal_from_joiner_without_state_test );

    // The accepted response to the last snapshot object arrives, or is lost.
    ts.doTest( "log sync after snapshot rolls back kept tail test",
               log_sync_after_snapshot_rolls_back_kept_tail_test,
               TestRange<bool>( {false, true} ) );

    // A sync from the end of the joiner's tail sends a pack, or is done.
    ts.doTest( "declined join snapshot is not progress test",
               declined_join_snapshot_test,
               TestRange<size_t>( {0, 1} ) );

    ts.doTest( "log sync pack past the commit index is not applied test",
               log_sync_pack_past_commit_test );

    // A batch size of 0 or negative, or a negative stop gap at a gap of 0.
    ts.doTest( "log sync never sends an empty pack test",
               log_sync_never_sends_empty_pack_test,
               TestRange<int>( {0, 1, 2} ) );

    ts.doTest( "completed join response cannot affect later join test",
               completed_join_response_cannot_affect_later_join_test );

    ts.doTest( "join reply from member is ignored test",
               join_reply_from_member_is_ignored_test );

    ts.doTest( "join at other server endpoint test",
               join_at_other_server_endpoint_test );

    ts.doTest( "vote from other server at member endpoint test",
               vote_from_other_server_at_member_endpoint_test );

    ts.doTest( "leave and log sync to other server test",
               leave_and_log_sync_to_other_server_test );

    ts.doTest( "request to other server test",
               request_to_other_server_test );

    ts.doTest( "leave refused by other server test",
               leave_refused_by_other_server_test );

    ts.doTest( "new joiner elected before sm catches up keeps itself in config test",
               new_joiner_elected_before_sm_catches_up_keeps_itself_in_config_test );

    ts.doTest( "new leader with unapplied configs keeps installed config test",
               new_leader_with_unapplied_configs_keeps_installed_config_test );

    ts.doTest( "multiple config change test",
               multiple_config_change_test );

    ts.doTest( "priority broadcast test",
               priority_broadcast_test );

    ts.doTest( "priority broadcast with live leader test",
               priority_broadcast_with_live_leader_test );

    ts.doTest( "priority change for unknown server test",
               priority_change_for_unknown_server_test );

    ts.doTest( "custom user context test",
               custom_user_context_test );

    ts.doTest( "update srv config blocks overlapping change test",
               update_srv_config_blocks_overlapping_change_test );

    ts.doTest( "pending config change is not reverted test",
               pending_config_change_is_not_reverted_test );

    ts.doTest( "config change builds on pending user ctx test",
               config_change_builds_on_pending_user_ctx_test );

    ts.doTest( "pending removal config is a copy test",
               pending_removal_config_is_a_copy_test );

    ts.doTest( "user ctx on follower test",
               user_ctx_on_follower_test );

    ts.doTest( "config change refused during handoff test",
               config_change_refused_during_handoff_test );

    ts.doTest( "membership change while joining test",
               membership_change_while_joining_test );

    ts.doTest( "join failed callback yields test",
               join_failed_callback_yields_test );

    ts.doTest( "membership change while leaving test",
               membership_change_while_leaving_test );

    ts.doTest( "refused join ends test",
               refused_join_ends_test );

    ts.doTest( "follower reconnect test",
               follower_reconnect_test );

    ts.doTest( "reconnect request without leader test",
               reconnect_request_without_leader_test );

    ts.doTest( "reconnect request to unknown leader test",
               reconnect_request_to_unknown_leader_test );

    ts.doTest( "join empty node test",
               join_empty_node_test );

    ts.doTest( "async append handler test",
               async_append_handler_test );

    ts.doTest( "tracked write committed during append test",
               tracked_write_committed_during_append_test,
               TestRange<bool>({false, true}) );

    ts.doTest( "async write committed during append test",
               async_write_committed_during_append_test );

    ts.doTest( "append logs abort releases result test",
               append_logs_abort_releases_result_test,
               TestRange<int>({0, 1, 2, 3, 4, 5, 6, 7}) );

    ts.doTest( "async append handler cancel test",
               async_append_handler_cancel_test );

    ts.doTest( "global commit worker result test",
               global_commit_worker_result_test,
               TestRange<size_t>({0, 1, 2, 3, 4}) );

    ts.doTest( "global commit worker drops stopped server test",
               global_commit_worker_drops_stopped_server_test );

    ts.doTest( "apply config log entry test",
               apply_config_test );

    ts.doTest( "custom term counter test",
               custom_term_counter_test );

    ts.doTest( "config log replay test",
               config_log_replay_test );

    ts.doTest( "full consensus test",
               full_consensus_synth_test );

    ts.doTest( "tracked result handler writes test",
               tracked_result_handler_writes_test,
               TestRange<bool>({false, true}) );

    ts.doTest( "shutdown waits for tracked result handler test",
               shutdown_waits_for_tracked_result_handler_test );

    ts.doTest( "shutdown cancels tracked result handler write test",
               shutdown_cancels_tracked_result_handler_write_test );

    ts.doTest( "tracked result handler holds one worker test",
               tracked_result_handler_holds_one_worker_test );

    ts.doTest( "extended append_entries API test",
               extended_append_entries_api_test );

    ts.doTest( "uncommitted log entry limit rejects client appends test",
               uncommitted_log_entry_limit_rejects_client_appends_test );

    ts.doTest( "uncommitted log entry limit rejects whole batch test",
               uncommitted_log_entry_limit_rejects_whole_batch_test );

    ts.doTest( "uncommitted log entry limit accepts after commit catches up test",
               uncommitted_log_entry_limit_accepts_after_commit_catches_up_test );

    ts.doTest( "uncommitted log limit allows control append and counts it test",
               uncommitted_log_limit_allows_control_append_and_counts_it_test );

    ts.doTest( "priority v2 test",
               priority_v2_test );

    ts.doTest( "priority change after losing leadership test",
               priority_change_after_losing_leadership_test );

    ts.doTest( "auto forwarding to leader missing from config test",
               auto_forwarding_to_leader_missing_from_config_test );

    ts.doTest( "auto forwarding client creation failure test",
               auto_forwarding_client_creation_failure_test );

    ts.doTest( "auto forwarding queue after abandoned client test",
               auto_forwarding_queue_after_abandoned_client_test );

    ts.doTest( "auto forwarding queue after leader change test",
               auto_forwarding_queue_after_leader_change_test );

    ts.doTest( "auto forwarding queue at shutdown test",
               auto_forwarding_queue_at_shutdown_test );

    ts.doTest( "auto forwarding queue with client in use test",
               auto_forwarding_queue_with_client_in_use_test );

    ts.doTest( "auto forwarding queue after stop test",
               auto_forwarding_queue_after_stop_test );

    ts.doTest( "forwarded reply from other server test",
               forwarded_reply_from_other_server_test );

    ts.doTest( "follower with zero commit quorum test",
               follower_with_zero_commit_quorum_test,
               TestRange<bool>({false, true}) );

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
