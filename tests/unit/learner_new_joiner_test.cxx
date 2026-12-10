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
#include "fake_executer.hxx"
#include "raft_package_fake.hxx"

#include "raft_params.hxx"
#include "test_common.h"

#include <stdio.h>

using namespace nuraft;
using namespace raft_functional_common;

using raft_result = cmd_result< ptr<buffer> >;

namespace learner_new_joiner_test {

int append_logs(size_t num_appends,
                RaftPkg& leader,
                const std::vector<RaftPkg*>& pkgs)
{
    // Append messages asynchronously.
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    for (size_t ii = 0; ii < num_appends; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            leader.raftServer->append_entries( {msg} );
        CHK_TRUE( ret->get_accepted() );
        handlers.push_back(ret);
    }

    // Packet for pre-commit.
    leader.fNet->execReqResp();
    // Packet for commit.
    leader.fNet->execReqResp();
    // Wait for bg commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // One more time to make sure.
    leader.fNet->execReqResp();
    leader.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    return 0;
}

int add_new_joiner(RaftPkg& leader,
                   RaftPkg& new_joiner,
                   const std::vector<RaftPkg*>& pkgs_old,
                   const std::vector<RaftPkg*>& pkgs_new)
{
    // Now add a new member.
    leader.raftServer->add_srv( *(new_joiner.getTestMgr()->get_srv_config()) );

    // Join req/resp.
    leader.fNet->execReqResp();
    // Add new server, notify existing peers.
    // After getting response, it will make configuration commit.
    leader.fNet->execReqResp();
    // Notify new commit.
    leader.fNet->execReqResp();
    // Wait for bg commit for configuration change.
    CHK_Z( wait_for_sm_exec(pkgs_new, COMMIT_TIMEOUT_SEC) );

    // The original members should see S3 as a new joiner.
    for (auto m: pkgs_old) {
        CHK_TRUE( m->raftServer->get_srv_config(new_joiner.myId)->is_new_joiner() );
    }

    return 0;
}

int basic_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);

    // Exclude s3 at first.
    std::vector<RaftPkg*> pkgs_old = {&s1, &s2};
    std::vector<RaftPkg*> pkgs_new = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs_new ) );
    CHK_Z( make_group( pkgs_old ) );

    for (auto& entry: pkgs_new) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.use_new_joiner_type_ = true;
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 10;
    CHK_Z( append_logs(NUM, s1, pkgs_old) );
    CHK_Z( add_new_joiner(s1, s3, pkgs_old, pkgs_new) );

    // Send snapshot.
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    for (size_t ii = 0; ii < NUM + 5; ++ii) {
        s1.fNet->execReqResp();
    }
    // Wait for bg commit for configuration change.
    CHK_Z( wait_for_sm_exec(pkgs_new, COMMIT_TIMEOUT_SEC) );
    // After getting response, it will make configuration commit.
    s1.fNet->execReqResp();
    // Notify new commit.
    s1.fNet->execReqResp();

    // Now all of them see S3 as a normal member.
    CHK_FALSE( s1.raftServer->get_srv_config(3)->is_new_joiner() );
    CHK_FALSE( s2.raftServer->get_srv_config(3)->is_new_joiner() );
    CHK_FALSE( s3.raftServer->get_srv_config(3)->is_new_joiner() );

    print_stats(pkgs_new);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int initiate_vote_test() {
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

    // Exclude s3 at first.
    std::vector<RaftPkg*> pkgs_quorum = {&s1, &s2};
    std::vector<RaftPkg*> pkgs_old = {&s1, &s2, &s3};
    std::vector<RaftPkg*> pkgs_new = {&s1, &s2, &s3, &s4};

    CHK_Z( launch_servers( pkgs_new ) );
    CHK_Z( make_group( pkgs_old ) );

    for (auto& entry: pkgs_new) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.use_new_joiner_type_ = true;

        // Avoid snapshot.
        param.reserved_log_items_ = 1000;
        param.snapshot_distance_ = 1000;
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 10;
    CHK_Z( append_logs(NUM, s1, pkgs_old) );
    CHK_Z( add_new_joiner(s1, s4, pkgs_old, pkgs_new) );

    // Append more logs, but replicate to S2 only.
    // It should be able to commit even with 2 servers, as S4 is still new joiner.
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

    s1.fNet->execReqResp(s2_addr);
    s1.fNet->execReqResp(s2_addr);
    CHK_Z( wait_for_sm_exec(pkgs_quorum, COMMIT_TIMEOUT_SEC) );

    s1.fNet->execReqResp(s2_addr);
    s1.fNet->execReqResp(s2_addr);
    CHK_Z( wait_for_sm_exec(pkgs_quorum, COMMIT_TIMEOUT_SEC) );

    // Even with 2 servers, all logs should be committed.
    CHK_EQ( s1.raftServer->get_last_log_idx(),
            s1.raftServer->get_committed_log_idx() );

    // Replicate logs to S4, up to the first config, but not all.
    // As a result, S4 will recognize itself as a new joiner,
    // but still there is a log gap.
    for (auto& entry: pkgs_new) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.max_append_size_ = 1;
        pp->raftServer->update_params(param);
    }

    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    for (size_t ii = 0; ii < NUM + 5; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs_new, COMMIT_TIMEOUT_SEC) );

    // Initiate election timer for S4, it should do nothing.
    s4.fTimer->invoke( timer_task_type::election_timer );
    for (const auto& endpoint: {s1_addr, s2_addr, s3_addr}) {
        CHK_Z( s4.fNet->getNumPendingReqs(endpoint) );
    }
    CHK_Z( s4.fTimer->getNumPendingTasks() );

    // Initiate election timer for S3, it should start election,
    // but it should not send vote request to S4.
    s3.fTimer->invoke( timer_task_type::election_timer );
    CHK_Z( s3.fNet->getNumPendingReqs(s4_addr) );

    s2.fTimer->invoke( timer_task_type::election_timer );
    CHK_Z( s2.fNet->getNumPendingReqs(s4_addr) );

    // Leader election should succeed by only vote from S2.
    s3.fNet->execReqResp(s2_addr);
    s3.fNet->execReqResp(s2_addr);
    CHK_Z( wait_for_sm_exec(pkgs_new, COMMIT_TIMEOUT_SEC) );

    s3.fNet->execReqResp(s2_addr);
    s3.fNet->execReqResp(s2_addr);
    CHK_Z( wait_for_sm_exec(pkgs_new, COMMIT_TIMEOUT_SEC) );

    CHK_TRUE( s3.raftServer->is_leader() );
    CHK_EQ(3, s2.raftServer->get_leader() );

    print_stats(pkgs_new);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int new_joiner_take_over_test() {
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

    // Exclude s3 at first.
    std::vector<RaftPkg*> pkgs_quorum = {&s1, &s2};
    std::vector<RaftPkg*> pkgs_old = {&s1, &s2, &s3};
    std::vector<RaftPkg*> pkgs_new = {&s1, &s2, &s3, &s4};

    CHK_Z( launch_servers( pkgs_new ) );
    CHK_Z( make_group( pkgs_old ) );

    for (auto& entry: pkgs_new) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.use_new_joiner_type_ = true;
        pp->raftServer->update_params(param);
    }

    // Setting it to 8, as 10 makes the last config index 15.
    const size_t NUM = 8;
    CHK_Z( append_logs(NUM, s1, pkgs_old) );
    CHK_Z( add_new_joiner(s1, s4, pkgs_old, pkgs_new) );

    // Now S3 takes over the leadership.
    s2.fTimer->invoke( timer_task_type::election_timer );
    s3.fTimer->invoke( timer_task_type::election_timer );

    s3.fNet->execReqResp();
    s3.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs_new, COMMIT_TIMEOUT_SEC) );

    s3.fNet->execReqResp();
    s3.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs_new, COMMIT_TIMEOUT_SEC) );

    // S3 takes over the new joiner and send snapshot.
    s3.fTimer->invoke( timer_task_type::heartbeat_timer );
    for (size_t ii = 0; ii < NUM + 5; ++ii) {
        s3.fNet->execReqResp();
    }
    // Wait for bg commit for configuration change.
    CHK_Z( wait_for_sm_exec(pkgs_new, COMMIT_TIMEOUT_SEC) );
    // After getting response, it will make configuration commit.
    s3.fNet->execReqResp();
    // Notify new commit.
    s3.fNet->execReqResp();

    // Now all of them see S4 as a normal member.
    for (auto& ss: pkgs_new) {
        TestSuite::setInfo("server id %d", ss->myId);
        CHK_FALSE( ss->raftServer->get_srv_config(4)->is_new_joiner() );
    }

    print_stats(pkgs_new);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int learner_to_normal_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);

    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    // Initialization callback: make S3 as a learner.
    auto init_cb = [&](RaftPkg* pp) {
        if (pp->myId == 3) {
            pp->getTestMgr()->get_srv_config()->set_learner(true);
        }
    };
    CHK_Z( launch_servers( pkgs, nullptr, false, cb_default, init_cb ) );

    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 10;
    CHK_Z( append_logs(NUM, s1, pkgs) );

    // Trigger election timer of S3.
    s3.dbgLog(" --- invoke election timer of S3 ---");
    s3.fTimer->invoke( timer_task_type::election_timer );

    // Since it is a learner, it should not send vote request.
    CHK_Z(s3.fNet->getNumPendingReqs(s1_addr));
    CHK_Z(s3.fNet->getNumPendingReqs(s2_addr));

    // Update config and make S3 a normal member.
    s3.dbgLog(" --- update config to make S3 a normal member ---");
    auto enc_config = s3.getTestMgr()->get_srv_config()->serialize();
    ptr<srv_config> new_config = srv_config::deserialize(*enc_config);
    new_config->set_learner(false);
    CHK_TRUE(s1.raftServer->update_srv_config(*new_config));

    // Packet for pre-commit.
    s1.fNet->execReqResp();
    // Packet for commit.
    s1.fNet->execReqResp();
    // Wait for bg commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // One more time for member that was not in quorum.
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Trigger election timer of S3.
    s3.dbgLog(" --- invoke election timer of S3 ---");
    s3.fTimer->invoke( timer_task_type::election_timer );

    // This time it should make progress.
    CHK_GT(s3.fNet->getNumPendingReqs(s1_addr), 0);
    CHK_GT(s3.fNet->getNumPendingReqs(s2_addr), 0);

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}


int rejoin_with_committed_state_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};
    std::vector<RaftPkg*> remaining = {&s1, &s2};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    // Keep every entry, so the re-invitation is served from the log: the snapshot path
    // resets the state machine and would hide what this checks.
    for (auto& entry: pkgs) {
        raft_params param = entry->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.reserved_log_items_ = 1000000;
        param.snapshot_distance_ = 1000000;
        entry->raftServer->update_params(param);
    }

    auto commit_some = [&](size_t count) -> int {
        for (size_t ii = 0; ii < count; ++ii) {
            std::string test_msg = "test" + std::to_string(ii);
            ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
            msg->put(test_msg);
            ptr< cmd_result< ptr<buffer> > > ret = s1.raftServer->append_entries( {msg} );
            CHK_TRUE( ret->get_accepted() );
            s1.fNet->execReqResp();
            s1.fNet->execReqResp();
        }
        return 0;
    };

    CHK_Z( commit_some(10) );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    const uint64_t s3_committed_before = s3.raftServer->get_committed_log_idx();
    CHK_GT( s3_committed_before, (uint64_t)0 );

    // S3 is not restarted: it keeps its state machine, which is what the re-invitation
    // below has to land on.
    s1.raftServer->remove_srv( s3.getTestMgr()->get_srv_config()->get_id() );
    for (int ii = 0; ii < 20; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(remaining, COMMIT_TIMEOUT_SEC) );
    CHK_NULL( s1.raftServer->get_srv_config(3).get() );

    CHK_Z( commit_some(10) );
    CHK_Z( wait_for_sm_exec(remaining, COMMIT_TIMEOUT_SEC) );
    const uint64_t leader_committed = s1.raftServer->get_committed_log_idx();
    CHK_GT( leader_committed, s3_committed_before );

    // Checked every round, not once at the end: the rewind is transient here, so a check
    // that runs after the join settles passes against the unfixed code.
    s1.raftServer->add_srv( *(s3.getTestMgr()->get_srv_config()) );
    for (int ii = 0; ii < 20; ++ii) {
        s1.fNet->execReqResp();
        CHK_GTEQ( s3.raftServer->get_committed_log_idx(), s3_committed_before );
    }

    for (int round = 0; round < 5; ++round) {
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        for (int ii = 0; ii < 20; ++ii) {
            s1.fNet->execReqResp();
        }
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Compared against the leader as it stands now: the re-invitation commits a
    // configuration entry of its own.
    CHK_NONNULL( s1.raftServer->get_srv_config(3).get() );
    CHK_EQ( s1.raftServer->get_committed_log_idx(),
            s3.raftServer->get_committed_log_idx() );

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );
    f_base->destroy();
    return 0;
}

}  // namespace learner_new_joiner_test;
using namespace learner_new_joiner_test;

// A server joining a cluster must be sent its log pack even when asynchronous
// snapshot IO is enabled; that request used to be dropped in that mode.
//
// Retains all logs and pushes the snapshot out of reach so the join is served
// from the LOG rather than from a snapshot -- that is the branch that was broken.
int log_sync_with_async_snapshot_io_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs_old = {&s1, &s2};
    std::vector<RaftPkg*> pkgs_new = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs_new ) );
    CHK_Z( make_group( pkgs_old ) );

    // The state machines need a driver: without one, wait_for_sm_exec below never
    // returns.
    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    for (auto& entry: pkgs_new) {
        raft_params param = entry->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.use_bg_thread_for_snapshot_io_ = true;
        param.reserved_log_items_ = 1000000;
        param.snapshot_distance_ = 1000000;
        entry->raftServer->update_params(param);
    }

    for (size_t ii = 0; ii < 10; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret = s1.raftServer->append_entries( {msg} );
        CHK_TRUE( ret->get_accepted() );
        s1.fNet->execReqResp();
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs_old, COMMIT_TIMEOUT_SEC) );

    const uint64_t leader_last = s1.raftServer->get_last_log_idx();
    CHK_GT( leader_last, (uint64_t)0 );

    s1.raftServer->add_srv( *(s3.getTestMgr()->get_srv_config()) );
    for (int ii = 0; ii < 20; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs_new, COMMIT_TIMEOUT_SEC) );
    for (int ii = 0; ii < 20; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs_new, COMMIT_TIMEOUT_SEC) );

    // Must actually have JOINED. "Made some progress" would not fail against the
    // unfixed code, which still delivers the initial configuration entry and leaves
    // the server at index 1, absent from the cluster configuration.
    CHK_NONNULL( s1.raftServer->get_srv_config(3).get() );
    CHK_GTEQ( s3.raftServer->get_last_log_idx(), leader_last - 1 );

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );
    f_base->destroy();
    return 0;
}

int promotion_keeps_pending_user_ctx_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);

    // Exclude s3 at first.
    std::vector<RaftPkg*> pkgs_old = {&s1, &s2};
    std::vector<RaftPkg*> pkgs_new = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs_new ) );
    CHK_Z( make_group( pkgs_old ) );

    for (auto& entry: pkgs_new) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.use_new_joiner_type_ = true;

        // Avoid snapshot.
        param.reserved_log_items_ = 1000;
        param.snapshot_distance_ = 1000;
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 10;
    CHK_Z( append_logs(NUM, s1, pkgs_old) );
    CHK_Z( add_new_joiner(s1, s3, pkgs_old, pkgs_new) );

    // Set a user context while S3 catches up, and replicate only to S3,
    // so that the user context is not committed when S3 is promoted.
    s1.raftServer->set_user_ctx("ctx");
    ulong ctx_idx = s1.raftServer->get_last_log_idx();
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    for (size_t ii = 0; ii < NUM + 5; ++ii) {
        s1.fNet->execReqResp(s3_addr);
    }
    CHK_EQ( ctx_idx + 1, s1.raftServer->get_last_log_idx() );
    CHK_GT( ctx_idx, s1.raftServer->get_committed_log_idx() );

    // Commit all.
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    for (size_t ii = 0; ii < 5; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs_new, COMMIT_TIMEOUT_SEC) );
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    for (size_t ii = 0; ii < 5; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs_new, COMMIT_TIMEOUT_SEC) );

    for (auto& pp: pkgs_new) {
        TestSuite::setInfo("server id %d", pp->myId);
        CHK_EQ( s1.raftServer->get_last_log_idx(),
                pp->raftServer->get_committed_log_idx() );
        CHK_FALSE( pp->raftServer->get_srv_config(3)->is_new_joiner() );
        CHK_EQ( std::string("ctx"), pp->raftServer->get_user_ctx() );
    }

    print_stats(pkgs_new);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int promotion_waits_for_leave_test() {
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

    // Exclude s4 at first.
    std::vector<RaftPkg*> pkgs_old = {&s1, &s2, &s3};
    std::vector<RaftPkg*> pkgs_new = {&s1, &s2, &s3, &s4};

    CHK_Z( launch_servers( pkgs_new ) );
    CHK_Z( make_group( pkgs_old ) );

    for (auto& entry: pkgs_new) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.use_new_joiner_type_ = true;

        // Avoid snapshot.
        param.reserved_log_items_ = 1000;
        param.snapshot_distance_ = 1000;
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 10;
    CHK_Z( append_logs(NUM, s1, pkgs_old) );
    CHK_Z( add_new_joiner(s1, s4, pkgs_old, pkgs_new) );

    // S3's leave request is not answered while S4 catches up,
    // so S4 stays a new joiner and nothing is appended.
    CHK_TRUE( s1.raftServer->remove_srv(s3.myId)->get_accepted() );
    ulong last_idx = s1.raftServer->get_last_log_idx();
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    for (size_t ii = 0; ii < NUM + 5; ++ii) {
        s1.fNet->execReqResp(s4_addr);
    }
    CHK_EQ( last_idx, s4.raftServer->get_last_log_idx() );
    CHK_EQ( last_idx, s1.raftServer->get_last_log_idx() );
    CHK_TRUE( s1.raftServer->get_srv_config(4)->is_new_joiner() );

    // Once S3 has left, S4 is promoted.
    std::vector<RaftPkg*> pkgs_after = {&s1, &s2, &s4};
    for (size_t round = 0; round < 3; ++round) {
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        for (size_t ii = 0; ii < 5; ++ii) {
            s1.fNet->execReqResp();
        }
        CHK_Z( wait_for_sm_exec(pkgs_after, COMMIT_TIMEOUT_SEC) );
    }

    CHK_NULL( s1.raftServer->get_srv_config(3).get() );
    for (auto& pp: pkgs_after) {
        TestSuite::setInfo("server id %d", pp->myId);
        CHK_FALSE( pp->raftServer->get_srv_config(4)->is_new_joiner() );
    }

    print_stats(pkgs_new);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    s4.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

// The kind of peer S3 is for S1. `NO_NON_VOTER`: S3 is not in the group.
static const size_t LEARNER = 0;
static const size_t LEAVING = 1;
static const size_t NEW_JOINER = 2;
static const size_t NO_NON_VOTER = 3;

// Delivers the requests of `from` to `to` one at a time, until none is
// pending or `max` are delivered. Returns the number of deliveries.
static size_t deliver_to(RaftPkg& from, const std::string& to, size_t max) {
    size_t count = 0;
    while (count < max && from.fNet->getNumPendingReqs(to)) {
        from.fNet->execReqResp(to);
        count++;
    }
    return count;
}

static void fail_pending_requests(const std::vector<RaftPkg*>& pkgs) {
    for (RaftPkg* src: pkgs) {
        for (RaftPkg* dst: pkgs) {
            if (src != dst) src->fNet->makeReqFailAll(dst->myEndpoint);
        }
    }
}

static ptr<raft_result> append_one(RaftPkg& leader) {
    std::string test_msg = "test";
    ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
    msg->put(test_msg);
    return leader.raftServer->append_entries( {msg} );
}

// S1 makes S3 a learner and commits the change.
static int make_s3_learner(RaftPkg& s1, const std::vector<RaftPkg*>& pkgs) {
    CHK_TRUE( s1.raftServer->flip_learner_flag(3, true)->get_accepted() );
    ulong flip_idx = s1.raftServer->get_last_log_idx();
    for (size_t ii = 0; ii < 5; ++ii) {
        if (s1.raftServer->get_target_committed_log_idx() >= flip_idx) break;
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        s1.fNet->execReqResp();
        s1.fNet->execReqResp();
    }
    CHK_GTEQ( s1.raftServer->get_target_committed_log_idx(), flip_idx );
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    CHK_TRUE( s1.raftServer->get_srv_config(3)->is_learner() );
    CHK_TRUE( s1.fNet->getPeer(s1.raftServer.get(), 3)->is_learner() );
    CHK_EQ( 2, s1.fNet->getNumVotingMembers(s1.raftServer.get()) );
    return 0;
}

// S1 removes S3 and commits the removal config with S2 only. S3 is not
// told, so S1 keeps it in its peers as the server to leave.
static int remove_s3_kept(RaftPkg& s1) {
    CHK_TRUE( s1.raftServer->remove_srv(3)->get_accepted() );
    // The leave request, and the response accepting it.
    CHK_TRUE( s1.fNet->execReqResp("S3") );
    ptr<cluster_config> removal =
        s1.fNet->getUncommittedConfig(s1.raftServer.get());
    CHK_NONNULL( removal.get() );
    CHK_NULL( removal->get_server(3).get() );

    deliver_to(s1, "S2", 10);
    CHK_EQ( removal->get_log_idx(),
            s1.raftServer->get_target_committed_log_idx() );
    CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );

    ptr<peer> to_leave = s1.fNet->getSrvToLeave(s1.raftServer.get());
    CHK_NONNULL( to_leave.get() );
    CHK_EQ( 3, to_leave->get_id() );
    CHK_NONNULL( s1.fNet->getPeer(s1.raftServer.get(), 3).get() );
    CHK_NULL( s1.raftServer->get_config()->get_server(3).get() );
    CHK_EQ( 2, s1.fNet->getNumVotingMembers(s1.raftServer.get()) );
    return 0;
}

// S1 adds S3 as a new joiner and commits the change with S2 only. Nothing
// is delivered to S3 after the join response.
static int add_s3_new_joiner(RaftPkg& s1, RaftPkg& s2, RaftPkg& s3) {
    CHK_TRUE( s1.raftServer->add_srv( *s3.getTestMgr()->get_srv_config() )
                  ->get_accepted() );
    // The join request, and the response: S1 appends the config adding S3.
    CHK_TRUE( s1.fNet->execReqResp("S3") );
    ptr<cluster_config> join =
        s1.fNet->getUncommittedConfig(s1.raftServer.get());
    CHK_NONNULL( join.get() );
    CHK_NONNULL( join->get_server(3).get() );
    CHK_TRUE( join->get_server(3)->is_new_joiner() );

    deliver_to(s1, "S2", 10);
    CHK_GTEQ( s1.raftServer->get_target_committed_log_idx(),
              join->get_log_idx() );
    CHK_Z( wait_for_sm_exec({&s1, &s2}, COMMIT_TIMEOUT_SEC) );

    ptr<peer> joiner = s1.fNet->getPeer(s1.raftServer.get(), 3);
    CHK_NONNULL( joiner.get() );
    CHK_TRUE( joiner->is_new_joiner() );
    CHK_EQ( 2, s1.fNet->getNumVotingMembers(s1.raftServer.get()) );
    return 0;
}

static bool is_s3_new_joiner(RaftPkg& s1) {
    ptr<peer> p = s1.fNet->getPeer(s1.raftServer.get(), 3);
    return p && p->is_new_joiner();
}

// S3 is a learner, the server being removed or a new joiner, and receives a
// snapshot. The commit quorum of S1 and S2 must not change.
int non_voter_snapshot_keeps_commit_quorum_test(size_t kind) {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    if (kind == NEW_JOINER) {
        CHK_Z( make_group( {&s1, &s2} ) );
    } else {
        CHK_Z( make_group( pkgs ) );
    }

    for (RaftPkg* pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        if (kind == NEW_JOINER) {
            param.use_new_joiner_type_ = true;
        }
        param.exclude_snp_receiver_from_quorum_ = true;
        pp->raftServer->update_params(param);
    }

    if (kind == LEARNER) {
        CHK_Z( make_s3_learner(s1, pkgs) );
    }

    // S3 falls behind the start of S1's log.
    for (size_t ii = 0; ii < 10; ++ii) {
        CHK_TRUE( append_one(s1)->get_accepted() );
        deliver_to(s1, "S2", 10);
    }
    CHK_Z( wait_for_sm_exec({&s1, &s2}, COMMIT_TIMEOUT_SEC) );
    CHK_GT( s1.getTestMgr()->load_log_store()->start_index(),
            s3.raftServer->get_last_log_idx() + 1 );
    if (kind != NEW_JOINER) {
        CHK_EQ( (size_t)1, s1.fNet->getNumPendingReqs("S3") );
    }

    if (kind == LEAVING) {
        // The leave request waits until S3 is not busy.
        CHK_TRUE( s1.raftServer->remove_srv(3)->get_accepted() );
    } else if (kind == NEW_JOINER) {
        CHK_Z( add_s3_new_joiner(s1, s2, s3) );
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    }

    // S3's append (a new joiner: snapshot) request, then (`LEAVING`) the
    // leave request.
    size_t num_deliveries = kind == LEAVING ? 2 : 1;
    for (size_t ii = 0; ii < num_deliveries; ++ii) {
        CHK_TRUE( s1.fNet->execReqResp("S3") );
    }
    CHK_TRUE( s1.fNet->hasPeerSnapshotSyncCtx(s1.raftServer.get(), 3) );
    ulong removal_idx = 0;
    if (kind == LEAVING) {
        ptr<peer> to_leave = s1.fNet->getSrvToLeave(s1.raftServer.get());
        CHK_NONNULL( to_leave.get() );
        CHK_EQ( 3, to_leave->get_id() );
        ptr<cluster_config> removal =
            s1.fNet->getUncommittedConfig(s1.raftServer.get());
        CHK_NONNULL( removal.get() );
        CHK_NULL( removal->get_server(3).get() );
        removal_idx = removal->get_log_idx();
    }

    // Nothing is delivered: S1 cannot commit without S2.
    CHK_TRUE( append_one(s1)->get_accepted() );
    ulong new_idx = s1.raftServer->get_last_log_idx();
    CHK_EQ( kind == NEW_JOINER, is_s3_new_joiner(s1) );
    CHK_GT( new_idx, s1.raftServer->get_target_committed_log_idx() );
    if (kind == LEAVING) {
        CHK_GT( removal_idx, s1.raftServer->get_target_committed_log_idx() );
    }

    deliver_to(s1, "S2", 10);
    CHK_EQ( new_idx, s1.raftServer->get_target_committed_log_idx() );
    CHK_Z( wait_for_sm_exec({&s1, &s2}, COMMIT_TIMEOUT_SEC) );

    // S3, a removed voter, counts as a voter until it has left.
    if (kind == LEAVING) {
        for (size_t ii = 0; ii < 100; ++ii) {
            if (!s1.fNet->getPeer(s1.raftServer.get(), 3)) break;
            if (!s1.fNet->getNumPendingReqs(s3.myEndpoint)) {
                s1.fTimer->invoke( timer_task_type::heartbeat_timer );
            }
            CHK_TRUE( s1.fNet->execReqResp(s3.myEndpoint) );
        }
        CHK_NULL( s1.fNet->getPeer(s1.raftServer.get(), 3).get() );
        deliver_to(s1, "S2", 10);
    }

    // S2 is a voter: while it receives a snapshot, S1 commits alone.
    s1.fNet->setPeerSnapshotSyncNeeded(s1.raftServer.get(), 2, true);
    s1.fNet->setPeerNextLogIdx(s1.raftServer.get(), 2, 1);
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_TRUE( s1.fNet->hasPeerSnapshotSyncCtx(s1.raftServer.get(), 2) );
    CHK_TRUE( append_one(s1)->get_accepted() );
    ulong voter_snp_idx = s1.raftServer->get_last_log_idx();
    CHK_EQ( kind == NEW_JOINER, is_s3_new_joiner(s1) );
    CHK_EQ( voter_snp_idx, s1.raftServer->get_target_committed_log_idx() );

    fail_pending_requests(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

// S1 removes S3, a learner or a new joiner. S3 does not vote, so while S2
// receives a snapshot, S1 commits alone before S3 has left.
int non_voter_removal_keeps_snapshot_exclusion_test(size_t kind) {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    if (kind == NEW_JOINER) {
        CHK_Z( make_group( {&s1, &s2} ) );
    } else {
        CHK_Z( make_group( pkgs ) );
    }

    for (RaftPkg* pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        if (kind == NEW_JOINER) {
            param.use_new_joiner_type_ = true;
        }
        param.exclude_snp_receiver_from_quorum_ = true;
        pp->raftServer->update_params(param);
    }

    if (kind == LEARNER) {
        CHK_Z( make_s3_learner(s1, pkgs) );
    } else {
        CHK_Z( add_s3_new_joiner(s1, s2, s3) );
    }

    CHK_TRUE( s1.raftServer->remove_srv(3)->get_accepted() );
    // The leave request, after a request S3 may still have pending.
    for (size_t ii = 0; ii < 5; ++ii) {
        if (s1.fNet->getSrvToLeave(s1.raftServer.get())) break;
        CHK_TRUE( s1.fNet->execReqResp("S3") );
    }
    ptr<peer> to_leave = s1.fNet->getSrvToLeave(s1.raftServer.get());
    CHK_NONNULL( to_leave.get() );
    CHK_EQ( 3, to_leave->get_id() );
    CHK_EQ( kind == LEARNER, to_leave->is_learner() );
    CHK_EQ( kind == NEW_JOINER, to_leave->is_new_joiner() );
    ptr<cluster_config> removal =
        s1.fNet->getUncommittedConfig(s1.raftServer.get());
    CHK_NONNULL( removal.get() );
    CHK_NULL( removal->get_server(3).get() );

    // S1 commits the removal with S2, and has a snapshot for S2.
    for (size_t ii = 0; ii < 10; ++ii) {
        CHK_TRUE( append_one(s1)->get_accepted() );
        deliver_to(s1, "S2", 10);
    }
    CHK_GTEQ( s1.raftServer->get_target_committed_log_idx(),
              removal->get_log_idx() );
    CHK_Z( wait_for_sm_exec({&s1, &s2}, COMMIT_TIMEOUT_SEC) );
    // S2 reports that it applied the removal.
    if (!s1.fNet->getNumPendingReqs(s2.myEndpoint)) {
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    }
    CHK_TRUE( s1.fNet->execReqResp(s2.myEndpoint) );
    CHK_NONNULL( s1.fNet->getLastSnapshot(s1.raftServer.get()).get() );
    CHK_EQ( 2, s1.fNet->getNumVotingMembers(s1.raftServer.get()) );

    s1.fNet->setPeerSnapshotSyncNeeded(s1.raftServer.get(), 2, true);
    s1.fNet->setPeerNextLogIdx(s1.raftServer.get(), 2, 1);
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_TRUE( s1.fNet->hasPeerSnapshotSyncCtx(s1.raftServer.get(), 2) );
    CHK_TRUE( append_one(s1)->get_accepted() );
    CHK_EQ( s1.raftServer->get_last_log_idx(),
            s1.raftServer->get_target_committed_log_idx() );
    CHK_TRUE( to_leave == s1.fNet->getSrvToLeave(s1.raftServer.get()) );

    fail_pending_requests(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

// A learner, the server being removed or a new joiner that lags behind is
// not a stale peer.
int non_voter_is_not_a_stale_peer_test(size_t kind) {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    if (kind == NEW_JOINER) {
        CHK_Z( make_group( {&s1, &s2} ) );
    } else {
        CHK_Z( make_group( pkgs ) );
    }

    for (RaftPkg* pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        if (kind == NEW_JOINER) {
            param.use_new_joiner_type_ = true;
        }
        // Avoid snapshot.
        param.reserved_log_items_ = 1000;
        param.snapshot_distance_ = 1000;
        if (pp == &s1) {
            param.stale_log_gap_ = 3;
        }
        pp->raftServer->update_params(param);
    }

    if (kind == LEARNER) {
        CHK_Z( make_s3_learner(s1, pkgs) );
    } else if (kind == LEAVING) {
        CHK_Z( remove_s3_kept(s1) );
    } else {
        CHK_Z( add_s3_new_joiner(s1, s2, s3) );
    }

    // From here, nothing is delivered to S3.
    for (size_t ii = 0; ii < 5; ++ii) {
        CHK_TRUE( append_one(s1)->get_accepted() );
        deliver_to(s1, "S2", 10);
    }
    ulong last_idx = s1.raftServer->get_last_log_idx();
    CHK_EQ( last_idx, s1.fNet->getPeerLastAcceptedLogIdx(s1.raftServer.get(), 2) );
    CHK_GT( last_idx,
            s1.fNet->getPeerLastAcceptedLogIdx(s1.raftServer.get(), 3) + 3 );
    CHK_EQ( kind == NEW_JOINER, is_s3_new_joiner(s1) );
    CHK_EQ( (size_t)0, s1.fNet->getNumStalePeers(s1.raftServer.get()) );

    // S2 lags behind too.
    for (size_t ii = 0; ii < 5; ++ii) {
        CHK_TRUE( append_one(s1)->get_accepted() );
    }
    CHK_EQ( kind == NEW_JOINER, is_s3_new_joiner(s1) );
    CHK_EQ( (size_t)1, s1.fNet->getNumStalePeers(s1.raftServer.get()) );

    fail_pending_requests(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

// With `track_peers_sm_commit_idx_`, a learner, the server being removed or a
// new joiner whose state machine lags behind does not hold back the result
// of a write, while a voter does.
int non_voter_does_not_hold_back_result_test(size_t kind) {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    if (kind == NEW_JOINER) {
        CHK_Z( make_group( {&s1, &s2} ) );
    } else {
        CHK_Z( make_group( pkgs ) );
    }

    // For a new joiner, S1 sends at most this many entries in one request.
    const int max_append = 10;
    for (RaftPkg* pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.track_peers_sm_commit_idx_ = true;
        // Avoid snapshot.
        param.reserved_log_items_ = 1000;
        param.snapshot_distance_ = 1000;
        if (kind == NEW_JOINER) {
            param.use_new_joiner_type_ = true;
            if (pp == &s1) {
                param.max_append_size_ = max_append;
            }
        }
        pp->raftServer->update_params(param);
    }

    // Every follower reports its state machine commit index.
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    for (size_t ii = 0; ii < 3; ++ii) {
        s1.fNet->execReqResp();
    }
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    if (kind != NEW_JOINER) {
        CHK_GT( s1.fNet->getPeer(s1.raftServer.get(), 3)->get_sm_committed_idx(),
                (uint64_t)0 );
    }

    if (kind == LEARNER) {
        CHK_Z( make_s3_learner(s1, pkgs) );
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        for (size_t ii = 0; ii < 3; ++ii) {
            s1.fNet->execReqResp();
        }
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
        // S3 keeps answering, but its state machine does not apply anything.
        s3.raftServer->pause_state_machine_execution(1000);
        CHK_TRUE( s3.raftServer->is_state_machine_execution_paused() );
    } else if (kind == LEAVING) {
        CHK_Z( remove_s3_kept(s1) );
    } else {
        // S3 joins behind S1 and S2, and catches up `max_append` entries at
        // a time.
        for (size_t ii = 0; ii < 25; ++ii) {
            CHK_TRUE( append_one(s1)->get_accepted() );
            deliver_to(s1, "S2", 10);
        }
        CHK_Z( add_s3_new_joiner(s1, s2, s3) );
        // S1 finds where S3's log ends, then sends the first entries.
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        CHK_TRUE( s1.fNet->execReqResp("S3") );
        CHK_TRUE( s1.fNet->execReqResp("S3") );
        CHK_Z( wait_for_sm_exec({&s3}, COMMIT_TIMEOUT_SEC) );
        // Its response reports what S3's state machine has applied.
        CHK_TRUE( s1.fNet->execReqResp("S3") );
        CHK_GT( s1.fNet->getPeer(s1.raftServer.get(), 3)->get_sm_committed_idx(),
                (uint64_t)0 );
        CHK_TRUE( is_s3_new_joiner(s1) );
        CHK_GT( s1.raftServer->get_last_log_idx(),
                s1.fNet->getPeerMatchedIdx(s1.raftServer.get(), 3) );
    }

    EventAwaiter ea;
    ptr<raft_result> ret = append_one(s1);
    CHK_TRUE( ret->get_accepted() );
    ulong new_idx = s1.raftServer->get_last_log_idx();
    raft_result::handler_type handler =
        [&ea](ptr<buffer>&, ptr<std::exception>&) { ea.invoke(); };
    ret->when_ready(handler);

    if (kind == LEARNER) {
        // The entry and the commit index, to S2 and S3.
        for (size_t ii = 0; ii < 2; ++ii) {
            s1.fNet->execReqResp();
        }
    } else {
        deliver_to(s1, "S2", 10);
    }
    CHK_Z( wait_for_sm_exec({&s1, &s2}, COMMIT_TIMEOUT_SEC) );
    CHK_EQ( new_idx, s1.raftServer->get_committed_log_idx() );

    // S2 reports that its state machine has applied the entry.
    deliver_to(s1, "S2", 10);
    if (kind == LEARNER) {
        deliver_to(s1, "S3", 4);
        // S3 has every entry; its lagging state machine is no reason to send
        // it another message.
        CHK_EQ( s1.raftServer->get_last_log_idx(),
                s1.fNet->getPeerMatchedIdx(s1.raftServer.get(), 3) );
        CHK_Z( s1.fNet->getNumPendingReqs("S3") );
    }
    CHK_EQ( new_idx,
            s1.fNet->getPeer(s1.raftServer.get(), 2)->get_sm_committed_idx() );
    uint64_t s3_sm_idx =
        s1.fNet->getPeer(s1.raftServer.get(), 3)->get_sm_committed_idx();
    CHK_GT( s3_sm_idx, (uint64_t)0 );
    CHK_GT( new_idx, s3_sm_idx );
    if (kind == LEAVING) {
        CHK_EQ( 3, s1.fNet->getSrvToLeave(s1.raftServer.get())->get_id() );
    }
    if (kind == NEW_JOINER) {
        // Within `max_append_size_` of the commit index: not excluded as
        // unhealthy.
        CHK_GTEQ( s1.fNet->getPeerMatchedIdx(s1.raftServer.get(), 3) + max_append,
                  s1.raftServer->get_committed_log_idx() );
    }
    CHK_EQ( kind == NEW_JOINER, is_s3_new_joiner(s1) );

    ea.wait_ms(COMMIT_TIMEOUT_SEC * 1000);
    CHK_TRUE( ret->has_result() );
    CHK_EQ( cmd_result_code::OK, ret->get_result_code() );

    // S2 is a voter: while its state machine lags, the result waits.
    s2.raftServer->pause_state_machine_execution(1000);
    CHK_TRUE( s2.raftServer->is_state_machine_execution_paused() );
    EventAwaiter ea_voter;
    ptr<raft_result> ret_voter = append_one(s1);
    CHK_TRUE( ret_voter->get_accepted() );
    ulong voter_idx = s1.raftServer->get_last_log_idx();
    raft_result::handler_type handler_voter =
        [&ea_voter](ptr<buffer>&, ptr<std::exception>&) { ea_voter.invoke(); };
    ret_voter->when_ready(handler_voter);

    deliver_to(s1, "S2", 10);
    CHK_Z( wait_for_sm_exec({&s1}, COMMIT_TIMEOUT_SEC) );
    CHK_EQ( voter_idx, s1.raftServer->get_committed_log_idx() );
    deliver_to(s1, "S2", 10);
    CHK_GT( voter_idx,
            s1.fNet->getPeer(s1.raftServer.get(), 2)->get_sm_committed_idx() );
    // A lagging voter keeps getting messages that report its progress.
    CHK_EQ( s1.raftServer->get_last_log_idx(),
            s1.fNet->getPeerMatchedIdx(s1.raftServer.get(), 2) );
    CHK_GT( s1.fNet->getNumPendingReqs("S2"), 0 );
    CHK_EQ( kind == NEW_JOINER, is_s3_new_joiner(s1) );
    CHK_FALSE( ret_voter->has_result() );

    s2.raftServer->resume_state_machine_execution();
    CHK_Z( wait_for_sm_exec({&s1, &s2}, COMMIT_TIMEOUT_SEC) );
    deliver_to(s1, "S2", 10);
    CHK_EQ( voter_idx,
            s1.fNet->getPeer(s1.raftServer.get(), 2)->get_sm_committed_idx() );
    ea_voter.wait_ms(COMMIT_TIMEOUT_SEC * 1000);
    CHK_TRUE( ret_voter->has_result() );
    CHK_EQ( cmd_result_code::OK, ret_voter->get_result_code() );

    if (kind == LEARNER) {
        s3.raftServer->resume_state_machine_execution();
    }

    fail_pending_requests(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

// S1 stops answering S2. S2's pre-votes get no response until the automatic
// adjustment for two voters sets quorum 1, and S2 then elects itself.
static int s2_adjusts_quorum_and_leads(RaftPkg& s2) {
    raft_params param = s2.raftServer->get_current_params();
    param.auto_adjust_quorum_for_small_cluster_ = true;
    // S1 stays behind the log of S2, so S2 as the leader does not take it
    // for recovered.
    param.stale_log_gap_ = 0;
    s2.raftServer->update_params(param);
    CHK_EQ( 2, s2.fNet->getNumVotingMembers(s2.raftServer.get()) );

    const int32 rounds = raft_server::get_raft_limits().vote_limit_ + 3;
    for (int32 ii = 0; ii < rounds && !s2.raftServer->is_leader(); ++ii) {
        s2.fTimer->invoke( timer_task_type::election_timer );
    }
    CHK_TRUE( s2.raftServer->is_leader() );
    CHK_EQ( 1, s2.raftServer->get_current_params().custom_commit_quorum_size_ );
    CHK_EQ( 1, s2.raftServer->get_current_params().custom_election_quorum_size_ );
    return 0;
}

static int launch_s1_s2_s3(RaftPkg& s1,
                           RaftPkg& s2,
                           RaftPkg& s3,
                           size_t kind) {
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};
    CHK_Z( launch_servers( pkgs ) );
    if (kind == LEARNER) {
        CHK_Z( make_group( pkgs ) );
    } else {
        CHK_Z( make_group( {&s1, &s2} ) );
    }

    for (RaftPkg* pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        if (kind == NEW_JOINER) {
            param.use_new_joiner_type_ = true;
        }
        pp->raftServer->update_params(param);
    }

    if (kind == LEARNER) {
        CHK_Z( make_s3_learner(s1, pkgs) );
    } else if (kind == NEW_JOINER) {
        CHK_Z( add_s3_new_joiner(s1, s2, s3) );
        CHK_TRUE( s2.fNet->getPeer(s2.raftServer.get(), 3)->is_new_joiner() );
    }
    CHK_TRUE( s1.raftServer->is_leader() );
    return 0;
}

// S1 and S2 are the voters; S3 is not in the group, a learner or a new
// joiner. A leader that steps down restores the quorum the automatic
// adjustment for two voters set, also after the parameters were read and
// written back, and only once.
int non_voter_does_not_keep_adjusted_quorum_test(size_t kind) {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_s1_s2_s3(s1, s2, s3, kind) );
    CHK_Z( s2_adjusts_quorum_and_leads(s2) );

    raft_params param = s2.raftServer->get_current_params();
    s2.raftServer->update_params(param);
    CHK_EQ( 1, s2.raftServer->get_current_params().custom_commit_quorum_size_ );

    s2.fNet->forceBecomeFollower(s2.raftServer.get());
    CHK_EQ( 0, s2.raftServer->get_current_params().custom_commit_quorum_size_ );
    CHK_EQ( 0, s2.raftServer->get_current_params().custom_election_quorum_size_ );

    // The restored adjustment is over: a quorum of 1 set by hand now stays.
    param = s2.raftServer->get_current_params();
    param.custom_commit_quorum_size_ = 1;
    param.custom_election_quorum_size_ = 1;
    s2.raftServer->update_params(param);
    s2.fNet->forceBecomeFollower(s2.raftServer.get());
    CHK_EQ( 1, s2.raftServer->get_current_params().custom_commit_quorum_size_ );
    CHK_EQ( 1, s2.raftServer->get_current_params().custom_election_quorum_size_ );

    if (kind == NO_NON_VOTER) {
        fail_pending_requests({&s1, &s2});
    } else {
        fail_pending_requests(pkgs);
    }
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

// A quorum set by hand stays when the server steps down: 1 on a two-voter
// leader (mode 0), or a commit and an election quorum of which at least one
// is not 1, written over an automatic adjustment (modes 1 to 3).
int hand_set_quorum_stays_test(size_t mode) {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    std::vector<RaftPkg*> pkgs = {&s1, &s2};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );
    CHK_TRUE( s1.raftServer->is_leader() );

    const int32 commit_q[] = {1, 2, 2, 1};
    const int32 election_q[] = {1, 2, 1, 2};
    RaftPkg& leader = mode ? s2 : s1;
    if (mode) {
        CHK_Z( s2_adjusts_quorum_and_leads(s2) );
    }

    raft_params param = leader.raftServer->get_current_params();
    param.auto_adjust_quorum_for_small_cluster_ = true;
    param.custom_commit_quorum_size_ = commit_q[mode];
    param.custom_election_quorum_size_ = election_q[mode];
    leader.raftServer->update_params(param);

    leader.fNet->forceBecomeFollower(leader.raftServer.get());
    CHK_EQ( commit_q[mode],
            leader.raftServer->get_current_params().custom_commit_quorum_size_ );
    CHK_EQ( election_q[mode],
            leader.raftServer->get_current_params().custom_election_quorum_size_ );

    fail_pending_requests(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

// S2 leads with the adjusted quorum 1, and S3 is a learner. Once S2 makes
// S3 a voter, the adjusted quorum does not stay for three voters.
int adjusted_quorum_ends_when_voters_change_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_s1_s2_s3(s1, s2, s3, LEARNER) );
    CHK_Z( s2_adjusts_quorum_and_leads(s2) );

    // S2 commits the config entry of its term alone.
    ulong leader_idx = s2.raftServer->get_last_log_idx();
    for (size_t ii = 0; ii < 5; ++ii) {
        if (s2.raftServer->get_committed_log_idx() >= leader_idx) break;
        s2.fTimer->invoke( timer_task_type::heartbeat_timer );
        s2.fNet->execReqResp("S3");
        CHK_Z( wait_for_sm_exec({&s2}, COMMIT_TIMEOUT_SEC) );
    }
    CHK_GTEQ( s2.raftServer->get_committed_log_idx(), leader_idx );
    CHK_EQ( 1, s2.raftServer->get_current_params().custom_commit_quorum_size_ );

    CHK_TRUE( s2.raftServer->flip_learner_flag(3, false)->get_accepted() );
    ulong flip_idx = s2.raftServer->get_last_log_idx();
    for (size_t ii = 0; ii < 5; ++ii) {
        if (s2.raftServer->get_target_committed_log_idx() >= flip_idx) break;
        s2.fTimer->invoke( timer_task_type::heartbeat_timer );
        s2.fNet->execReqResp("S3");
    }
    CHK_GTEQ( s2.raftServer->get_target_committed_log_idx(), flip_idx );
    CHK_Z( wait_for_sm_exec({&s2}, COMMIT_TIMEOUT_SEC) );

    CHK_FALSE( s2.raftServer->get_srv_config(3)->is_learner() );
    CHK_EQ( 3, s2.fNet->getNumVotingMembers(s2.raftServer.get()) );
    CHK_EQ( 0, s2.raftServer->get_current_params().custom_commit_quorum_size_ );
    CHK_EQ( 0, s2.raftServer->get_current_params().custom_election_quorum_size_ );

    fail_pending_requests(pkgs);
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int main(int argc, char** argv) {
    TestSuite ts(argc, argv);

    ts.options.printTestMessage = true;

    // Disable reconnection timer for deterministic test.
    debugging_options::get_instance().disable_reconn_backoff_ = true;

    ts.doTest( "basic test",
               basic_test );

    ts.doTest( "initiate vote test",
               initiate_vote_test );

    ts.doTest( "new joiner take over test",
               new_joiner_take_over_test );

    ts.doTest( "learner to normal test",
               learner_to_normal_test );

    ts.doTest( "log sync with async snapshot io test",
               log_sync_with_async_snapshot_io_test );

    ts.doTest( "rejoin with committed state test",
               rejoin_with_committed_state_test );

    ts.doTest( "promotion keeps pending user ctx test",
               promotion_keeps_pending_user_ctx_test );

    ts.doTest( "promotion waits for leave test",
               promotion_waits_for_leave_test );

    ts.doTest( "non voter snapshot keeps commit quorum test",
               non_voter_snapshot_keeps_commit_quorum_test,
               TestRange<size_t>({LEARNER, LEAVING, NEW_JOINER}) );

    ts.doTest( "non voter removal keeps snapshot exclusion test",
               non_voter_removal_keeps_snapshot_exclusion_test,
               TestRange<size_t>({LEARNER, NEW_JOINER}) );

    ts.doTest( "non voter is not a stale peer test",
               non_voter_is_not_a_stale_peer_test,
               TestRange<size_t>({LEARNER, LEAVING, NEW_JOINER}) );

    ts.doTest( "non voter does not hold back result test",
               non_voter_does_not_hold_back_result_test,
               TestRange<size_t>({LEARNER, LEAVING, NEW_JOINER}) );

    ts.doTest( "non voter does not keep adjusted quorum test",
               non_voter_does_not_keep_adjusted_quorum_test,
               TestRange<size_t>({NO_NON_VOTER, LEARNER, NEW_JOINER}) );

    ts.doTest( "hand set quorum stays test",
               hand_set_quorum_stays_test,
               TestRange<size_t>({0, 1, 2, 3}) );

    ts.doTest( "adjusted quorum ends when voters change test",
               adjusted_quorum_ends_when_voters_change_test );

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

