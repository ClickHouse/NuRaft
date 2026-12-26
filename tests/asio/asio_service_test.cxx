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

#include "buffer_serializer.hxx"
#include "crc32.hxx"
#include "debugging_options.hxx"
#include "in_memory_log_store.hxx"
#include "peer.hxx"
#include "raft_server_handler.hxx"
#include "raft_package_asio.hxx"
#include "asio_test_common.hxx"
#include "snapshot_sync_ctx.hxx"

#include "event_awaiter.hxx"
#include "test_common.h"

#ifdef USE_BOOST_ASIO
    #include <boost/asio.hpp>
    using namespace boost;
    using asio_error_code = system::error_code;
#else
    #include <asio.hpp>
    using asio_error_code = asio::error_code;
#endif

#include <atomic>
#include <future>
#include <thread>
#include <unordered_map>

#include <stdio.h>

using namespace nuraft;
using namespace raft_functional_common;

static bool flag_bg_snapshot_io = false;

namespace asio_service_test {

class AsioPeerInspector : public raft_server_handler
{
public:
    static bool asyncSnapshotRequestInProgress(raft_server* srv, int32 peer_id)
    {
        auto& peers = get_peers(srv);
        auto it = peers.find(peer_id);
        if (it == peers.end())
        {
            return false;
        }

        ptr<snapshot_sync_ctx> sync_ctx = it->second->get_snapshot_sync_ctx();
        return sync_ctx && sync_ctx->is_async_snapshot_request_in_progress();
    }

    static bool asyncSnapshotTransferStarted(raft_server* srv, int32 peer_id)
    {
        auto& peers = get_peers(srv);
        auto it = peers.find(peer_id);
        if (it == peers.end())
        {
            return false;
        }

        ptr<snapshot_sync_ctx> sync_ctx = it->second->get_snapshot_sync_ctx();
        return sync_ctx && sync_ctx->is_async_snapshot_transfer_started();
    }
};

int make_group_test() {
    reset_log_files();

    std::string s1_addr = "localhost:20010";
    std::string s2_addr = "localhost:20020";
    std::string s3_addr = "localhost:20030";

    RaftAsioPkg s1(1, s1_addr);
    RaftAsioPkg s2(2, s2_addr);
    RaftAsioPkg s3(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {&s1, &s2, &s3};

    _msg("launching asio-raft servers\n");
    CHK_Z( launch_servers(pkgs, false) );

    _msg("organizing raft group\n");
    CHK_Z( make_group(pkgs) );

    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_EQ(1, s1.raftServer->get_leader());
    CHK_EQ(1, s2.raftServer->get_leader());
    CHK_EQ(1, s3.raftServer->get_leader());

    // Sleep a while and check peer info.
    for (auto& entry: {s2, s3}) {
        // Non leader should not accept this API.
        raft_server::peer_info pi = entry.raftServer->get_peer_info(1);
        CHK_EQ(-1, pi.id_);

        std::vector<raft_server::peer_info> v_pi = entry.raftServer->get_peer_info_all();
        CHK_Z(v_pi.size());
    }

    for (auto srv_id: {2, 3}) {
        raft_server::peer_info pi = s1.raftServer->get_peer_info(srv_id);
        uint64_t last_log_idx = s1.raftServer->get_last_log_idx();
        CHK_EQ(srv_id, pi.id_);
        CHK_EQ(last_log_idx, pi.last_log_idx_);
        TestSuite::Msg mm;
        mm << "srv " << pi.id_ << ": " << pi.last_log_idx_ << ", responded " << std::fixed
           << std::setprecision(1) << pi.last_succ_resp_us_ / 1000.0 << " ms ago"
           << std::endl;
    }

    // Sleep a while and get all info.
    TestSuite::sleep_ms(10);

    std::vector<raft_server::peer_info> v_pi = s1.raftServer->get_peer_info_all();
    CHK_GT(v_pi.size(), 0);
    for (raft_server::peer_info& pi: v_pi) {
        uint64_t last_log_idx = s1.raftServer->get_last_log_idx();
        CHK_EQ(last_log_idx, pi.last_log_idx_);
        TestSuite::Msg mm;
        mm << "srv " << pi.id_ << ": " << pi.last_log_idx_ << ", responded " << std::fixed
           << std::setprecision(1) << pi.last_succ_resp_us_ / 1000.0 << " ms ago"
           << std::endl;
    }

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    TestSuite::sleep_sec(1, "shutting down");

    SimpleLogger::shutdown();
    return 0;
}

int become_follower_test() {
    reset_log_files();

    std::string s1_addr = "localhost:20010";
    std::string s2_addr = "localhost:20020";
    std::string s3_addr = "localhost:20030";

    RaftAsioPkg s1(1, s1_addr);
    RaftAsioPkg s2(2, s2_addr);
    RaftAsioPkg s3(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {&s1, &s2, &s3};

    _msg("launching asio-raft servers\n");

    std::set<int> got_become_follower;
    raft_server::init_options i_opt;
    i_opt.raft_callback_ = [&](cb_func::Type type, cb_func::Param* param)
        -> cb_func::ReturnCode {
        if (type == cb_func::BecomeFollower) {
            got_become_follower.insert(param->myId);
        }
        return cb_func::ReturnCode::Ok;
    };
    CHK_Z( launch_servers(pkgs, false, false, true, i_opt) );

    _msg("organizing raft group\n");
    CHK_Z( make_group(pkgs) );

    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_EQ(1, s1.raftServer->get_leader());
    CHK_EQ(1, s2.raftServer->get_leader());
    CHK_EQ(1, s3.raftServer->get_leader());

    std::unordered_set<int> expected_followers = {2, 3};
    for (auto& entry: got_become_follower) {
        CHK_TRUE( expected_followers.find(entry) != expected_followers.end() );
        _msg("server %d got become_follower callback\n", entry);
    }

    // Now update leader to use `new_joiner` option.
    for (auto& entry: pkgs) {
        raft_params param = entry->raftServer->get_current_params();
        param.use_new_joiner_type_ = true;
        entry->raftServer->update_params(param);
    }

    // Launch S4 and add it to S1.
    std::string s4_addr = "localhost:20040";
    RaftAsioPkg s4(4, s4_addr);
    pkgs.push_back(&s4);
    CHK_Z( launch_servers({&s4}, false, false, true, i_opt) );

    s1.raftServer->add_srv( *(s4.getTestMgr()->get_srv_config()) );
    // Wait longer than upper timeout.
    TestSuite::sleep_sec(1);

    // S4 should be a follower.
    expected_followers.insert(4);
    for (auto& entry: got_become_follower) {
        CHK_TRUE( expected_followers.find(entry) != expected_followers.end() );
        _msg("server %d got become_follower callback\n", entry);
    }

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    s4.raftServer->shutdown();
    TestSuite::sleep_sec(1, "shutting down");

    SimpleLogger::shutdown();
    return 0;
}

int leader_election_test(bool crc_on_entire_message) {
    reset_log_files();

    std::string s1_addr = "tcp://localhost:20010";
    std::string s2_addr = "tcp://localhost:20020";
    std::string s3_addr = "tcp://localhost:20030";

    RaftAsioPkg* s1 = new RaftAsioPkg(1, s1_addr);
    RaftAsioPkg* s2 = new RaftAsioPkg(2, s2_addr);
    RaftAsioPkg* s3 = new RaftAsioPkg(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {s1, s2, s3};
    for (auto& pp: pkgs) {
        pp->setCrcOnEntireMessage(crc_on_entire_message);
    }

    _msg("launching asio-raft servers\n");
    CHK_Z( launch_servers(pkgs, false) );

    _msg("organizing raft group\n");
    CHK_Z( make_group(pkgs) );

    CHK_TRUE( s1->raftServer->is_leader() );
    CHK_EQ(1, s1->raftServer->get_leader());
    CHK_EQ(1, s2->raftServer->get_leader());
    CHK_EQ(1, s3->raftServer->get_leader());

    s1->raftServer->shutdown();
    s1->stopAsio();
    delete s1;
    TestSuite::sleep_sec(2, "leader election is happening");

    s1 = new RaftAsioPkg(1, s1_addr);
    s1->initServer();
    TestSuite::sleep_sec(1, "restart previous leader");

    // Leader should be 2 or 3.
    int cur_leader = s2->raftServer->get_leader();
    _msg("new leader id: %d\n", cur_leader);

    CHK_EQ(cur_leader, s1->raftServer->get_leader());
    CHK_EQ(cur_leader, s3->raftServer->get_leader());
    CHK_FALSE( s1->raftServer->is_leader() );

    // Now manually yield leadership.
    RaftAsioPkg* leader_pkg = pkgs[cur_leader - 1];
    leader_pkg->raftServer->yield_leadership();
    TestSuite::sleep_sec(2, "yield leadership, "
                            "leader election is happening again");

    // New leader should have been elected.
    cur_leader = s1->raftServer->get_leader();
    _msg("new leader id: %d\n", cur_leader);

    CHK_EQ(cur_leader, s1->raftServer->get_leader());
    CHK_EQ(cur_leader, s2->raftServer->get_leader());
    CHK_EQ(cur_leader, s3->raftServer->get_leader());

    s1->raftServer->shutdown();
    s2->raftServer->shutdown();
    s3->raftServer->shutdown();
    TestSuite::sleep_sec(1, "shutting down");

    s1->stopAsio();
    s2->stopAsio();
    s3->stopAsio();
    delete s1;
    delete s2;
    delete s3;

    SimpleLogger::shutdown();
    return 0;
}

int ssl_test() {
    reset_log_files();

    std::string s1_addr = "localhost:20010";
    std::string s2_addr = "localhost:20020";
    std::string s3_addr = "localhost:20030";

    RaftAsioPkg s1(1, s1_addr);
    RaftAsioPkg s2(2, s2_addr);
    RaftAsioPkg s3(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {&s1, &s2, &s3};

    _msg("launching asio-raft servers with SSL\n");
    CHK_Z( launch_servers(pkgs, true) );

    _msg("organizing raft group\n");
    CHK_Z( make_group(pkgs) );

    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_EQ(1, s1.raftServer->get_leader());
    CHK_EQ(1, s2.raftServer->get_leader());
    CHK_EQ(1, s3.raftServer->get_leader());

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    TestSuite::sleep_sec(1, "shutting down");

    s1.stopAsio();
    s2.stopAsio();
    s3.stopAsio();

    SimpleLogger::shutdown();
    return 0;
}

int async_append_handler_test() {
    reset_log_files();

    std::string s1_addr = "tcp://127.0.0.1:20010";
    std::string s2_addr = "tcp://127.0.0.1:20020";
    std::string s3_addr = "tcp://127.0.0.1:20030";

    RaftAsioPkg s1(1, s1_addr);
    RaftAsioPkg s2(2, s2_addr);
    RaftAsioPkg s3(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {&s1, &s2, &s3};

    _msg("launching asio-raft servers\n");
    CHK_Z( launch_servers(pkgs, false) );

    _msg("organizing raft group\n");
    CHK_Z( make_group(pkgs) );

    // Set async.
    for (auto& entry: pkgs) {
        RaftAsioPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    // Append messages asynchronously.
    const size_t NUM = 10;
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    std::list<ulong> idx_list;
    std::mutex idx_list_lock;
    for (size_t ii=0; ii<NUM; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        cmd_result< ptr<buffer> >::handler_type my_handler =
            std::bind( async_handler,
                       &idx_list,
                       &idx_list_lock,
                       std::placeholders::_1,
                       std::placeholders::_2 );
        ret->when_ready( my_handler );

        handlers.push_back(ret);
    }
    TestSuite::sleep_sec(1, "replication");

    // Now all async handlers should have result.
    {
        std::lock_guard<std::mutex> l(idx_list_lock);
        CHK_EQ(NUM, idx_list.size());
    }

    // State machine should be identical.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    TestSuite::sleep_sec(1, "shutting down");

    SimpleLogger::shutdown();
    return 0;
}

int async_append_handler_with_order_inversion_test() {
    reset_log_files();

    std::string s1_addr = "tcp://127.0.0.1:20010";
    std::string s2_addr = "tcp://127.0.0.1:20020";
    std::string s3_addr = "tcp://127.0.0.1:20030";

    RaftAsioPkg s1(1, s1_addr);
    RaftAsioPkg s2(2, s2_addr);
    RaftAsioPkg s3(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {&s1, &s2, &s3};

    _msg("launching asio-raft servers\n");
    CHK_Z( launch_servers(pkgs, false) );

    _msg("organizing raft group\n");
    CHK_Z( make_group(pkgs) );

    // Set async.
    for (auto& entry: pkgs) {
        RaftAsioPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    // Set debugging parameter to inject sleep after the result is registered,
    // so that the write is committed before `append_entries` returns.
    debugging_options::get_instance().handle_cli_req_sleep_us_ =
        RaftAsioPkg::HEARTBEAT_MS * 1500;

    TestSuite::GcFunc gcf([](){ // Auto rollback.
        debugging_options::get_instance().handle_cli_req_sleep_us_ = 0;
    });

    std::atomic<bool> handler_invoked(false);
    {
        std::string test_msg = "test" + std::to_string(1234);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries({msg});
        ret->when_ready( [&handler_invoked]
                         ( cmd_result< ptr<buffer> >& result,
                           ptr<std::exception>& err ) -> int {
            CHK_NONNULL(result.get());
            handler_invoked = true;
            return 0;
        });
        CHK_TRUE(ret->get_accepted());
    }
    TestSuite::sleep_sec(1, "wait for handler");

    // The handler should have been invoked.
    CHK_TRUE(handler_invoked);

    // State machine should be identical.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    TestSuite::sleep_sec(1, "shutting down");

    SimpleLogger::shutdown();
    return 0;
}

int global_mgr_basic_test() {
    reset_log_files();

    nuraft_global_mgr::init();

    std::string s1_addr = "127.0.0.1:20010";
    std::string s2_addr = "127.0.0.1:20020";
    std::string s3_addr = "127.0.0.1:20030";

    RaftAsioPkg s1(1, s1_addr);
    RaftAsioPkg s2(2, s2_addr);
    RaftAsioPkg s3(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers(pkgs, false, true) );

    _msg("organizing raft group\n");
    CHK_Z( make_group(pkgs) );

    // Set async.
    for (auto& entry: pkgs) {
        RaftAsioPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_EQ(1, s1.raftServer->get_leader());
    CHK_EQ(1, s2.raftServer->get_leader());
    CHK_EQ(1, s3.raftServer->get_leader());
    TestSuite::sleep_sec(1, "wait for Raft group ready");

    const size_t NUM_OP = 500;
    TestSuite::Progress prog(NUM_OP, "append op");
    for (size_t ii=0; ii<NUM_OP; ++ii) {
        std::string msg_str = std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(sizeof(uint32_t) + msg_str.size());
        buffer_serializer bs(msg);
        bs.put_str(msg_str);
        s1.raftServer->append_entries( {msg} );
        // To utilize thread pool, have enough break time
        // between each `append_entries`. If we don't have this,
        // append_entries's response handler will trigger the
        // next request, not by the global thread pool.
        TestSuite::sleep_ms(10);
        prog.update(ii);
    }
    prog.done();
    TestSuite::sleep_sec(1, "wait for replication");

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    TestSuite::sleep_sec(1, "shutting down");

    SimpleLogger::shutdown();
    nuraft_global_mgr::shutdown();
    return 0;
}

int global_mgr_heavy_test() {
    reset_log_files();

    nuraft_global_config g_config;
    g_config.num_commit_threads_ = 2;
    g_config.num_append_threads_ = 2;
    nuraft_global_mgr::init(g_config);
    const size_t NUM_SERVERS = 50;

    std::vector<RaftAsioPkg*> pkgs;
    for (size_t ii = 0; ii < NUM_SERVERS; ++ii) {
        std::string addr = "127.0.0.1:" + std::to_string(20000 + (ii+1) * 10);
        RaftAsioPkg* pkg = new RaftAsioPkg(ii+1, addr);
        pkgs.push_back(pkg);
    }

    CHK_Z( launch_servers(pkgs, false, true) );
    TestSuite::sleep_sec(1, "wait for Raft group ready");

    // Set async.
    for (auto& entry: pkgs) {
        RaftAsioPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    for (size_t ii=0; ii<500; ++ii) {
        std::string msg_str = std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(sizeof(uint32_t) + msg_str.size());
        buffer_serializer bs(msg);
        bs.put_str(msg_str);

        for (auto& entry: pkgs) {
            RaftAsioPkg* pkg = entry;
            pkg->raftServer->append_entries( {msg} );
        }
    }
    TestSuite::sleep_sec(1, "wait for replication");

    for (auto& entry: pkgs) {
        RaftAsioPkg* pkg = entry;
        pkg->raftServer->shutdown();
        delete pkg;
    }
    TestSuite::sleep_sec(1, "shutting down");

    SimpleLogger::shutdown();
    nuraft_global_mgr::shutdown();
    return 0;
}

int leadership_transfer_test() {
    reset_log_files();

    std::string s1_addr = "tcp://localhost:20010";
    std::string s2_addr = "tcp://localhost:20020";
    std::string s3_addr = "tcp://localhost:20030";

    RaftAsioPkg* s1 = new RaftAsioPkg(1, s1_addr);
    RaftAsioPkg* s2 = new RaftAsioPkg(2, s2_addr);
    RaftAsioPkg* s3 = new RaftAsioPkg(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {s1, s2, s3};

    _msg("launching asio-raft servers\n");
    CHK_Z( launch_servers(pkgs, false) );

    _msg("organizing raft group\n");
    CHK_Z( make_group(pkgs) );

    CHK_TRUE( s1->raftServer->is_leader() );
    CHK_EQ(1, s1->raftServer->get_leader());
    CHK_EQ(1, s2->raftServer->get_leader());
    CHK_EQ(1, s3->raftServer->get_leader());

    // Set the priority of S2 to 10.
    CHK_EQ( raft_server::PrioritySetResult::SET, s1->raftServer->set_priority(2, 10) );
    TestSuite::sleep_ms(500, "set priority of S2");

    // Set the priority of S3 to 5.
    CHK_EQ( raft_server::PrioritySetResult::SET, s1->raftServer->set_priority(3, 5) );
    TestSuite::sleep_ms(500, "set priority of S3");

    // Yield the leadership to S2.
    s1->raftServer->yield_leadership(false, 2);
    TestSuite::sleep_sec(1, "yield leadership to S2");

    // Now S2 should be the leader.
    CHK_TRUE( s2->raftServer->is_leader() );
    CHK_EQ(2, s1->raftServer->get_leader());
    CHK_EQ(2, s2->raftServer->get_leader());
    CHK_EQ(2, s3->raftServer->get_leader());

    // Leadership transfer shouldn't happen.
    TestSuite::sleep_sec(1, "wait more");
    CHK_TRUE( s2->raftServer->is_leader() );

    // Now set the parameter to enable transfer.
    raft_params params = s2->raftServer->get_current_params();
    params.leadership_transfer_min_wait_time_ = 1000;
    s2->raftServer->update_params(params);

    // S1 should be the leader now.
    TestSuite::sleep_sec(1, "enable transfer and wait");
    CHK_TRUE( s1->raftServer->is_leader() );
    CHK_EQ(1, s1->raftServer->get_leader());
    CHK_EQ(1, s2->raftServer->get_leader());
    CHK_EQ(1, s3->raftServer->get_leader());

    // Shutdown S3
    s3->raftServer->shutdown();
    s3->stopAsio();
    delete s3;

    // Wait enough time so that S1 can detect S3's failure.
    TestSuite::sleep_sec(2, "shutdown S3 and wait");

    // Set the parameter to enable transfer (S1).
    s1->raftServer->update_params(params);

    // Set S2's priority higher than S1
    CHK_EQ( raft_server::PrioritySetResult::SET, s1->raftServer->set_priority(2, 100) );

    // Due to S3, transfer shouldn't happen.
    TestSuite::sleep_sec(2, "set priority of S2 and wait");
    CHK_TRUE( s1->raftServer->is_leader() );

    s3 = new RaftAsioPkg(3, s3_addr);
    s3->initServer();
    TestSuite::sleep_sec(2, "restart S3");

    // Now leader trasnfer should happen.
    CHK_TRUE( s2->raftServer->is_leader() );
    CHK_EQ(2, s1->raftServer->get_leader());
    CHK_EQ(2, s2->raftServer->get_leader());
    CHK_EQ(2, s3->raftServer->get_leader());

    s1->raftServer->shutdown();
    s2->raftServer->shutdown();
    s3->raftServer->shutdown();
    TestSuite::sleep_sec(1, "shutting down");

    s1->stopAsio();
    s2->stopAsio();
    s3->stopAsio();
    delete s1;
    delete s2;
    delete s3;

    SimpleLogger::shutdown();
    return 0;
}

int auto_forwarding_timeout_test() {
    std::string s1_addr = "127.0.0.1:20010";
    std::string s2_addr = "127.0.0.1:20020";
    std::string s3_addr = "127.0.0.1:20030";

    RaftAsioPkg s1(1, s1_addr);
    RaftAsioPkg s2(2, s2_addr);
    RaftAsioPkg s3(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {&s1, &s2, &s3};

    raft_server::init_options opt;

    /// Make leader quite slow
    opt.raft_callback_ = [](cb_func::Type type, cb_func::Param* param)
                         -> cb_func::ReturnCode {
        if (type == cb_func::Type::AppendLogs) {
            TestSuite::sleep_ms(150);
        }
        return cb_func::ReturnCode::Ok;
    };

    CHK_Z( launch_servers(pkgs, false, false, true, opt) );

    _msg("organizing raft group\n");
    CHK_Z( make_group(pkgs) );

    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_EQ(1, s1.raftServer->get_leader());
    CHK_EQ(1, s2.raftServer->get_leader());
    CHK_EQ(1, s3.raftServer->get_leader());

    for (auto& entry: pkgs) {
        RaftAsioPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.auto_forwarding_ = true;
        pp->raftServer->update_params(param);
    }

    std::string test_msg = "test";
    ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
    msg->put(test_msg);

    // Forwarded as expected
    auto ret1 = s3.raftServer->append_entries({msg});
    CHK_TRUE(ret1->get_accepted());
    CHK_EQ(nuraft::cmd_result_code::OK, ret1->get_result_code());

    for (auto& entry: pkgs) {
        RaftAsioPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.auto_forwarding_req_timeout_ = 100;
        pp->raftServer->update_params(param);
    }

    auto ret2 = s3.raftServer->append_entries({msg});

    // Timeout happened
    CHK_FALSE(ret2->get_accepted());

    for (auto& entry: pkgs) {
        RaftAsioPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.auto_forwarding_req_timeout_ = 0;
        pp->raftServer->update_params(param);
    }

    // Work again
    auto ret3 = s3.raftServer->append_entries({msg});
    CHK_TRUE(ret3->get_accepted());
    CHK_EQ(nuraft::cmd_result_code::OK, ret3->get_result_code());

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    TestSuite::sleep_sec(1, "shutting down");

    SimpleLogger::shutdown();

    return 0;
}

int auto_forwarding_test(bool async) {
    reset_log_files();

    std::string s1_addr = "tcp://127.0.0.1:20010";
    std::string s2_addr = "tcp://127.0.0.1:20020";
    std::string s3_addr = "tcp://127.0.0.1:20030";

    RaftAsioPkg s1(1, s1_addr);
    RaftAsioPkg s2(2, s2_addr);
    RaftAsioPkg s3(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {&s1, &s2, &s3};

    _msg("launching asio-raft servers\n");
    CHK_Z( launch_servers(pkgs, false) );

    _msg("organizing raft group\n");
    CHK_Z( make_group(pkgs) );

    // Set async.
    for (auto& entry: pkgs) {
        RaftAsioPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.auto_forwarding_ = true;
        param.auto_forwarding_max_connections_ = 2;
        if (async) {
            param.return_method_ = raft_params::async_handler;
        }
        pp->raftServer->update_params(param);
    }

    // Append messages in parallel into S2 (follower).
    struct MsgArgs : TestSuite::ThreadArgs {
        size_t ii;
    };

    std::mutex handlers_lock;
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    auto send_msg = [&](TestSuite::ThreadArgs* t_args) -> int {
        MsgArgs* args = (MsgArgs*)t_args;
        std::string test_msg = "test" + std::to_string(args->ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s2.raftServer->append_entries( {msg} );

        std::lock_guard<std::mutex> l(handlers_lock);
        handlers.push_back(ret);
        return 0;
    };

    const size_t NUM_PARALLEL_MSGS = 20;
    std::vector<TestSuite::ThreadHolder> th(NUM_PARALLEL_MSGS);
    std::vector<MsgArgs> m_args(NUM_PARALLEL_MSGS);
    for (size_t ii = 0; ii < NUM_PARALLEL_MSGS; ++ii) {
        m_args[ii].ii = ii;
        th[ii].spawn(&m_args[ii], send_msg, nullptr);
    }
    TestSuite::sleep_sec(1, "replication");
    for (size_t ii = 0; ii < NUM_PARALLEL_MSGS; ++ii) {
        th[ii].join();
        CHK_Z(th[ii].getResult());
    }

    // All messages should have been committed in the state machine.
    for (size_t ii = 0; ii < NUM_PARALLEL_MSGS; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        CHK_GT(s1.getTestSm()->isCommitted(test_msg), 0);
    }

    // All handlers should have the result.
    {
        std::set<uint64_t> commit_results;
        std::lock_guard<std::mutex> l(handlers_lock);
        for (auto& handler: handlers) {
            ptr<buffer> h_result = handler->get();
            CHK_NONNULL(h_result);
            CHK_EQ(8, h_result->size());
            buffer_serializer bs(h_result);
            uint64_t val = bs.get_u64();
            commit_results.insert(val);
        }
        // All messages should have delivered their results.
        CHK_EQ(NUM_PARALLEL_MSGS, commit_results.size());
    }

    // State machine should be identical.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    TestSuite::sleep_sec(1, "shutting down");

    SimpleLogger::shutdown();
    return 0;
}

int priority_change_forwarded_for_unknown_server_test() {
    reset_log_files();

    std::string s1_addr = "tcp://127.0.0.1:20010";
    std::string s2_addr = "tcp://127.0.0.1:20020";
    std::string s3_addr = "tcp://127.0.0.1:20030";

    RaftAsioPkg s1(1, s1_addr);
    RaftAsioPkg s2(2, s2_addr);
    RaftAsioPkg s3(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {&s1, &s2, &s3};

    _msg("launching asio-raft servers\n");
    CHK_Z( launch_servers(pkgs, false) );

    _msg("organizing raft group\n");
    CHK_Z( make_group(pkgs) );

    for (auto& entry: pkgs) {
        RaftAsioPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.auto_forwarding_ = true;
        param.auto_forwarding_req_timeout_ = 5000;
        pp->raftServer->update_params(param);
    }

    // In blocking mode a follower returns the leader's decision.
    CHK_TRUE( s2.raftServer->set_priority_v2(3, 42) );
    bool replicated = false;
    for (size_t ii = 0; ii < 50 && !replicated; ++ii) {
        TestSuite::sleep_ms(RaftAsioPkg::HEARTBEAT_MS, "wait for replication");
        replicated = true;
        for (auto& entry: pkgs) {
            ptr<srv_config> s3_conf = entry->raftServer->get_srv_config(3);
            if (!s3_conf || s3_conf->get_priority() != 42) {
                replicated = false;
            }
        }
    }
    CHK_TRUE( replicated );

    uint64_t last_idx = s1.raftServer->get_last_log_idx();
    CHK_FALSE( s2.raftServer->set_priority_v2(9, 10) );
    TestSuite::sleep_ms(RaftAsioPkg::HEARTBEAT_MS * 5, "wait for replication");
    CHK_EQ( last_idx, s1.raftServer->get_last_log_idx() );

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    TestSuite::sleep_sec(1, "shutting down");

    SimpleLogger::shutdown();
    return 0;
}

int enforced_state_machine_catchup_test() {
    reset_log_files();

    std::string s1_addr = "localhost:20010";
    std::string s2_addr = "localhost:20020";
    std::string s3_addr = "localhost:20030";

    RaftAsioPkg s1(1, s1_addr);
    RaftAsioPkg s2(2, s2_addr);
    RaftAsioPkg s3(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {&s1, &s2, &s3};

    _msg("launching asio-raft servers\n");
    CHK_Z( launch_servers(pkgs, false) );

    _msg("organizing raft group\n");
    CHK_Z( make_group(pkgs) );

    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_EQ(1, s1.raftServer->get_leader());
    CHK_EQ(1, s2.raftServer->get_leader());
    CHK_EQ(1, s3.raftServer->get_leader());
    TestSuite::sleep_sec(1, "wait for Raft group ready");

    for (size_t ii=0; ii<100; ++ii) {
        std::string msg_str = std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(sizeof(uint32_t) + msg_str.size());
        buffer_serializer bs(msg);
        bs.put_str(msg_str);
        s1.raftServer->append_entries( {msg} );
    }
    TestSuite::sleep_sec(1, "wait for replication");

    // Adjust the priority of S2 to zero, to block it becoming a leader.
    CHK_EQ( raft_server::PrioritySetResult::SET, s1.raftServer->set_priority(2, 0) );

    TestSuite::sleep_sec(1, "set S2's priority to zero");

    // Stop S3, delete data.
    uint64_t last_committed_idx = s3.raftServer->get_committed_log_idx();
    s3.raftServer->shutdown();
    s3.stopAsio();
    s3.getTestSm()->truncateData(last_committed_idx - 5);

    // Stop S1.
    s1.raftServer->shutdown();
    s1.stopAsio();
    TestSuite::sleep_sec(1, "stop S1 and S3");

    // Restart S3 with grace period option.
    raft_params new_params = s1.raftServer->get_current_params();
    new_params.grace_period_of_lagging_state_machine_ = 1000; // 1 second.
    s3.restartServer(&new_params);
    TestSuite::sleep_ms(500, "restarting S3");

    // Before the grace period, there should be no leader.
    CHK_FALSE( s2.raftServer->is_leader() );
    CHK_FALSE( s3.raftServer->is_leader() );

    // After the grace period, S3 should be the leader.
    TestSuite::sleep_sec(1, "grace period");
    CHK_TRUE( s3.raftServer->is_leader() );
    CHK_EQ(3, s2.raftServer->get_leader());

    // Stop both S2 and S3 and then restart them.
    s2.raftServer->shutdown();
    s2.stopAsio();
    s3.raftServer->shutdown();
    s3.stopAsio();
    TestSuite::sleep_sec(1, "stop S2 and S3");

    s2.restartServer();
    s3.restartServer(&new_params);
    TestSuite::sleep_ms(500, "restarting S2 and S3");

    // Even before the grace period, S3 should be the leader.
    CHK_TRUE( s3.raftServer->is_leader() );
    CHK_EQ(3, s2.raftServer->get_leader());

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    TestSuite::sleep_sec(1, "shutting down");

    SimpleLogger::shutdown();
    return 0;
}

int enforced_state_machine_catchup_with_term_inc_test() {
    reset_log_files();

    std::string s1_addr = "localhost:20010";
    std::string s2_addr = "localhost:20020";
    std::string s3_addr = "localhost:20030";

    RaftAsioPkg s1(1, s1_addr);
    RaftAsioPkg s2(2, s2_addr);
    RaftAsioPkg s3(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {&s1, &s2, &s3};

    _msg("launching asio-raft servers\n");
    CHK_Z( launch_servers(pkgs, false) );

    _msg("organizing raft group\n");
    CHK_Z( make_group(pkgs) );

    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_EQ(1, s1.raftServer->get_leader());
    CHK_EQ(1, s2.raftServer->get_leader());
    CHK_EQ(1, s3.raftServer->get_leader());
    TestSuite::sleep_sec(1, "wait for Raft group ready");

    for (size_t ii=0; ii<100; ++ii) {
        std::string msg_str = std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(sizeof(uint32_t) + msg_str.size());
        buffer_serializer bs(msg);
        bs.put_str(msg_str);
        s1.raftServer->append_entries( {msg} );
    }
    TestSuite::sleep_sec(1, "wait for replication");

    // Adjust the priority of S2 to zero, to block it becoming a leader.
    CHK_EQ( raft_server::PrioritySetResult::SET, s1.raftServer->set_priority(2, 0) );
    TestSuite::sleep_sec(1, "set S2's priority to zero");

    // Stop S3, delete data.
    uint64_t last_committed_idx = s3.raftServer->get_committed_log_idx();
    s3.raftServer->shutdown();
    s3.stopAsio();
    s3.getTestSm()->truncateData(last_committed_idx - 5);
    TestSuite::sleep_ms(500, "stop S3");

    // A few leader changes to increase the term.
    s1.raftServer->yield_leadership(false, 2);
    TestSuite::sleep_sec(1, "leader change: S1 -> S2");
    s2.raftServer->yield_leadership(false, 1);
    TestSuite::sleep_sec(1, "leader change: S2 -> S1");

    // Stop S1.
    s1.raftServer->shutdown();
    s1.stopAsio();
    TestSuite::sleep_sec(1, "stop S1");

    // Restart S3 with grace period option.
    raft_params new_params = s1.raftServer->get_current_params();
    new_params.grace_period_of_lagging_state_machine_ = 1000; // 1 second.
    s3.restartServer(&new_params);
    TestSuite::sleep_ms(500, "restarting S3");

    // Before the grace period, there should be no leader.
    CHK_FALSE( s2.raftServer->is_leader() );
    CHK_FALSE( s3.raftServer->is_leader() );

    // Even after the grace period, S3 can't be the leader due to term.
    TestSuite::sleep_ms(1500, "grace period");
    CHK_FALSE( s3.raftServer->is_leader() );

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    TestSuite::sleep_sec(1, "shutting down");

    SimpleLogger::shutdown();
    return 0;
}

void wait_for_catch_up( const RaftAsioPkg& ll,
                        const RaftAsioPkg& rr,
                        size_t count_limit = 3 )
{
    for (size_t ii = 0; ii < count_limit; ++ii) {
        uint64_t l_idx = ll.raftServer->get_committed_log_idx();
        uint64_t r_idx = rr.raftServer->get_committed_log_idx();
        if (l_idx == r_idx) {
            break;
        }
        std::stringstream ss;
        ss << "waiting for catch-up: " << l_idx << " vs. " << r_idx;
        TestSuite::sleep_sec(1, ss.str());
    }
}

int try_adding_server( RaftAsioPkg& leader,
                       const RaftAsioPkg& srv_to_add,
                       size_t count_limit = 3 )
{
    for (size_t ii = 0; ii < count_limit; ++ii) {
        ptr<srv_config> s_conf = srv_to_add.getTestMgr()->get_srv_config();
        ptr< cmd_result< ptr<buffer> > > ret = leader.raftServer->add_srv(*s_conf);

        std::string ret_string = "adding S" + std::to_string(s_conf->get_id());
        bool succeeded = false;

        if (ret->get_result_code() == cmd_result_code::OK) {
            succeeded = true;
        } else {
            ret_string += " failed: " + std::to_string(ret->get_result_code());
        }
        TestSuite::sleep_sec(1, ret_string);
        if (succeeded) {
            return 0;
        }
    }
    return -1;
}

int snapshot_read_failure_during_join_test(size_t log_sync_gap) {
    reset_log_files();

    std::string s1_addr = "localhost:20010";
    std::string s2_addr = "localhost:20020";
    std::string s3_addr = "localhost:20030";

    RaftAsioPkg s1(1, s1_addr);
    RaftAsioPkg s2(2, s2_addr);
    RaftAsioPkg s3(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {&s1, &s2, &s3};

    _msg("launching asio-raft servers\n");
    CHK_Z( launch_servers(pkgs, false, false, flag_bg_snapshot_io) );

    _msg("organizing raft group\n");
    CHK_Z( make_group({&s1, &s2}) );

    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_EQ(1, s1.raftServer->get_leader());
    CHK_EQ(1, s2.raftServer->get_leader());
    TestSuite::sleep_sec(1, "wait for Raft group ready");

    for (size_t ii=0; ii<100; ++ii) {
        std::string msg_str = std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(sizeof(uint32_t) + msg_str.size());
        buffer_serializer bs(msg);
        bs.put_str(msg_str);
        s1.raftServer->append_entries( {msg} );
    }
    TestSuite::sleep_sec(1, "wait for replication");

    raft_params params = s1.raftServer->get_current_params();
    params.log_sync_stop_gap_ = log_sync_gap;
    s1.raftServer->update_params(params);

    // Make the first two snapshot reads fail.
    s1.getTestSm()->setSnpReadFailure(2);

    // Add S3.
    CHK_Z( try_adding_server(s1, s3) );

    // Wait until S3 completes catch-up.
    wait_for_catch_up(s1, s3);
    if (flag_bg_snapshot_io) {
        CHK_FALSE( AsioPeerInspector::asyncSnapshotRequestInProgress(
                       s1.raftServer.get(), 3) );
        CHK_FALSE( AsioPeerInspector::asyncSnapshotTransferStarted(
                       s1.raftServer.get(), 3) );
    }

    // State machine should be identical.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );

    // FIXME:
    //   Disable this line due to intermittent failure on code coverage mode.
    //CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );
    if (!s3.getTestSm()->isSame(*s1.getTestSm())) {
        // Print log for debugging.
        std::ifstream fs;
        fs.open("srv3.log");
        if (fs.good()) {
            std::stringstream ss;
            ss << fs.rdbuf();
            fs.close();
            std::cout << ss.str();
        }
    }

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    TestSuite::sleep_sec(1, "shutting down");

    SimpleLogger::shutdown();
    return 0;
}

int snapshot_read_failure_for_lagging_server_test(size_t num_failures) {
    reset_log_files();

    std::string s1_addr = "localhost:20010";
    std::string s2_addr = "localhost:20020";
    std::string s3_addr = "localhost:20030";

    RaftAsioPkg s1(1, s1_addr);
    RaftAsioPkg s2(2, s2_addr);
    RaftAsioPkg s3(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {&s1, &s2, &s3};

    _msg("launching asio-raft servers\n");
    CHK_Z( launch_servers(pkgs, false, false, flag_bg_snapshot_io) );

    _msg("organizing raft group\n");
    CHK_Z( make_group(pkgs) );

    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_EQ(1, s1.raftServer->get_leader());
    CHK_EQ(1, s2.raftServer->get_leader());
    CHK_EQ(1, s3.raftServer->get_leader());
    TestSuite::sleep_sec(1, "wait for Raft group ready");

    // Stop S3.
    s3.raftServer->shutdown();
    s3.stopAsio();
    TestSuite::sleep_sec(1, "stop S3");

    // Replication.
    for (size_t ii=0; ii<100; ++ii) {
        std::string msg_str = std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(sizeof(uint32_t) + msg_str.size());
        buffer_serializer bs(msg);
        bs.put_str(msg_str);
        s1.raftServer->append_entries( {msg} );
    }
    TestSuite::sleep_sec(1, "wait for replication");

    // Make the snapshot read fail.
    s1.getTestSm()->setSnpReadFailure(num_failures);

    // Restart S3.
    s3.restartServer();
    TestSuite::sleep_sec(1, "restarting S3");

    // Wait until S3 completes catch-up.
    wait_for_catch_up(s1, s3);
    if (flag_bg_snapshot_io) {
        CHK_FALSE( AsioPeerInspector::asyncSnapshotRequestInProgress(
                       s1.raftServer.get(), 3) );
        CHK_FALSE( AsioPeerInspector::asyncSnapshotTransferStarted(
                       s1.raftServer.get(), 3) );
    }

    // State machine should be identical.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    TestSuite::sleep_sec(1, "shutting down");

    SimpleLogger::shutdown();
    return 0;
}

int snapshot_context_timeout_normal_test() {
    reset_log_files();

    std::string s1_addr = "localhost:20010";
    std::string s2_addr = "localhost:20020";
    std::string s3_addr = "localhost:20030";

    RaftAsioPkg s1(1, s1_addr);
    RaftAsioPkg s2(2, s2_addr);
    RaftAsioPkg s3(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {&s1, &s2, &s3};

    _msg("launching asio-raft servers\n");
    CHK_Z( launch_servers(pkgs, false, false, flag_bg_snapshot_io) );

    _msg("organizing raft group\n");
    CHK_Z( make_group(pkgs) );

    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_EQ(1, s1.raftServer->get_leader());
    CHK_EQ(1, s2.raftServer->get_leader());
    CHK_EQ(1, s3.raftServer->get_leader());
    TestSuite::sleep_sec(1, "wait for Raft group ready");

    // Stop S3.
    s3.raftServer->shutdown();
    s3.stopAsio();
    TestSuite::sleep_sec(1, "stop S3");

    // Replication.
    for (size_t ii=0; ii<100; ++ii) {
        std::string msg_str = std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(sizeof(uint32_t) + msg_str.size());
        buffer_serializer bs(msg);
        bs.put_str(msg_str);
        s1.raftServer->append_entries( {msg} );
    }
    TestSuite::sleep_sec(1, "wait for replication");

    // Set snapshot delay for S3 and restart.
    s3.getTestSm()->setSnpDelay(100);
    s3.restartServer();
    TestSuite::sleep_sec(1, "restarting S3");

    // User snapshot ctx should exist.
    CHK_EQ(1, s1.getTestSm()->getNumOpenedUserCtxs());

    // Stop S3 again, and wait.
    s3.raftServer->shutdown();
    s3.stopAsio();
    // User snapshot ctx should be empty once the transfer is given up.
    CHK_TRUE( wait_until(
        [&]() { return s1.getTestSm()->getNumOpenedUserCtxs() == 0; },
        RaftAsioPkg::HEARTBEAT_MS * 50 ) );

    // Clear snapshot delay for S3 and restart.
    s3.getTestSm()->setSnpDelay(0);
    s3.restartServer();
    TestSuite::sleep_sec(1, "restarting S3");

    // Wait until S3 completes catch-up.
    wait_for_catch_up(s1, s3);

    // State machine should be identical.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    TestSuite::sleep_sec(1, "shutting down");

    SimpleLogger::shutdown();
    return 0;
}

int snapshot_context_timeout_join_test() {
    reset_log_files();

    std::string s1_addr = "localhost:20010";
    std::string s2_addr = "localhost:20020";
    std::string s3_addr = "localhost:20030";

    RaftAsioPkg s1(1, s1_addr);
    RaftAsioPkg s2(2, s2_addr);
    RaftAsioPkg s3(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {&s1, &s2, &s3};

    _msg("launching asio-raft servers\n");
    CHK_Z( launch_servers(pkgs, false, false, flag_bg_snapshot_io) );

    _msg("organizing raft group\n");
    CHK_Z( make_group( {&s1, &s2} ) );

    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_EQ(1, s1.raftServer->get_leader());
    CHK_EQ(1, s2.raftServer->get_leader());
    TestSuite::sleep_sec(1, "wait for Raft group ready");

    // Replication.
    for (size_t ii=0; ii<100; ++ii) {
        std::string msg_str = std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(sizeof(uint32_t) + msg_str.size());
        buffer_serializer bs(msg);
        bs.put_str(msg_str);
        s1.raftServer->append_entries( {msg} );
    }
    TestSuite::sleep_sec(1, "wait for replication");

    raft_params params = s1.raftServer->get_current_params();
    params.log_sync_stop_gap_ = 10;
    s1.raftServer->update_params(params);

    // Set snapshot delay for S3 and add it to the group.
    s3.getTestSm()->setSnpDelay(100);
    CHK_Z( try_adding_server(s1, s3) );

    // User snapshot ctx should exist.
    CHK_EQ(1, s1.getTestSm()->getNumOpenedUserCtxs());

    // Stop S3, and wait.
    s3.raftServer->shutdown();
    s3.stopAsio();
    TestSuite::sleep_ms(RaftAsioPkg::HEARTBEAT_MS * 25, "stop S3");

    // User snapshot ctx should be empty.
    // FIXME:
    //   Asio connection is not immediately closed under the code coverage mode,
    //   hence the disconnection event is not correctly fired and snapshot
    //   timeout checking code is not invoked in time.
    //
    //   Disabling the below code until it is addressed.
    //CHK_Z(s1.getTestSm()->getNumOpenedUserCtxs());

    // Clear snapshot delay for S3 and restart.
    s3.getTestSm()->setSnpDelay(0);
    s3.restartServer();
    TestSuite::sleep_sec(1, "restarting S3");
    TestSuite::sleep_sec(2, "wait for previous adding server to be expired");

    // Re-attempt adding S3.
    CHK_Z( try_adding_server(s1, s3) );

    // Wait until S3 completes catch-up.
    wait_for_catch_up(s1, s3);

    // State machine should be identical.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );

    // FIXME:
    //   Disable this line due to intermittent failure on code coverage mode.
    //CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );
    if (!s3.getTestSm()->isSame(*s1.getTestSm())) {
        // Print log for debugging.
        std::ifstream fs;
        fs.open("srv3.log");
        if (fs.good()) {
            std::stringstream ss;
            ss << fs.rdbuf();
            fs.close();
            std::cout << ss.str();
        }
    }

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    TestSuite::sleep_sec(1, "shutting down");

    SimpleLogger::shutdown();
    return 0;
}

int snapshot_context_timeout_removed_server_test() {
    reset_log_files();

    std::string s1_addr = "localhost:20010";
    std::string s2_addr = "localhost:20020";
    std::string s3_addr = "localhost:20030";

    RaftAsioPkg s1(1, s1_addr);
    RaftAsioPkg s2(2, s2_addr);
    RaftAsioPkg s3(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {&s1, &s2, &s3};

    _msg("launching asio-raft servers\n");
    CHK_Z( launch_servers(pkgs, false, false, flag_bg_snapshot_io) );

    _msg("organizing raft group\n");
    CHK_Z( make_group(pkgs) );

    CHK_TRUE( s1.raftServer->is_leader() );
    CHK_EQ(1, s1.raftServer->get_leader());
    CHK_EQ(1, s2.raftServer->get_leader());
    CHK_EQ(1, s3.raftServer->get_leader());
    TestSuite::sleep_sec(1, "wait for Raft group ready");

    // Stop S3.
    s3.raftServer->shutdown();
    s3.stopAsio();
    TestSuite::sleep_sec(1, "stop S3");

    // Replication.
    for (size_t ii=0; ii<100; ++ii) {
        std::string msg_str = std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(sizeof(uint32_t) + msg_str.size());
        buffer_serializer bs(msg);
        bs.put_str(msg_str);
        s1.raftServer->append_entries( {msg} );
    }
    TestSuite::sleep_sec(1, "wait for replication");

    // Set snapshot delay for S3 and restart.
    s3.getTestSm()->setSnpDelay(100);
    s3.restartServer();
    TestSuite::sleep_sec(1, "restarting S3");

    // User snapshot ctx should exist.
    CHK_EQ(1, s1.getTestSm()->getNumOpenedUserCtxs());

    // Now remove S3 from the group while it is still receiving snapshot.
    s1.raftServer->remove_srv(3);

    // S3 shouldn't exist in the group. Its removal config only closes the
    // running transfer: S1 keeps S3 as a peer and opens a new context on the
    // next heartbeat, until the heartbeat count removes the peer as well.
    // The user snapshot ctx is empty only after that.
    CHK_TRUE( wait_until(
        [&]() { return !s1.raftServer->get_srv_config(3) &&
                       s1.raftServer->get_peer_info(3).id_ == -1 &&
                       s1.getTestSm()->getNumOpenedUserCtxs() == 0; },
        5000 ) );

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    TestSuite::sleep_sec(1, "shutting down");

    SimpleLogger::shutdown();
    return 0;
}

int pause_state_machine_execution_test(bool use_global_mgr) {
    reset_log_files();

    if (use_global_mgr) {
        nuraft_global_mgr::init();
    }

    std::string s1_addr = "tcp://127.0.0.1:20010";
    std::string s2_addr = "tcp://127.0.0.1:20020";
    std::string s3_addr = "tcp://127.0.0.1:20030";

    RaftAsioPkg s1(1, s1_addr);
    RaftAsioPkg s2(2, s2_addr);
    RaftAsioPkg s3(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {&s1, &s2, &s3};

    bool block_commit_thread = false;
    EventAwaiter ea_commit_thread;
    auto raft_cb_func = [&](cb_func::Type type, cb_func::Param* param) {
        if (!block_commit_thread || param->myId != 3) {
            return cb_func::ReturnCode::Ok;
        }
        if (type == cb_func::Type::StateMachineExecution) {
            std::thread pause_thread([&]() {
                s3.raftServer->pause_state_machine_execution(1);
                _msg("state machine of S3 is paused\n");
                ea_commit_thread.invoke();
            });
            _msg("got callback, pause state machine of S3\n");
            pause_thread.detach();
            block_commit_thread = false;
            ea_commit_thread.wait();
        }
        return cb_func::ReturnCode::Ok;
    };
    raft_server::init_options opt;
    opt.raft_callback_ = raft_cb_func;

    _msg("launching asio-raft servers\n");
    CHK_Z( launch_servers(pkgs, false, false, true, opt) );

    _msg("organizing raft group\n");
    CHK_Z( make_group(pkgs) );

    // Set async.
    for (auto& entry: pkgs) {
        RaftAsioPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    // Append messages asynchronously.
    const size_t NUM = 10;
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    std::list<ulong> idx_list;
    std::mutex idx_list_lock;
    auto do_async_append = [&]() {
        handlers.clear();
        idx_list.clear();
        for (size_t ii=0; ii<NUM; ++ii) {
            std::string test_msg = "test" + std::to_string(ii);
            ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
            msg->put(test_msg);
            ptr< cmd_result< ptr<buffer> > > ret =
                s1.raftServer->append_entries( {msg} );

            cmd_result< ptr<buffer> >::handler_type my_handler =
                std::bind( async_handler,
                        &idx_list,
                        &idx_list_lock,
                        std::placeholders::_1,
                        std::placeholders::_2 );
            ret->when_ready( my_handler );

            handlers.push_back(ret);
        }
    };

    // Pause S3's state machine.
    s3.raftServer->pause_state_machine_execution(1000);
    CHK_TRUE( s3.raftServer->is_state_machine_execution_paused() );

    do_async_append();

    // Now all async handlers should have result.
    TestSuite::sleep_sec(1, "replication");
    {
        std::lock_guard<std::mutex> l(idx_list_lock);
        CHK_EQ(NUM, idx_list.size());
    }

    // The state machines of S1 and S2 should be identical, but not S3.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_FALSE( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    // Resume the state machine.
    s3.raftServer->resume_state_machine_execution();
    TestSuite::sleep_sec(1, "resuming state machine execution");

    // Now it should have the same data.
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    // Pause again.
    s3.raftServer->pause_state_machine_execution(1000);

    // Do append again.
    do_async_append();
    TestSuite::sleep_sec(1, "replication");
    {
        std::lock_guard<std::mutex> l(idx_list_lock);
        CHK_EQ(NUM, idx_list.size());
    }

    // S2 should have the same data, but not S3.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_FALSE( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    // Restart S3.
    // Even with paused state machine, shutdown should work.
    s3.raftServer->shutdown();
    s3.stopAsio();
    TestSuite::sleep_sec(1, "stop S1");

    // (Pause flag will be reset upon restart.)
    s3.restartServer(nullptr, false, false, opt);
    TestSuite::sleep_sec(1, "restarting S3");

    // It should have the same data.
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    // Block the commit thread of S3.
    block_commit_thread = true;

    // Do append again.
    do_async_append();
    TestSuite::sleep_sec(1, "replication");
    {
        std::lock_guard<std::mutex> l(idx_list_lock);
        CHK_EQ(NUM, idx_list.size());
    }

    // S3 will be paused while it SM is lagging behind.

    // S2 should have the same data, but not S3.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_FALSE( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    // Even with lagging state machine, shutdown should work.
    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    TestSuite::sleep_sec(1, "shutting down");

    SimpleLogger::shutdown();
    if (use_global_mgr) {
        nuraft_global_mgr::shutdown();
    }
    return 0;
}

int flip_learner_flag_test() {
    reset_log_files();

    std::string s1_addr = "tcp://127.0.0.1:20010";
    std::string s2_addr = "tcp://127.0.0.1:20020";
    std::string s3_addr = "tcp://127.0.0.1:20030";

    RaftAsioPkg s1(1, s1_addr);
    RaftAsioPkg s2(2, s2_addr);
    RaftAsioPkg s3(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {&s1, &s2, &s3};

    _msg("launching asio-raft servers\n");
    CHK_Z( launch_servers(pkgs, false) );
    _msg("organizing raft group\n");
    CHK_Z( make_group(pkgs) );
    // Set async.
    for (auto& entry: pkgs) {
        RaftAsioPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }
    // Set to learner.
    ptr<cmd_result<ptr<buffer>>> result = s1.raftServer->flip_learner_flag(s3.myId, true);
    CHK_EQ(cmd_result_code::OK, result->get_result_code());
    TestSuite::sleep_ms(RaftAsioPkg::HEARTBEAT_MS * 5, "wait for replication");
    for (auto& entry: pkgs) {
        RaftAsioPkg* pp = entry;
        ptr<cluster_config> conf = pp->raftServer->get_config();
        CHK_TRUE(conf->get_server(s3.myId)->is_learner());
    }
    // Clear leaner.
    result = s1.raftServer->flip_learner_flag(s3.myId, false);
    CHK_EQ(cmd_result_code::OK, result->get_result_code());
    TestSuite::sleep_ms(RaftAsioPkg::HEARTBEAT_MS * 5, "wait for replication");
    for (auto& entry: pkgs) {
        RaftAsioPkg* pp = entry;
        ptr<cluster_config> conf = pp->raftServer->get_config();
        CHK_FALSE(conf->get_server(s3.myId)->is_learner());
    }

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    TestSuite::sleep_sec(1, "shutting down");

    SimpleLogger::shutdown();
    return 0;
}

int parallel_log_append_test() {
    reset_log_files();

    std::string s1_addr = "tcp://127.0.0.1:20010";
    std::string s2_addr = "tcp://127.0.0.1:20020";
    std::string s3_addr = "tcp://127.0.0.1:20030";

    RaftAsioPkg s1(1, s1_addr);
    RaftAsioPkg s2(2, s2_addr);
    RaftAsioPkg s3(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {&s1, &s2, &s3};

    _msg("launching asio-raft servers\n");
    CHK_Z( launch_servers(pkgs, false) );

    _msg("organizing raft group\n");
    CHK_Z( make_group(pkgs) );

    // Set disk delay (2s for S1, 10ms for S2 and S3).
    s1.getTestMgr()->set_disk_delay(s1.raftServer.get(), 2000);
    s2.getTestMgr()->set_disk_delay(s2.raftServer.get(), 10);
    s3.getTestMgr()->set_disk_delay(s3.raftServer.get(), 10);

    // Set async mode.
    for (auto& entry: pkgs) {
        RaftAsioPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.parallel_log_appending_ = true;
        pp->raftServer->update_params(param);
    }

    // Append messages asynchronously.
    const size_t NUM = 10;
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    std::list<ulong> idx_list;
    std::mutex idx_list_lock;
    auto do_async_append = [&]() {
        handlers.clear();
        idx_list.clear();
        for (size_t ii=0; ii<NUM; ++ii) {
            std::string test_msg = "test" + std::to_string(ii);
            ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
            msg->put(test_msg);
            ptr< cmd_result< ptr<buffer> > > ret =
                s1.raftServer->append_entries( {msg} );

            cmd_result< ptr<buffer> >::handler_type my_handler =
                std::bind( async_handler,
                           &idx_list,
                           &idx_list_lock,
                           std::placeholders::_1,
                           std::placeholders::_2 );
            ret->when_ready( my_handler );

            handlers.push_back(ret);
        }
    };
    do_async_append();

    TestSuite::sleep_sec(1, "wait for replication");

    // Still durable index is smaller than the last index.
    CHK_SM( s1.getTestMgr()->load_log_store()->last_durable_index(),
            s1.getTestMgr()->load_log_store()->next_slot() - 1 );

    // All servers should have the same log index.
    CHK_EQ( s1.getTestMgr()->load_log_store()->next_slot() - 1,
            s2.getTestMgr()->load_log_store()->next_slot() - 1 );
    CHK_EQ( s1.getTestMgr()->load_log_store()->next_slot() - 1,
            s3.getTestMgr()->load_log_store()->next_slot() - 1 );

    // Even with disk delay, logs should have been committed by S2 and S3.
    CHK_EQ( s1.getTestMgr()->load_log_store()->next_slot() - 1,
            s1.raftServer->get_committed_log_idx() );

    TestSuite::sleep_ms(1500, "wait for disk delay");
    CHK_EQ( s1.getTestMgr()->load_log_store()->last_durable_index(),
            s1.getTestMgr()->load_log_store()->next_slot() - 1 );

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    TestSuite::sleep_sec(1, "shutting down");

    SimpleLogger::shutdown();
    return 0;
}

int parallel_log_append_early_commit_test() {
    // Blocking mode (parallel log appending without streaming): a slow
    // follower applies the leader's commit index for entries it already
    // holds durably before it waits for the new entries of the same request,
    // not one disk round later.
    reset_log_files();

    std::string s1_addr = "tcp://127.0.0.1:20010";
    std::string s2_addr = "tcp://127.0.0.1:20020";
    std::string s3_addr = "tcp://127.0.0.1:20030";

    // Append requests that S2 got from the leader. Declared before the
    // servers, so that it outlives their callback.
    struct AppendReq {
        uint64_t prev;
        uint64_t commit;
        size_t num_entries;
    };
    std::mutex s2_reqs_lock;
    std::vector<AppendReq> s2_reqs;

    RaftAsioPkg s1(1, s1_addr);
    RaftAsioPkg s2(2, s2_addr);
    RaftAsioPkg s3(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {&s1, &s2, &s3};

    _msg("launching asio-raft servers\n");
    raft_server::init_options i_opt;
    i_opt.raft_callback_ = [&](cb_func::Type type, cb_func::Param* param)
        -> cb_func::ReturnCode {
        if (type == cb_func::GotAppendEntryReqFromLeader && param->myId == 2) {
            req_msg* req = static_cast<req_msg*>(param->ctx);
            std::lock_guard<std::mutex> l(s2_reqs_lock);
            s2_reqs.push_back( { req->get_last_log_idx(),
                                 req->get_commit_idx(),
                                 req->log_entries().size() } );
        }
        return cb_func::ReturnCode::Ok;
    };
    CHK_Z( launch_servers(pkgs, false, false, true, i_opt) );

    _msg("organizing raft group\n");
    CHK_Z( make_group(pkgs) );

    // S2 is the slow follower: with this delay none of its writes becomes
    // durable by itself, only when `release_s2` is called. S1 and S3 form
    // the quorum without it.
    const size_t HOLD_DISK_MS = 3600 * 1000;
    s1.getTestMgr()->set_disk_delay(s1.raftServer.get(), 10);
    s2.getTestMgr()->set_disk_delay(s2.raftServer.get(), HOLD_DISK_MS);
    s3.getTestMgr()->set_disk_delay(s3.raftServer.get(), 10);

    // Makes everything S2 has durable, and wakes up its append handler.
    ptr<log_store> s2_store = s2.getTestMgr()->load_log_store();
    auto release_s2 = [&]() {
        s2_store->flush();
        s2.raftServer->notify_log_append_completion(true);
    };
    // The emulated durable index starts from zero.
    release_s2();

    // `max_log_gap_in_stream_` is 0, so a follower blocks in
    // `handle_append_entries` until the request's entries are durable.
    for (auto& entry: pkgs) {
        RaftAsioPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.parallel_log_appending_ = true;
        pp->raftServer->update_params(param);
    }

    auto append_msg = [&](const std::string& str) -> int {
        ptr<buffer> msg = buffer::alloc(str.size() + 1);
        msg->put(str);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );
        CHK_TRUE( ret->get_accepted() );
        CHK_EQ( cmd_result_code::OK, ret->get_result_code() );
        return 0;
    };
    // The time limit is only an upper bound: S2's writes are released by
    // hand, so no check depends on how fast a condition comes true.
    const size_t WAIT_MS = 10000;
    auto wait_until = [&](std::function<bool()> cond) {
        TestSuite::Timer timer(WAIT_MS);
        while (!cond()) {
            if (timer.timeout()) return false;
            TestSuite::sleep_ms(10);
        }
        return true;
    };

    const size_t MAX_ROUNDS = 5;
    bool right_round = false;
    for (size_t round = 0; round < MAX_ROUNDS && !right_round; ++round) {
        // Entry A is committed by S1 and S3. S2 appends it and blocks until
        // it is released, so the leader sends S2 nothing else until then.
        CHK_Z( append_msg("entry_a") );
        uint64_t a_idx = s1.raftServer->get_last_log_idx();
        CHK_TRUE( wait_until( [&]() {
                      return s2.raftServer->get_last_log_idx() >= a_idx;
                  } ) );

        // Entry B is committed by S1 and S3 while S2 still holds A.
        CHK_Z( append_msg("entry_b") );
        uint64_t b_idx = s1.raftServer->get_last_log_idx();
        CHK_EQ( a_idx + 1, b_idx );
        CHK_EQ( a_idx, s2.raftServer->get_last_log_idx() );
        CHK_SM( s2.raftServer->get_target_committed_log_idx(), a_idx );

        // Release A. S2 responds for it, and the leader sends B with a
        // commit index that covers A. S2 appends B and holds it.
        release_s2();
        CHK_TRUE( wait_until( [&]() {
                      return s2.raftServer->get_last_log_idx() >= b_idx;
                  } ) );

        // While B is held, S2 commits A,
        CHK_TRUE( wait_until( [&]() {
                      return s2.raftServer->get_target_committed_log_idx() >= a_idx;
                  } ) );
        CHK_TRUE( wait_until( [&]() {
                      return s2.raftServer->get_committed_log_idx() >= a_idx;
                  } ) );
        // but not B, which is not durable yet,
        CHK_SM( s2_store->last_durable_index(), b_idx );
        CHK_SM( s2.raftServer->get_target_committed_log_idx(), b_idx );
        CHK_SM( s2.raftServer->get_committed_log_idx(), b_idx );
        // and the response for B still waits for durability.
        raft_server::peer_info s2_info = s1.raftServer->get_peer_info(2);
        CHK_EQ( 2, s2_info.id_ );
        CHK_SM( s2_info.last_log_idx_, b_idx );

        // Release B. S2 commits it, and the leader gets the response.
        release_s2();
        CHK_TRUE( wait_until( [&]() {
                      return s2.raftServer->get_committed_log_idx() >= b_idx;
                  } ) );
        CHK_TRUE( wait_until( [&]() {
                      return s1.raftServer->get_peer_info(2).last_log_idx_ >= b_idx;
                  } ) );

        // The checks above fail without the early commit only if S2 learned
        // A's commit index from B's request: A's own request did not carry
        // it, and B's request came right after. Otherwise run another round.
        std::lock_guard<std::mutex> l(s2_reqs_lock);
        for (size_t ii = 0; ii + 1 < s2_reqs.size(); ++ii) {
            const AppendReq& req_a = s2_reqs[ii];
            const AppendReq& req_b = s2_reqs[ii + 1];
            if (req_a.prev + 1 == a_idx && req_a.num_entries) {
                right_round = req_a.num_entries == 1 &&
                              req_a.commit < a_idx &&
                              req_b.prev == a_idx &&
                              req_b.num_entries;
                break;
            }
        }
        _msg("round %zu: A %zu, B %zu, %s\n",
             round, (size_t)a_idx, (size_t)b_idx,
             right_round ? "ok" : "run again");
    }
    CHK_TRUE( right_round );

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    TestSuite::sleep_sec(1, "shutting down");

    SimpleLogger::shutdown();
    return 0;
}

int custom_resolver_test() {
    reset_log_files();

    std::string s1_addr = "S1:1234";
    std::string s2_addr = "S2:1234";
    std::string s3_addr = "S3:1234";

    RaftAsioPkg s1(1, s1_addr);
    RaftAsioPkg s2(2, s2_addr);
    RaftAsioPkg s3(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {&s1, &s2, &s3};

    // Enable custom resolver.
    s1.useCustomResolver = s2.useCustomResolver = s3.useCustomResolver = true;

    _msg("launching asio-raft servers\n");
    CHK_Z( launch_servers(pkgs, false) );

    _msg("organizing raft group\n");
    CHK_Z( make_group(pkgs) );

    // Set async mode.
    for (auto& entry: pkgs) {
        RaftAsioPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    // Append messages asynchronously.
    const size_t NUM = 10;
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    std::list<ulong> idx_list;
    std::mutex idx_list_lock;
    auto do_async_append = [&]() {
        handlers.clear();
        idx_list.clear();
        for (size_t ii=0; ii<NUM; ++ii) {
            std::string test_msg = "test" + std::to_string(ii);
            ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
            msg->put(test_msg);
            ptr< cmd_result< ptr<buffer> > > ret =
                s1.raftServer->append_entries( {msg} );

            cmd_result< ptr<buffer> >::handler_type my_handler =
                std::bind( async_handler,
                           &idx_list,
                           &idx_list_lock,
                           std::placeholders::_1,
                           std::placeholders::_2 );
            ret->when_ready( my_handler );

            handlers.push_back(ret);
        }
    };
    do_async_append();

    TestSuite::sleep_sec(1, "wait for replication");

    // Now all async handlers should have result.
    {
        std::lock_guard<std::mutex> l(idx_list_lock);
        CHK_EQ(NUM, idx_list.size());
    }

    // State machine should be identical.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    TestSuite::sleep_sec(1, "shutting down");

    SimpleLogger::shutdown();
    return 0;
}

int log_timestamp_test() {
    reset_log_files();

    std::string s1_addr = "tcp://127.0.0.1:20010";
    std::string s2_addr = "tcp://127.0.0.1:20020";
    std::string s3_addr = "tcp://127.0.0.1:20030";

    RaftAsioPkg s1(1, s1_addr);
    RaftAsioPkg s2(2, s2_addr);
    RaftAsioPkg s3(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {&s1, &s2, &s3};

    // Enable log entry timestamp replication.
    s1.useLogTimestamp = s2.useLogTimestamp = s3.useLogTimestamp = true;

    _msg("launching asio-raft servers\n");
    CHK_Z( launch_servers(pkgs, false) );

    _msg("organizing raft group\n");
    CHK_Z( make_group(pkgs) );

    // Set async mode.
    for (auto& entry: pkgs) {
        RaftAsioPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.reserved_log_items_ = 100;
        pp->raftServer->update_params(param);
    }

    // Append messages asynchronously.
    const size_t NUM = 5;
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    std::list<ulong> idx_list;
    std::mutex idx_list_lock;
    auto do_async_append = [&](RaftAsioPkg& target_srv) {
        handlers.clear();
        idx_list.clear();
        for (size_t ii=0; ii<NUM; ++ii) {
            std::string test_msg = "test" + std::to_string(ii);
            ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
            msg->put(test_msg);
            ptr< cmd_result< ptr<buffer> > > ret =
                target_srv.raftServer->append_entries( {msg} );

            cmd_result< ptr<buffer> >::handler_type my_handler =
                std::bind( async_handler,
                           &idx_list,
                           &idx_list_lock,
                           std::placeholders::_1,
                           std::placeholders::_2 );
            ret->when_ready( my_handler );

            handlers.push_back(ret);
        }
    };
    do_async_append(s1);

    TestSuite::sleep_sec(1, "wait for replication");
    // Now all async handlers should have result.
    {
        std::lock_guard<std::mutex> l(idx_list_lock);
        CHK_EQ(NUM, idx_list.size());
    }

    // Make S2 leader and append logs.
    s2.raftServer->request_leadership();
    TestSuite::sleep_sec(1, "make S2 leader");
    do_async_append(s2);
    TestSuite::sleep_sec(1, "wait for replication");
    // Now all async handlers should have result.
    {
        std::lock_guard<std::mutex> l(idx_list_lock);
        CHK_EQ(NUM, idx_list.size());
    }

    // Make S3 leader and append logs.
    s3.raftServer->request_leadership();
    TestSuite::sleep_sec(1, "make S3 leader");
    do_async_append(s3);
    TestSuite::sleep_sec(1, "wait for replication");
    // Now all async handlers should have result.
    {
        std::lock_guard<std::mutex> l(idx_list_lock);
        CHK_EQ(NUM, idx_list.size());
    }

    // Remove S2, and shut it down.
    s3.raftServer->remove_srv(2);
    TestSuite::sleep_sec(1, "removing S2");

    // Shutdown S2
    s2.raftServer->shutdown();
    s2.stopAsio();
    TestSuite::sleep_sec(1, "shutting down S2");

    // Add S4
    std::string s4_addr = "tcp://127.0.0.1:20040";
    RaftAsioPkg s4(4, s4_addr);
    s4.useLogTimestamp = true;
    s4.initServer();
    {
        raft_params param = s4.raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.reserved_log_items_ = 100;
        s4.raftServer->update_params(param);
    }
    TestSuite::sleep_sec(1, "starting S4");

    s3.raftServer->add_srv( *(s4.getTestMgr()->get_srv_config()) );
    TestSuite::sleep_sec(1, "adding S4");

    // State machine should be identical.
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s4.getTestSm()->isSame( *s1.getTestSm() ) );

    // All log entries should have their timestamp,
    // and they should be identical across all members.
    for (auto& ss: {s3, s4}) {
        ptr<inmem_log_store> src_log_store = s1.getTestMgr()->get_inmem_log_store();
        ptr<inmem_log_store> dst_log_store = ss.getTestMgr()->get_inmem_log_store();

        size_t start_idx = src_log_store->start_index();
        size_t end_idx = src_log_store->next_slot() - 1;
        for (size_t ii = start_idx; ii <= end_idx; ++ii) {
            if (ii == 1) {
                // Log index 1 is a special log: electing itself as a leader.
                // We don't need to compare it.
                continue;
            }
            ptr<log_entry> src_le = src_log_store->entry_at(ii);
            ptr<log_entry> dst_le = dst_log_store->entry_at(ii);
            TestSuite::_msg("index %2lu, type %d, %lu %lu\n",
                            ii, src_le->get_val_type(),
                            src_le->get_timestamp(), dst_le->get_timestamp());
            CHK_NEQ(0, src_le->get_timestamp());
            CHK_EQ(src_le->get_timestamp(), dst_le->get_timestamp());
        }
    }

    s1.raftServer->shutdown();
    s3.raftServer->shutdown();
    s4.raftServer->shutdown();
    TestSuite::sleep_sec(1, "shutting down");

    SimpleLogger::shutdown();
    return 0;
}

int custom_io_context_test() {
    reset_log_files();

    std::string s1_addr = "tcp://127.0.0.1:20010";
    std::string s2_addr = "tcp://127.0.0.1:20020";
    std::string s3_addr = "tcp://127.0.0.1:20030";

    asio::io_context custom_io_context;
    asio::steady_timer custom_timer(custom_io_context);
    custom_timer.expires_after(std::chrono::seconds(3600));
    custom_timer.async_wait([](const asio_error_code& ec) {
        if (ec) {
            TestSuite::_msg("custom timer error: %s\n", ec.message().c_str());
        } else {
            TestSuite::_msg("custom timer expired\n");
        }
    });

    RaftAsioPkg s1(1, s1_addr);
    RaftAsioPkg s2(2, s2_addr);
    RaftAsioPkg s3(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {&s1, &s2, &s3};

    s1.customIoContext = s2.customIoContext = s3.customIoContext = &custom_io_context;
    auto custom_worker = [&]() {
        TestSuite::_msg("custom worker spawned\n");
        custom_io_context.run();
        TestSuite::_msg("custom worker finished\n");
    };
    // Create 6 workers.
    std::vector<std::thread> workers;
    for (size_t ii = 0; ii < 6; ++ii) {
        workers.emplace_back(custom_worker);
    }

    _msg("launching asio-raft servers\n");
    CHK_Z( launch_servers(pkgs, false) );

    _msg("organizing raft group\n");
    CHK_Z( make_group(pkgs) );

    // Set async.
    for (auto& entry: pkgs) {
        RaftAsioPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    // Append messages asynchronously.
    const size_t NUM = 10;
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    std::list<ulong> idx_list;
    std::mutex idx_list_lock;
    for (size_t ii=0; ii<NUM; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        cmd_result< ptr<buffer> >::handler_type my_handler =
            std::bind( async_handler,
                       &idx_list,
                       &idx_list_lock,
                       std::placeholders::_1,
                       std::placeholders::_2 );
        ret->when_ready( my_handler );

        handlers.push_back(ret);
    }
    TestSuite::sleep_sec(1, "replication");

    // Now all async handlers should have result.
    {
        std::lock_guard<std::mutex> l(idx_list_lock);
        CHK_EQ(NUM, idx_list.size());
    }

    // State machine should be identical.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    custom_io_context.stop();
    while (!custom_io_context.stopped()) {
        TestSuite::sleep_sec(1, "waiting for io_context to stop");
    }
    for (auto& worker: workers) {
        worker.join();
    }

    TestSuite::sleep_sec(1, "shutting down");

    SimpleLogger::shutdown();
    return 0;
}


#if !SSL_LIBRARY_NOT_FOUND
int connection_timeout_test() {
    reset_log_files();

    const uint16_t MUTE_PORT = 20090;

    // A listener that accepts connections and then says nothing, so that the
    // SSL handshake of whoever connects to it never finishes.
    asio::io_context mute_io_context;
    asio::ip::tcp::acceptor mute_acceptor
        ( mute_io_context,
          asio::ip::tcp::endpoint( asio::ip::make_address("127.0.0.1"),
                                   MUTE_PORT ) );
    std::list<asio::ip::tcp::socket> mute_sockets;
    std::function<void()> accept_next = [&]() {
        mute_sockets.emplace_back(mute_io_context);
        mute_acceptor.async_accept
            ( mute_sockets.back(),
              [&](const asio_error_code& err) {
                  if (err) return;
                  accept_next();
              } );
    };
    accept_next();
    std::thread mute_worker([&]() { mute_io_context.run(); });

    // Stop the listener on every exit path, including a failed check.
    struct mute_listener_guard {
        asio::ip::tcp::acceptor& acceptor_;
        asio::io_context& io_context_;
        std::thread& worker_;
        ~mute_listener_guard() {
            acceptor_.close();
            io_context_.stop();
            if (worker_.joinable()) worker_.join();
        }
    } guard{mute_acceptor, mute_io_context, mute_worker};

    ptr<logger_wrapper> log_wrap = cs_new<logger_wrapper>("./client.log");
    ptr<logger> log_inst = log_wrap;

    asio_service::options asio_opt;
    asio_opt.thread_pool_size_ = 2;
    asio_opt.enable_ssl_ = true;
    asio_opt.skip_verification_ = true;
    asio_opt.server_cert_file_ = "./cert.pem";
    asio_opt.root_cert_file_ = "./cert.pem"; // self-signed.
    asio_opt.server_key_file_ = "./key.pem";
    asio_opt.connection_timeout_ms_ = 1000;

    ptr<asio_service> svc = cs_new<asio_service>(asio_opt, log_inst);
    ptr<rpc_client> client =
        svc->create_client( "tcp://127.0.0.1:" + std::to_string(MUTE_PORT) );

    ptr<req_msg> req = cs_new<req_msg>
                       ( (ulong)0, msg_type::ping_request, 1, 2,
                         (ulong)0, (ulong)0, (ulong)0 );

    std::promise<ptr<rpc_exception>> promise;
    std::future<ptr<rpc_exception>> future = promise.get_future();
    rpc_handler handler = [&promise]( ptr<resp_msg>& resp,
                                      ptr<rpc_exception>& err ) {
        (void)resp;
        promise.set_value(err);
    };

    timer_helper tt;
    client->send(req, handler);

    // Without the connection timeout, the handler is never invoked.
    CHK_TRUE( future.wait_for(std::chrono::seconds(10)) ==
              std::future_status::ready );
    uint64_t elapsed_ms = tt.get_us() / 1000;
    ptr<rpc_exception> result_err = future.get();
    CHK_NONNULL( result_err.get() );
    _msg( "the request failed after %zu ms: %s\n",
          (size_t)elapsed_ms, result_err->what() );
    CHK_SM( elapsed_ms, (uint64_t)10000 );

    client.reset();
    svc->stop();
    svc.reset();

    SimpleLogger::shutdown();
    return 0;
}
#endif

// RPC flags and header sizes, as defined in asio_service.cxx.
static const uint32_t RESP_INCLUDE_META = 0x1;
static const uint32_t RESP_INCLUDE_HINT = 0x2;
static const uint32_t RESP_INCLUDE_RESULT_CODE = 0x20;
static const size_t REQ_HEADER_SIZE = 54;
static const size_t RESP_HEADER_SIZE = 39;

static const uint16_t CANNED_PEER_PORT = 20091;

static std::vector<uint8_t> make_bytes
                            ( const std::function<void(buffer_serializer&)>& writer )
{
    ptr<buffer> buf = buffer::alloc(1024);
    buffer_serializer bs(buf);
    writer(bs);
    return std::vector<uint8_t>(buf->data_begin(), buf->data_begin() + bs.pos());
}

// A response as `serialize_resp` writes it, with the given flags, data size
// and payload.
static std::vector<uint8_t> make_response(uint32_t flags,
                                          int32 carried_data_size,
                                          const std::vector<uint8_t>& payload)
{
    ptr<buffer> buf = buffer::alloc(RESP_HEADER_SIZE + payload.size());
    buffer_serializer bs(buf);
    bs.put_u8(0x1);
    bs.put_u8((uint8_t)msg_type::ping_response);
    bs.put_i32(2);
    bs.put_i32(1);
    bs.put_u64(0);
    bs.put_u64(0);
    bs.put_u8(1);
    bs.put_i32(carried_data_size);
    uint32_t crc = crc32_8(buf->data_begin(), RESP_HEADER_SIZE - 8, 0);
    bs.put_u64(((uint64_t)flags << 32) | crc);
    if (!payload.empty()) bs.put_raw(payload.data(), payload.size());
    return std::vector<uint8_t>(buf->data_begin(), buf->data_begin() + buf->size());
}

// Answers the request on every accepted connection with `response`, and keeps
// the connection open until destroyed.
class canned_response_peer {
public:
    canned_response_peer(uint16_t port, const std::vector<uint8_t>& response)
        : acceptor_( io_context_,
                     asio::ip::tcp::endpoint( asio::ip::make_address("127.0.0.1"),
                                              port ) )
        , response_(response)
    {
        accept_next();
        worker_ = std::thread([this]() { io_context_.run(); });
    }

    ~canned_response_peer() {
        io_context_.stop();
        if (worker_.joinable()) worker_.join();
    }

private:
    struct connection {
        explicit connection(asio::io_context& io_context)
            : socket_(io_context)
            , header_(buffer::alloc(REQ_HEADER_SIZE))
            {}
        asio::ip::tcp::socket socket_;
        ptr<buffer> header_;
        std::vector<uint8_t> payload_;
    };

    void accept_next() {
        connections_.emplace_back(io_context_);
        connection& conn = connections_.back();
        acceptor_.async_accept
            ( conn.socket_,
              [this, &conn](const asio_error_code& err) {
                  if (err) return;
                  read_request(conn);
                  accept_next();
              } );
    }

    void read_request(connection& conn) {
        asio::async_read
            ( conn.socket_,
              asio::buffer(conn.header_->data_begin(), REQ_HEADER_SIZE),
              [this, &conn](const asio_error_code& err, size_t) {
                  if (err) return;
                  // The data size precedes the 8 bytes of flags and CRC.
                  buffer_serializer bs(conn.header_);
                  bs.pos(REQ_HEADER_SIZE - 8 - 4);
                  conn.payload_.resize((size_t)bs.get_i32());
                  asio::async_read
                      ( conn.socket_,
                        asio::buffer(conn.payload_),
                        [this, &conn](const asio_error_code& err, size_t) {
                            if (err) return;
                            asio::async_write
                                ( conn.socket_,
                                  asio::buffer(response_),
                                  [](const asio_error_code&, size_t) {} );
                        } );
              } );
    }

    asio::io_context io_context_;
    asio::ip::tcp::acceptor acceptor_;
    std::vector<uint8_t> response_;
    std::list<connection> connections_;
    std::thread worker_;
};

struct canned_response_result {
    bool called_;
    ptr<resp_msg> resp_;
    ptr<rpc_exception> err_;
};

// Sends one request to a peer that answers with `response`, and waits up to
// 5 seconds for the handler. `resp_meta`, if given, receives the response meta.
static canned_response_result send_to_canned_peer
                              ( const std::vector<uint8_t>& response,
                                bool streaming,
                                std::string* resp_meta = nullptr )
{
    canned_response_peer peer(CANNED_PEER_PORT, response);

    ptr<logger_wrapper> log_wrap = cs_new<logger_wrapper>("./client.log");
    ptr<logger> log_inst = log_wrap;

    asio_service::options asio_opt;
    asio_opt.thread_pool_size_ = 2;
    asio_opt.streaming_mode_ = streaming;
    if (resp_meta) {
        asio_opt.read_resp_meta_ = [resp_meta]( const asio_service_meta_cb_params&,
                                                const std::string& meta ) {
            *resp_meta = meta;
            return true;
        };
    }

    ptr<asio_service> svc = cs_new<asio_service>(asio_opt, log_inst);
    ptr<rpc_client> client =
        svc->create_client( "tcp://127.0.0.1:" + std::to_string(CANNED_PEER_PORT) );

    ptr<req_msg> req = cs_new<req_msg>
                       ( (ulong)0, msg_type::ping_request, 1, 2,
                         (ulong)0, (ulong)0, (ulong)0 );

    std::promise<canned_response_result> promise;
    std::future<canned_response_result> future = promise.get_future();
    rpc_handler handler = [&promise]( ptr<resp_msg>& resp,
                                      ptr<rpc_exception>& err ) {
        promise.set_value(canned_response_result{true, resp, err});
    };
    client->send(req, handler);

    canned_response_result result{false, nullptr, nullptr};
    if ( future.wait_for(std::chrono::seconds(5)) ==
         std::future_status::ready ) {
        result = future.get();
    }

    client.reset();
    svc->stop();
    svc.reset();
    return result;
}

static std::string ctx_str(ptr<buffer> ctx) {
    return std::string((const char*)ctx->data_begin(), ctx->size());
}

struct malformed_response_case {
    const char* name_;
    uint32_t flags_;
    int32 carried_data_size_;
    std::vector<uint8_t> payload_;
    const char* marker_;
};

static const std::vector<malformed_response_case>& malformed_response_cases() {
    const uint32_t META = RESP_INCLUDE_META;
    const uint32_t HINT = RESP_INCLUDE_HINT;
    const uint32_t RC = RESP_INCLUDE_RESULT_CODE;
    static const std::vector<malformed_response_case> cases = {
        { "size minus one", 0, -1,
          std::vector<uint8_t>(64, 0x41), "bad data size" },
        { "size int32 min", 0, INT32_MIN,
          std::vector<uint8_t>(64, 0x41), "bad data size" },
        { "result code underflow", RC, 2,
          std::vector<uint8_t>(2, 0), "malformed result code" },
        { "hint length past the end", HINT | RC, 16,
          make_bytes([](buffer_serializer& bs) {
              bs.put_u16(0);
              bs.put_u16(0xFFFF);
              bs.put_i64(1);
              bs.put_i32(0);
          }),
          "malformed hint" },
        { "hint length below eight", HINT | RC, 16,
          make_bytes([](buffer_serializer& bs) {
              bs.put_u16(0);
              bs.put_u16(0);
              bs.put_i64(1);
              bs.put_i32(0);
          }),
          "malformed hint" },
        { "truncated hint", HINT, 1,
          std::vector<uint8_t>(1, 0), "malformed hint" },
        { "truncated meta length", META, 3,
          std::vector<uint8_t>(3, 0), "malformed meta" },
        { "meta length past the end", META, 8,
          make_bytes([](buffer_serializer& bs) {
              bs.put_u32(100);
              bs.put_u32(0);
          }),
          "malformed meta" },
        { "zero size with result code", RC, 0,
          std::vector<uint8_t>(), "malformed result code" },
        { "zero size with meta", META, 0,
          std::vector<uint8_t>(), "malformed meta" },
        { "zero size with hint", HINT, 0,
          std::vector<uint8_t>(), "malformed hint" },
    };
    return cases;
}

static const malformed_response_case* current_malformed_response_case = nullptr;

int malformed_response_test(bool streaming) {
    reset_log_files();

    const malformed_response_case& c = *current_malformed_response_case;
    canned_response_result result = send_to_canned_peer
        ( make_response(c.flags_, c.carried_data_size_, c.payload_), streaming );

    CHK_TRUE( result.called_ );
    CHK_NULL( result.resp_.get() );
    CHK_NONNULL( result.err_.get() );
    std::string what = result.err_->what();
    _msg("%s\n", what.c_str());
    CHK_TRUE( what.find(c.marker_) != std::string::npos );
    CHK_TRUE( what.find("CRC mismatch") == std::string::npos );

    SimpleLogger::shutdown();
    return 0;
}

int well_formed_response_test(bool streaming) {
    reset_log_files();

    const uint32_t META = RESP_INCLUDE_META;
    const uint32_t HINT = RESP_INCLUDE_HINT;
    const uint32_t RC = RESP_INCLUDE_RESULT_CODE;
    const int32 FAILED = cmd_result_code::FAILED;

    // Only a result code.
    {
        std::vector<uint8_t> payload = make_bytes([&](buffer_serializer& bs) {
            bs.put_i32(FAILED);
        });
        canned_response_result result = send_to_canned_peer
            ( make_response(RC, (int32)payload.size(), payload), streaming );
        CHK_TRUE( result.called_ );
        CHK_NULL( result.err_.get() );
        CHK_NONNULL( result.resp_.get() );
        CHK_EQ( cmd_result_code::FAILED, result.resp_->get_result_code() );
        CHK_NULL( result.resp_->get_ctx().get() );
    }

    // Meta, hint, context and result code.
    {
        std::vector<uint8_t> payload = make_bytes([&](buffer_serializer& bs) {
            bs.put_str("abc");
            bs.put_u16(0);
            bs.put_u16(8);
            bs.put_i64(12345);
            bs.put_raw("hello", 5);
            bs.put_i32(FAILED);
        });
        std::string resp_meta;
        canned_response_result result = send_to_canned_peer
            ( make_response(META | HINT | RC, (int32)payload.size(), payload),
              streaming, &resp_meta );
        CHK_TRUE( result.called_ );
        CHK_NULL( result.err_.get() );
        CHK_NONNULL( result.resp_.get() );
        CHK_EQ( std::string("abc"), resp_meta );
        CHK_EQ( (int64)12345, result.resp_->get_next_batch_size_hint_in_bytes() );
        CHK_NONNULL( result.resp_->get_ctx().get() );
        CHK_EQ( std::string("hello"), ctx_str(result.resp_->get_ctx()) );
        CHK_EQ( cmd_result_code::FAILED, result.resp_->get_result_code() );
    }

    // Only a context.
    {
        std::vector<uint8_t> payload = make_bytes([](buffer_serializer& bs) {
            bs.put_raw("hello", 5);
        });
        canned_response_result result = send_to_canned_peer
            ( make_response(0, (int32)payload.size(), payload), streaming );
        CHK_TRUE( result.called_ );
        CHK_NULL( result.err_.get() );
        CHK_NONNULL( result.resp_.get() );
        CHK_NONNULL( result.resp_->get_ctx().get() );
        CHK_EQ( std::string("hello"), ctx_str(result.resp_->get_ctx()) );
    }

    SimpleLogger::shutdown();
    return 0;
}

int hint_extension_test(bool streaming) {
    reset_log_files();

    // A hint 4 bytes longer than the one this version writes.
    std::vector<uint8_t> payload = make_bytes([](buffer_serializer& bs) {
        bs.put_u16(0);
        bs.put_u16(12);
        bs.put_i64(777);
        bs.put_u32(0xEEEEEEEE);
        bs.put_raw("hi", 2);
        bs.put_i32(cmd_result_code::FAILED);
    });
    canned_response_result result = send_to_canned_peer
        ( make_response( RESP_INCLUDE_HINT | RESP_INCLUDE_RESULT_CODE,
                         (int32)payload.size(), payload ),
          streaming );
    CHK_TRUE( result.called_ );
    CHK_NULL( result.err_.get() );
    CHK_NONNULL( result.resp_.get() );
    CHK_EQ( (int64)777, result.resp_->get_next_batch_size_hint_in_bytes() );
    CHK_NONNULL( result.resp_->get_ctx().get() );
    CHK_EQ( std::string("hi"), ctx_str(result.resp_->get_ctx()) );
    CHK_EQ( cmd_result_code::FAILED, result.resp_->get_result_code() );

    SimpleLogger::shutdown();
    return 0;
}

int config_entry_index_race_test() {
    reset_log_files();

    std::string s1_addr = "tcp://127.0.0.1:20010";
    std::string s2_addr = "tcp://127.0.0.1:20020";
    std::string s3_addr = "tcp://127.0.0.1:20030";

    RaftAsioPkg s1(1, s1_addr);
    RaftAsioPkg s2(2, s2_addr);
    RaftAsioPkg s3(3, s3_addr);
    std::vector<RaftAsioPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers(pkgs, false) );
    CHK_Z( make_group(pkgs) );
    for (auto& pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 0;
        pp->raftServer->update_params(param);
    }
    CHK_TRUE( s1.raftServer->is_leader() );

    // In the default `dual_mutex` mode, client appends take only `cli_lock_`,
    // so they race with the config entries that `set_user_ctx` appends.
    // Each `set_user_ctx` waits for a client entry appended after the
    // previous one.
    const size_t NUM_APPENDS = 2000;
    std::atomic<size_t> num_accepted(0);
    std::atomic<size_t> num_appenders_done(0);
    std::atomic<size_t> num_ctx_changes(0);
    std::atomic<size_t> num_ctx_changes_at_first_done(0);
    std::atomic<bool> ctx_thread_started(false);
    // `1 +` the largest `num_ctx_changes` seen by an accepted append when it started.
    std::atomic<size_t> appended_after(0);
    auto appender = [&]() {
        while (!ctx_thread_started) std::this_thread::yield();
        for (size_t ii = 0; ii < NUM_APPENDS; ++ii) {
            size_t started_after = num_ctx_changes + 1;
            std::string test_msg = "app" + std::to_string(ii);
            ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
            msg->put(test_msg);
            if (!s1.raftServer->append_entries( {msg} )->get_accepted()) continue;
            ++num_accepted;
            size_t cur = appended_after;
            while ( cur < started_after &&
                    !appended_after.compare_exchange_weak(cur, started_after) ) {}
        }
        if (num_appenders_done++ == 0) {
            num_ctx_changes_at_first_done = num_ctx_changes.load();
        }
    };
    std::thread t1(appender);
    std::thread t2(appender);
    std::thread t3([&]() {
        ctx_thread_started = true;
        while (num_appenders_done < 2) {
            if (appended_after <= num_ctx_changes) {
                std::this_thread::yield();
                continue;
            }
            s1.raftServer->set_user_ctx("ctx" + std::to_string(num_ctx_changes.load()));
            ++num_ctx_changes;
        }
    });
    t1.join();
    t2.join();
    t3.join();
    CHK_EQ( 2 * NUM_APPENDS, num_accepted.load() );
    CHK_GT( num_ctx_changes_at_first_done.load(), 0 );

    // Every config entry is stored at the index it names, links to the config
    // entry before it, and has a client entry between them.
    ptr<log_store> ls = s1.getTestMgr()->load_log_store();
    uint64_t last_conf_idx = 0;
    size_t num_apps_since_conf = 0;
    size_t num_ctx_confs = 0;
    for (uint64_t ii = ls->start_index(); ii < ls->next_slot(); ++ii) {
        ptr<log_entry> le = ls->entry_at(ii);
        if (le->get_val_type() != log_val_type::conf) {
            ++num_apps_since_conf;
            continue;
        }
        ptr<cluster_config> conf = cluster_config::deserialize(le->get_buf());
        CHK_EQ( ii, conf->get_log_idx() );
        if (last_conf_idx) {
            CHK_EQ( last_conf_idx, conf->get_prev_log_idx() );
        }
        if (!conf->get_user_ctx().empty()) {
            ++num_ctx_confs;
            CHK_GT( num_apps_since_conf, 0 );
        }
        last_conf_idx = ii;
        num_apps_since_conf = 0;
    }
    CHK_EQ( num_ctx_changes.load(), num_ctx_confs );

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    TestSuite::sleep_sec(1, "shutting down");

    SimpleLogger::shutdown();
    return 0;
}

class LeaderElectionTimeoutCounter : public logger {
public:
    explicit LeaderElectionTimeoutCounter(ptr<logger> base) : base_(base) {}

    void put_details(int level,
                     const char* source_file,
                     const char* func_name,
                     size_t line_number,
                     const std::string& log_line) override {
        if (log_line.find("A leader should never encounter election timeout")
                != std::string::npos) {
            ++count_;
        }
        base_->put_details(level, source_file, func_name, line_number, log_line);
    }

    void set_level(int l) override { base_->set_level(l); }

    int get_level() override { return base_->get_level(); }

    std::atomic<size_t> count_{0};

private:
    ptr<logger> base_;
};

int single_server_zero_election_timeout_test() {
    reset_log_files();

    RaftAsioPkg s1(1, "tcp://127.0.0.1:20010");
    std::vector<RaftAsioPkg*> pkgs = {&s1};
    CHK_Z( launch_servers(pkgs, false) );
    CHK_TRUE( s1.raftServer->is_leader() );
    s1.raftServer->shutdown();
    s1.stopAsio();

    // The timeouts of ClickHouse Keeper's single-server test config.
    raft_params params = s1.raftServer->get_current_params();
    params.with_hb_interval(0);
    params.with_election_timeout_lower(0);
    params.with_election_timeout_upper(0);
    ptr<LeaderElectionTimeoutCounter> counter =
        cs_new<LeaderElectionTimeoutCounter>(s1.myLog);
    s1.myLog = counter;

    // Each restart elects the server again, from its election timeout.
    for (size_t ii = 0; ii < 10; ++ii) {
        s1.restartServer(&params);
        for (size_t jj = 0; jj < 100 && !s1.raftServer->is_leader(); ++jj) {
            TestSuite::sleep_ms(10);
        }
        CHK_TRUE( s1.raftServer->is_leader() );
        // A timer callback that waited for the election runs by then.
        TestSuite::sleep_ms(100);
        s1.raftServer->shutdown();
        s1.stopAsio();
    }
    CHK_Z( counter->count_.load() );

    SimpleLogger::shutdown();
    return 0;
}

}  // namespace asio_service_test;
using namespace asio_service_test;

int main(int argc, char** argv) {
    TestSuite ts(argc, argv);

    ts.options.printTestMessage = true;

    ts.doTest( "make group test",
               make_group_test );

    ts.doTest( "become_follower_test",
               become_follower_test );

    ts.doTest( "leader election test",
               leader_election_test,
               TestRange<bool>( {false, true} ) );

#if !SSL_LIBRARY_NOT_FOUND && \
    (defined(__linux__) || defined(__APPLE__) || defined(__FreeBSD__))
    ts.doTest( "ssl test",
               ssl_test );
#endif

    ts.doTest( "async append handler test",
               async_append_handler_test );

    ts.doTest( "async append handler with order inversion test",
               async_append_handler_with_order_inversion_test );

    ts.doTest( "global manager basic test",
               global_mgr_basic_test );

    ts.doTest( "global manager heavy test",
               global_mgr_heavy_test );

    ts.doTest( "leadership transfer test",
               leadership_transfer_test );

    ts.doTest( "auto forwarding timeout test",
               auto_forwarding_timeout_test );

    ts.doTest( "auto forwarding test",
               auto_forwarding_test,
               TestRange<bool>( {false, true} ) );

    ts.doTest( "priority change forwarded for unknown server test",
               priority_change_forwarded_for_unknown_server_test );

    ts.doTest( "enforced state machine catch-up test",
               enforced_state_machine_catchup_test );

    ts.doTest( "enforced state machine catch-up with term increment test",
               enforced_state_machine_catchup_with_term_inc_test );

    for (bool flag: {true, false}) {
        flag_bg_snapshot_io = flag;
        std::string opt_str = flag_bg_snapshot_io ? " (async)" : " (sync)";

        ts.doTest( "snapshot read failure during join test" + opt_str,
                   snapshot_read_failure_during_join_test,
                   TestRange<size_t>( {10, 999999} ) );

        ts.doTest( "snapshot read failure for lagging server test" + opt_str,
                   snapshot_read_failure_for_lagging_server_test,
                   TestRange<size_t>( {1, 5} ) );

        ts.doTest( "snapshot context timeout normal test" + opt_str,
                   snapshot_context_timeout_normal_test );

        ts.doTest( "snapshot context timeout join test" + opt_str,
                   snapshot_context_timeout_join_test );

        ts.doTest( "snapshot context timeout removed server test" + opt_str,
                   snapshot_context_timeout_removed_server_test );
    }

    ts.doTest( "pause state machine execution test",
               pause_state_machine_execution_test,
               TestRange<bool>( {false, true} ) );

    ts.doTest( "flip learner flag test",
               flip_learner_flag_test);

    ts.doTest( "parallel log append test",
               parallel_log_append_test );

    ts.doTest( "parallel log append early commit test",
               parallel_log_append_early_commit_test );

    ts.doTest( "custom resolver test",
               custom_resolver_test );

    ts.doTest( "log timestamp test",
               log_timestamp_test );

    ts.doTest( "custom io_context test",
               custom_io_context_test );

#if !SSL_LIBRARY_NOT_FOUND
    ts.doTest( "connection timeout test",
               connection_timeout_test );
#endif

    for (const malformed_response_case& c: malformed_response_cases()) {
        current_malformed_response_case = &c;
        ts.doTest( std::string("malformed response test: ") + c.name_,
                   malformed_response_test,
                   TestRange<bool>( {false, true} ) );
    }

    ts.doTest( "well formed response test",
               well_formed_response_test,
               TestRange<bool>( {false, true} ) );

    ts.doTest( "hint extension test",
               hint_extension_test,
               TestRange<bool>( {false, true} ) );

    ts.doTest( "config entry index race test",
               config_entry_index_race_test );

    ts.doTest( "single server zero election timeout test",
               single_server_zero_election_timeout_test );

#ifdef ENABLE_RAFT_STATS
    _msg("raft stats: ENABLED\n");
#else
    _msg("raft stats: DISABLED\n");
#endif
    TestSuite::Msg mm;
    mm << "num allocs: " << raft_server::get_stat_counter("num_buffer_allocs")
       << std::endl
       << "amount of allocs: " << raft_server::get_stat_counter("amount_buffer_allocs")
       << " bytes" << std::endl
       << "num active buffers: " << raft_server::get_stat_counter("num_active_buffers")
       << std::endl
       << "amount of active buffers: "
       << raft_server::get_stat_counter("amount_active_buffers") << " bytes" << std::endl;

    return 0;
}
