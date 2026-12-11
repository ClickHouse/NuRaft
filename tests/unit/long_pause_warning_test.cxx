/************************************************************************
Copyright 2017-2019 eBay Inc.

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

#include "fake_network.hxx"
#include "raft_package_fake.hxx"

#include "raft_params.hxx"
#include "test_common.h"

#include <chrono>
#include <fstream>
#include <string>
#include <thread>
#include <vector>

using namespace nuraft;
using namespace raft_functional_common;

namespace long_pause_warning_test {

static const std::string S2_ADDR = "S2";
static const std::string S3_ADDR = "S3";

// Everything below is counted in the leader's log after this line.
static const std::string MARKER = "== long pause warning test ==";

// Nothing triggers by accident with a large HB; it is lowered for a stall.
// A reply served at once is still far faster than the stall HB.
static const int LARGE_HB_MS = 5000;
static const int STALL_HB_MS = 10;

static const char* SKIPPED = "skipped sending msg to 2 ";
static const char* SUPPRESSED = "long pause warning to 2 is too verbose";
static const char* RECOVERED = "recovered from long pause to peer 2, ";

// Leader S1, S2 is the peer the tests stall, S3 keeps the quorum.
struct Cluster {
    Cluster()
        : f_base(cs_new<FakeNetworkBase>())
        , s1(f_base, 1, "S1")
        , s2(f_base, 2, S2_ADDR)
        , s3(f_base, 3, S3_ADDR)
        , pkgs({&s1, &s2, &s3})
        , saved_limits(raft_server::get_raft_limits())
        , limit(saved_limits.warning_limit_)
    {}

    int launch() {
        raft_params params;
        params.with_election_timeout_lower(0);
        params.with_election_timeout_upper(10000);
        params.with_hb_interval(LARGE_HB_MS);
        params.with_client_req_timeout(1000000);
        params.with_reserved_log_items(0);
        params.with_snapshot_enabled(5);
        params.with_log_sync_stopping_gap(1);
        params.return_method_ = raft_params::async_handler;

        // A stall lasts longer than the default HB x `reconnect_limit_`.
        raft_server::limits limits = saved_limits;
        limits.reconnect_limit_ = 100000;
        raft_server::set_raft_limits(limits);

        CHK_Z( launch_servers(pkgs, &params) );
        CHK_Z( make_group(pkgs) );
        CHK_TRUE( s1.raftServer->is_leader() );
        CHK_Z( s1.fNet->getNumPendingReqs(S2_ADDR) );
        CHK_Z( s1.fNet->getNumPendingResps(S2_ADDR) );
        CHK_Z( s1.fNet->getNumPendingReqs(S3_ADDR) );
        CHK_Z( s1.fNet->getNumPendingResps(S3_ADDR) );
        s1.localLog(MARKER);
        return 0;
    }

    void finish() {
        raft_server::set_raft_limits(saved_limits);
        for (RaftPkg* pkg: pkgs) pkg->raftServer->shutdown();
        f_base->destroy();
    }

    void set_hb(int hb_ms) {
        raft_params params = s1.raftServer->get_current_params();
        params.with_hb_interval(hb_ms);
        s1.raftServer->update_params(params);
    }

    // S2 stops answering: busy with no request in flight.
    int stall(int hb_ms = STALL_HB_MS) {
        set_hb(hb_ms);
        CHK_TRUE( s1.fNet->makePeerBusy(s1.raftServer.get(), 2) );
        std::this_thread::sleep_for( std::chrono::milliseconds(2 * hb_ms) );
        return 0;
    }

    // One heartbeat of the leader is one busy check of the stalled S2.
    int tick(size_t times = 1) {
        for (size_t ii = 0; ii < times; ++ii) {
            s1.fTimer->invoke( timer_task_type::heartbeat_timer );
            // S3 answers, so that the leader keeps the quorum.
            CHK_TRUE( s1.fNet->execReqResp(S3_ADDR) );
        }
        return 0;
    }

    // S2 answers the next request without delay.
    int fast_reply(int hb_ms = LARGE_HB_MS) {
        set_hb(hb_ms);
        s1.fNet->setPeerFree(s1.raftServer.get(), 2);
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        CHK_EQ( 1, s1.fNet->getNumPendingReqs(S2_ADDR) );
        CHK_TRUE( s1.fNet->execReqResp(S2_ADDR) );
        CHK_TRUE( s1.fNet->execReqResp(S3_ADDR) );
        return 0;
    }

    ptr<peer> peer2() {
        return s1.fNet->getPeer(s1.raftServer.get(), 2);
    }

    // End the current window without sleeping.
    void end_window(uint64_t window_ms) {
        uint64_t past_us =
            timer_helper::get_timeofday_us() - (window_ms + 60000) * 1000;
        peer2()->long_pause().set_window_start_us(past_us);
    }

    // S1 steps down and leads again: `become_leader()` runs on the same
    // peer objects, while S2 stays busy.
    int change_leadership() {
        set_hb(LARGE_HB_MS);
        s1.fNet->forceBecomeFollower(s1.raftServer.get());
        s1.fNet->forceBecomeLeader(s1.raftServer.get());
        CHK_TRUE( s1.raftServer->is_leader() );

        // The new config is committed by S1 and S3 only.
        CHK_TRUE( s1.fNet->execReqResp(S3_ADDR) );
        std::vector<RaftPkg*> responsive = {&s1, &s3};
        CHK_Z( wait_for_sm_exec(responsive, COMMIT_TIMEOUT_SEC) );

        // The commit thread asks S3 for more: wait until S3 stays quiet.
        int quiet_ms = 0;
        while (quiet_ms < 50) {
            if ( s1.fNet->execReqResp(S3_ADDR) ) {
                quiet_ms = 0;
                continue;
            }
            std::this_thread::sleep_for( std::chrono::milliseconds(1) );
            ++quiet_ms;
        }
        // S3 answers once more: with a small HB a peer is not responding
        // after `response_limit_` heartbeats.
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
        CHK_TRUE( s1.fNet->execReqResp(S3_ADDR) );
        return 0;
    }

    // Count the lines of the leader's log below the marker.
    size_t count(const char* needle) {
        s1.myLogWrapper->getLogger()->flushAll();
        std::ifstream file("./srv1.log");
        size_t count = 0;
        bool after_marker = false;
        std::string line;
        while (std::getline(file, line)) {
            if (!after_marker) {
                if (line.find(MARKER) != std::string::npos) {
                    after_marker = true;
                }
                continue;
            }
            if (line.find(needle) != std::string::npos) count++;
        }
        return count;
    }

    ptr<FakeNetworkBase> f_base;
    RaftPkg s1;
    RaftPkg s2;
    RaftPkg s3;
    std::vector<RaftPkg*> pkgs;
    raft_server::limits saved_limits;
    const int32 limit;
};

// At most `warning_limit_` "skipped sending" lines per window, and the
// counter stays at the limit however long the stall is.
int budget_per_window_test() {
    reset_log_files();
    Cluster c;
    CHK_Z( c.launch() );

    CHK_Z( c.stall() );
    CHK_Z( c.tick(c.limit) );
    CHK_EQ( c.limit, c.count(SKIPPED) );
    CHK_EQ( 0, c.count(SUPPRESSED) );

    CHK_Z( c.tick(1) );
    CHK_EQ( c.limit, c.count(SKIPPED) );
    CHK_EQ( 1, c.count(SUPPRESSED) );
    CHK_TRUE( c.peer2()->long_pause().is_suppressed() );

    CHK_Z( c.tick(1000) );
    CHK_EQ( c.limit, c.count(SKIPPED) );
    CHK_EQ( 1, c.count(SUPPRESSED) );
    CHK_EQ( c.limit, c.peer2()->long_pause().warnings() );

    c.finish();
    return 0;
}

// A new window allows a new burst. The `suppressed` flag survives it and
// is cleared by the first fast reply, with a single "recovered" line.
int window_refill_test() {
    reset_log_files();
    Cluster c;
    CHK_Z( c.launch() );

    CHK_Z( c.stall() );
    CHK_Z( c.tick(c.limit + 1) );
    CHK_EQ( 1, c.count(SUPPRESSED) );

    c.end_window(c.saved_limits.warning_rearm_interval_ms_);
    CHK_Z( c.tick(c.limit) );
    CHK_EQ( 2 * c.limit, c.count(SKIPPED) );
    CHK_EQ( 1, c.count(SUPPRESSED) );
    CHK_EQ( 0, c.count(RECOVERED) );
    CHK_TRUE( c.peer2()->long_pause().is_suppressed() );

    CHK_Z( c.tick(1) );
    CHK_EQ( 2 * c.limit, c.count(SKIPPED) );

    CHK_Z( c.fast_reply() );
    CHK_EQ( 1, c.count(RECOVERED) );
    CHK_FALSE( c.peer2()->long_pause().is_suppressed() );
    // The reply does not refill the budget.
    CHK_EQ( c.limit, c.peer2()->long_pause().warnings() );

    CHK_Z( c.fast_reply() );
    CHK_EQ( 1, c.count(RECOVERED) );

    c.finish();
    return 0;
}

// A reply slower than HB does not clear the `suppressed` flag.
int slow_reply_test() {
    reset_log_files();
    Cluster c;
    CHK_Z( c.launch() );

    // A real request is in flight, its response is withheld.
    CHK_FALSE( c.s1.fNet->isPeerBusy(c.s1.raftServer.get(), 2) );
    c.set_hb(STALL_HB_MS);
    c.s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_EQ( 1, c.s1.fNet->getNumPendingReqs(S2_ADDR) );
    CHK_TRUE( c.s1.fNet->execReqResp(S3_ADDR) );
    CHK_TRUE( c.s1.fNet->delieverReqTo(S2_ADDR) );
    CHK_EQ( 1, c.s1.fNet->getNumPendingResps(S2_ADDR) );
    std::this_thread::sleep_for(
        std::chrono::milliseconds(2 * STALL_HB_MS) );

    CHK_Z( c.tick(c.limit + 1) );
    CHK_EQ( 1, c.count(SUPPRESSED) );

    // The response takes longer than HB.
    std::this_thread::sleep_for(
        std::chrono::milliseconds(2 * STALL_HB_MS) );
    CHK_TRUE( c.s1.fNet->handleRespFrom(S2_ADDR) );
    CHK_EQ( 0, c.count(RECOVERED) );
    CHK_TRUE( c.peer2()->long_pause().is_suppressed() );

    c.finish();
    return 0;
}

// A reconnect does not change the `suppressed` flag.
int reconnect_test() {
    reset_log_files();
    Cluster c;
    CHK_Z( c.launch() );

    CHK_Z( c.stall() );
    CHK_Z( c.tick(c.limit + 1) );
    CHK_EQ( 1, c.count(SUPPRESSED) );

    CHK_TRUE( c.s1.fNet->forceRecreatePeerRpc(c.s1.raftServer.get(), 2) );
    CHK_TRUE( c.peer2()->long_pause().is_suppressed() );
    CHK_EQ( c.limit, c.peer2()->long_pause().warnings() );

    CHK_Z( c.fast_reply() );
    CHK_EQ( 1, c.count(RECOVERED) );

    c.finish();
    return 0;
}

// `warning_rearm_interval_ms_ = 0`: the window never ends, a slow peer
// gets a single burst.
int zero_window_test() {
    reset_log_files();
    Cluster c;
    CHK_Z( c.launch() );
    raft_server::limits limits = raft_server::get_raft_limits();
    limits.warning_rearm_interval_ms_ = 0;
    raft_server::set_raft_limits(limits);

    CHK_Z( c.stall() );
    CHK_Z( c.tick(c.limit + 1) );
    CHK_EQ( c.limit, c.count(SKIPPED) );
    CHK_EQ( 1, c.count(SUPPRESSED) );

    c.end_window(0);
    CHK_Z( c.tick(c.limit) );
    CHK_EQ( c.limit, c.count(SKIPPED) );
    CHK_EQ( 1, c.count(SUPPRESSED) );

    c.finish();
    return 0;
}

// `warning_limit_ = 0`: nothing is logged at all, as before this change.
int zero_limit_test() {
    reset_log_files();
    Cluster c;
    CHK_Z( c.launch() );
    raft_server::limits limits = raft_server::get_raft_limits();
    limits.warning_limit_ = 0;
    raft_server::set_raft_limits(limits);

    CHK_Z( c.stall() );
    CHK_Z( c.tick(c.limit) );
    c.end_window(0);
    CHK_Z( c.tick(c.limit) );
    CHK_EQ( 0, c.count(SKIPPED) );
    CHK_EQ( 0, c.count(SUPPRESSED) );

    CHK_Z( c.fast_reply() );
    CHK_EQ( 0, c.count(RECOVERED) );
    CHK_FALSE( c.peer2()->long_pause().is_suppressed() );

    c.finish();
    return 0;
}

// A new slow episode after a recovery, inside the same window, has no
// budget left and stays silent. The next window reports it again.
int silent_after_recovery_test() {
    reset_log_files();
    Cluster c;
    CHK_Z( c.launch() );

    CHK_Z( c.stall() );
    CHK_Z( c.tick(c.limit + 1) );
    CHK_Z( c.fast_reply() );
    CHK_EQ( 1, c.count(RECOVERED) );

    CHK_Z( c.stall() );
    CHK_Z( c.tick(10) );
    CHK_EQ( c.limit, c.count(SKIPPED) );
    CHK_EQ( 1, c.count(SUPPRESSED) );
    CHK_FALSE( c.peer2()->long_pause().is_suppressed() );

    CHK_Z( c.fast_reply() );
    CHK_EQ( 1, c.count(RECOVERED) );

    c.end_window(c.saved_limits.warning_rearm_interval_ms_);
    CHK_Z( c.stall() );
    CHK_Z( c.tick(c.limit + 1) );
    CHK_EQ( 2 * c.limit, c.count(SKIPPED) );
    CHK_EQ( 2, c.count(SUPPRESSED) );
    CHK_TRUE( c.peer2()->long_pause().is_suppressed() );
    CHK_Z( c.fast_reply() );
    CHK_EQ( 2, c.count(RECOVERED) );

    c.finish();
    return 0;
}

// A leadership change while suppressed: the still-slow peer gets a fresh
// budget in the new term.
int leadership_change_fresh_budget_test() {
    reset_log_files();
    Cluster c;
    CHK_Z( c.launch() );

    CHK_Z( c.stall() );
    CHK_Z( c.tick(c.limit + 1) );
    CHK_EQ( 1, c.count(SUPPRESSED) );

    CHK_Z( c.change_leadership() );
    CHK_FALSE( c.peer2()->long_pause().is_suppressed() );
    CHK_EQ( 0, c.peer2()->long_pause().warnings() );
    CHK_EQ( c.limit, c.count(SKIPPED) );

    c.set_hb(STALL_HB_MS);
    std::this_thread::sleep_for(
        std::chrono::milliseconds(2 * STALL_HB_MS) );
    CHK_Z( c.tick(c.limit) );
    CHK_EQ( 2 * c.limit, c.count(SKIPPED) );
    CHK_EQ( 1, c.count(SUPPRESSED) );

    CHK_Z( c.tick(1) );
    CHK_EQ( 2 * c.limit, c.count(SKIPPED) );
    CHK_EQ( 2, c.count(SUPPRESSED) );
    CHK_TRUE( c.peer2()->long_pause().is_suppressed() );
    CHK_EQ( 0, c.count(RECOVERED) );

    c.finish();
    return 0;
}

// A fast reply after a leadership change logs no "recovered" line for the
// suppressed episode of the previous term.
int leadership_change_no_recovery_test() {
    reset_log_files();
    Cluster c;
    CHK_Z( c.launch() );

    CHK_Z( c.stall() );
    CHK_Z( c.tick(c.limit + 1) );
    CHK_EQ( 1, c.count(SUPPRESSED) );

    CHK_Z( c.change_leadership() );
    CHK_Z( c.fast_reply() );
    CHK_EQ( 0, c.count(RECOVERED) );

    c.finish();
    return 0;
}

// With the latency moving around HB, a fast reply does not refill the
// budget.
int latency_around_hb_test() {
    reset_log_files();
    Cluster c;
    CHK_Z( c.launch() );

    // Slow stalls (twice HB) alternate with replies served at once.
    const int hb_ms = 10 * STALL_HB_MS;
    for (int ii = 0; ii < c.limit / 5 + 2; ++ii) {
        CHK_Z( c.stall(hb_ms) );
        CHK_Z( c.tick(5) );
        CHK_Z( c.fast_reply(hb_ms) );
    }
    CHK_EQ( c.limit, c.count(SKIPPED) );
    CHK_EQ( 1, c.count(SUPPRESSED) );
    CHK_EQ( 1, c.count(RECOVERED) );

    c.finish();
    return 0;
}

// Stream mode sends to a busy peer. A late reply to the older request
// does not log "recovered", though the last send was just now.
int stream_mode_late_reply_test() {
    reset_log_files();
    Cluster c;
    CHK_Z( c.launch() );
    raft_params params = c.s1.raftServer->get_current_params();
    params.max_log_gap_in_stream_ = 100;
    c.s1.raftServer->update_params(params);

    CHK_Z( c.stall() );
    CHK_Z( c.tick(c.limit + 1) );

    // The first request, then a streamed one while S2 is busy.
    c.s1.fNet->setPeerFree(c.s1.raftServer.get(), 2);
    c.s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_TRUE( c.s1.fNet->execReqResp(S3_ADDR) );
    CHK_EQ( 1, c.s1.fNet->getNumPendingReqs(S2_ADDR) );
    ptr<peer> p2 = c.peer2();
    p2->set_last_streamed_log_idx(0, p2->get_next_log_idx() - 1);
    std::this_thread::sleep_for(
        std::chrono::milliseconds(4 * STALL_HB_MS) );
    c.s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    CHK_TRUE( c.s1.fNet->execReqResp(S3_ADDR) );
    CHK_EQ( 2, c.s1.fNet->getNumPendingReqs(S2_ADDR) );

    // Both replies are late by the send time of their own request.
    CHK_TRUE( c.s1.fNet->delieverReqTo(S2_ADDR) );
    CHK_TRUE( c.s1.fNet->handleRespFrom(S2_ADDR) );
    CHK_EQ( 0, c.count(RECOVERED) );
    CHK_TRUE( p2->long_pause().is_suppressed() );

    std::this_thread::sleep_for(
        std::chrono::milliseconds(2 * STALL_HB_MS) );
    CHK_TRUE( c.s1.fNet->delieverReqTo(S2_ADDR) );
    CHK_TRUE( c.s1.fNet->handleRespFrom(S2_ADDR) );
    CHK_EQ( 0, c.count(RECOVERED) );
    CHK_TRUE( p2->long_pause().is_suppressed() );

    CHK_Z( c.fast_reply() );
    CHK_EQ( 1, c.count(RECOVERED) );

    c.finish();
    return 0;
}

// Stream mode: the leader keeps sending to a busy peer instead of
// warning. Once the stream is over, the window budget applies as usual.
int stream_mode_budget_test() {
    reset_log_files();
    Cluster c;
    CHK_Z( c.launch() );
    raft_params params = c.s1.raftServer->get_current_params();
    params.max_log_gap_in_stream_ = 100;
    c.s1.raftServer->update_params(params);

    CHK_Z( c.stall() );
    ptr<peer> p2 = c.peer2();
    p2->set_last_streamed_log_idx(0, p2->get_next_log_idx() - 1);
    CHK_Z( c.tick(50) );
    CHK_EQ( 0, c.count(SKIPPED) );
    CHK_EQ( 50, c.s1.fNet->getNumPendingReqs(S2_ADDR) );

    p2->reset_stream();
    std::this_thread::sleep_for(
        std::chrono::milliseconds(2 * STALL_HB_MS) );
    CHK_Z( c.tick(c.limit + 50) );
    CHK_EQ( c.limit, c.count(SKIPPED) );
    CHK_EQ( 1, c.count(SUPPRESSED) );

    c.finish();
    return 0;
}

} // namespace long_pause_warning_test;
using namespace long_pause_warning_test;

int main(int argc, char** argv) {
    TestSuite ts(argc, argv);

    ts.options.printTestMessage = false;

    ts.doTest( "budget per window", budget_per_window_test );
    ts.doTest( "window refill", window_refill_test );
    ts.doTest( "slow reply", slow_reply_test );
    ts.doTest( "reconnect", reconnect_test );
    ts.doTest( "zero window", zero_window_test );
    ts.doTest( "zero limit", zero_limit_test );
    ts.doTest( "silent after recovery", silent_after_recovery_test );
    ts.doTest( "leadership change: fresh budget",
               leadership_change_fresh_budget_test );
    ts.doTest( "leadership change: no recovery",
               leadership_change_no_recovery_test );
    ts.doTest( "latency around HB", latency_around_hb_test );
    ts.doTest( "stream mode: late reply", stream_mode_late_reply_test );
    ts.doTest( "stream mode: budget", stream_mode_budget_test );

    return 0;
}
