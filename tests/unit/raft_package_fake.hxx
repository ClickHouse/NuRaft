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

#include "fake_network.hxx"
#include "handle_custom_notification.hxx"
#include "raft_functional_common.hxx"

#include "event_awaiter.hxx"

using namespace nuraft;
using namespace raft_functional_common;

static size_t ATTR_UNUSED COMMIT_TIME_MS = 50;
static size_t ATTR_UNUSED COMMIT_TIMEOUT_SEC = 3;

class RaftPkg {
public:
    RaftPkg(ptr<FakeNetworkBase>& f_base,
            int srv_id,
            const std::string& endpoint)
        : myId(srv_id)
        , myEndpoint(endpoint)
        , fBase(f_base)
        , fNet(nullptr)
        , fTimer(nullptr)
        , sMgr(nullptr)
        , sm(nullptr)
        , myLogWrapper(nullptr)
        , myLog(nullptr)
        , listener(nullptr)
        , rpcCliFactory(nullptr)
        , scheduler(nullptr)
        , ctx(nullptr)
        , raftServer(nullptr)
        {}

    ~RaftPkg() {
        if (myLogWrapper) myLogWrapper->destroy();
        if (fNet) fNet->shutdown();
    }

    void initServer(raft_params* given_params = nullptr,
                    const raft_server::init_options& opt =
                        raft_server::init_options(false, true, true),
                    std::function<void(RaftPkg*)> init_cb = nullptr)
    {
        fNet = cs_new<FakeNetwork>( myEndpoint, fBase );
        fBase->addNetwork(fNet);

        fTimer = cs_new<FakeTimer>( myEndpoint, fBase->getLogger() );
        sMgr = cs_new<TestMgr>(myId, myEndpoint);
        sm = cs_new<TestSm>( fBase->getLogger() );

        std::string log_file_name = "./srv" + std::to_string(myId) + ".log";
        myLogWrapper = cs_new<logger_wrapper>(log_file_name);
        myLog = myLogWrapper;

        listener = fNet;
        rpcCliFactory = fNet;
        scheduler = fTimer;

        if (!given_params) {
            params.with_election_timeout_lower(0);
            params.with_election_timeout_upper(10000);
            params.with_hb_interval(5000);
            params.with_client_req_timeout(1000000);
            params.with_reserved_log_items(0);
            params.with_snapshot_enabled(5);
            params.with_log_sync_stopping_gap(1);
        } else {
            params = *given_params;
        }
        // For deterministic test, we should not use BG thread.
        params.use_bg_thread_for_urgent_commit_ = false;

        ctx = new context( sMgr, sm, {listener}, myLog,
                           rpcCliFactory, scheduler, params );

        if (init_cb) {
            // Before initialization, invoke the callback.
            init_cb(this);
        }

        raftServer = cs_new<raft_server>(ctx, opt);
    }

    /**
     * Re-init Raft server without changing internal data including state machine.
     */
    void restartServer(raft_params* given_params = nullptr,
                       const raft_server::init_options& opt =
                           raft_server::init_options(false, true, true))
    {
        fNet->goesOnline();

        if (!given_params) {
            params.with_election_timeout_lower(0);
            params.with_election_timeout_upper(10000);
            params.with_hb_interval(5000);
            params.with_client_req_timeout(1000000);
            params.with_reserved_log_items(0);
            params.with_snapshot_enabled(5);
            params.with_log_sync_stopping_gap(1);
        } else {
            params = *given_params;
        }
        // For deterministic test, we should not use BG thread.
        params.use_bg_thread_for_urgent_commit_ = false;

        ctx = new context( sMgr, sm, {listener}, myLog,
                           rpcCliFactory, scheduler, params );
        raftServer = cs_new<raft_server>(ctx, opt);
    }

    void free() {
        // WARNING:
        //   Due to circular reference base <-> net,
        //   should cut off it here.
        fBase->removeNetwork(myEndpoint);
    }

    TestMgr* getTestMgr() const {
        return static_cast<TestMgr*>(sMgr.get());
    }

    TestSm* getTestSm() const {
        return static_cast<TestSm*>(sm.get());
    }

    void dbgLog(const std::string& msg) {
        SimpleLogger* ll = fBase->getLogger();
        _s_info(ll) << msg;
    }

    void localLog(const std::string& msg) {
        SimpleLogger* ll = myLogWrapper->getLogger();
        _s_info(ll) << msg;
    }

    void dropPeerConnection(int peer_id) {
        fNet->dropPeerConnection(raftServer.get(), peer_id);
    }

    int myId;
    std::string myEndpoint;
    ptr<FakeNetworkBase> fBase;
    ptr<FakeNetwork> fNet;
    ptr<FakeTimer> fTimer;
    ptr<state_mgr> sMgr;
    ptr<state_machine> sm;
    ptr<logger_wrapper> myLogWrapper;
    ptr<logger> myLog;
    ptr<rpc_listener> listener;
    ptr<rpc_client_factory> rpcCliFactory;
    ptr<delayed_task_scheduler> scheduler;
    raft_params params;
    context* ctx;
    ptr<raft_server> raftServer;
};

// ===== Helper functions waiting for the execution of state machine ====
// NOTE: A single thread at a time (not MT-safe).
static std::atomic<bool> commit_done(false);
static std::list<int> removed_servers;
static std::vector<RaftPkg*> pkgs_to_watch;
static std::mutex pkgs_to_watch_lock;
static nuraft::EventAwaiter ea_wait_for_commit;

static bool ATTR_UNUSED check_pkgs() {
    // Check if all current committed logs are executed in
    // their state machines.
    std::lock_guard<std::mutex> l(pkgs_to_watch_lock);
    for (RaftPkg* pp: pkgs_to_watch) {
        if ( pp->raftServer->get_committed_log_idx() <
             pp->raftServer->get_target_committed_log_idx() ) {
            return false;
        }
    }
    return true;
}

static int ATTR_UNUSED wait_for_sm_exec(const std::vector<RaftPkg*>& pkgs,
                                        size_t timeout_sec)
{
    {
        std::lock_guard<std::mutex> l(pkgs_to_watch_lock);
        pkgs_to_watch = pkgs;
    }
    TestSuite::GcFunc gc_pkgs([&]() {
        // Auto clear.
        std::lock_guard<std::mutex> l(pkgs_to_watch_lock);
        pkgs_to_watch.clear();
    });

    // Only `check_pkgs` decides. A wake-up only makes the wait check again:
    // a commit thread can wake it late, from a check that it made before
    // this wait started, and the condition variable can wake it spuriously.
    TestSuite::Timer timer(timeout_sec * 1000);
    while (true) {
        // Reset before the check, so that a callback after the check
        // wakes the wait below.
        ea_wait_for_commit.reset();
        commit_done = false;
        if (check_pkgs()) {
            return 0;
        }
        if (timer.timeout()) {
            return -1;
        }
        // Bounded, so that a wake-up lost in a race costs at most this.
        ea_wait_for_commit.wait_ms(100);
    }
}

static cb_func::ReturnCode ATTR_UNUSED cb_default(
    cb_func::Type type, cb_func::Param* param)
{
    if (type == cb_func::Type::StateMachineExecution) {
        if (check_pkgs()) {
            // Multiple commit threads may enter here at the same time,
            // but only one thread should invoke the EA.
            bool exp = false;
            if (commit_done.compare_exchange_strong(exp, true)) {
                ea_wait_for_commit.invoke();
            }
        }
    } else if (type == cb_func::Type::RemovedFromCluster) {
        if (param) {
            removed_servers.push_back(param->myId);
        }
    }
    return cb_func::ReturnCode::Ok;
}
// ==============


static INT_UNUSED launch_servers(const std::vector<RaftPkg*>& pkgs,
                                 raft_params* custom_params = nullptr,
                                 bool restart = false,
                                 cb_func::func_type callback = cb_default,
                                 std::function<void(RaftPkg*)> init_cb = nullptr)
{
    size_t num_srvs = pkgs.size();
    CHK_GT(num_srvs, 0);

    raft_server::init_options opt(false, true, true);
    opt.raft_callback_ = callback;

    for (size_t ii = 0; ii < num_srvs; ++ii) {
        RaftPkg* ff = pkgs[ii];
        if (restart) {
            ff->restartServer(custom_params, opt);
        } else {
            ff->initServer(custom_params, opt, init_cb);
        }
        ff->fNet->listen(ff->raftServer);
        ff->fTimer->invoke( timer_task_type::election_timer );
    }
    return 0;
}

/// pkgs[0] becomes leader
static INT_UNUSED make_group(const std::vector<RaftPkg*>& pkgs) {
    size_t num_srvs = pkgs.size();
    CHK_GT(num_srvs, 0);

    RaftPkg* leader = pkgs[0];

    for (size_t ii = 1; ii < num_srvs; ++ii) {
        RaftPkg* ff = pkgs[ii];

        // Add to leader.
        leader->raftServer->add_srv( *(ff->getTestMgr()->get_srv_config()) );

        // Join req/resp.
        leader->fNet->execReqResp();
        // Add new server, notify existing peers.
        // After getting response, it will make configuration commit.
        leader->fNet->execReqResp();
        // Notify new commit.
        leader->fNet->execReqResp();
        // Wait for bg commit for configuration change.
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

        // Now heartbeat to new node is enabled.

        // Heartbeat.
        leader->fTimer->invoke( timer_task_type::heartbeat_timer );
        // The new node receives the commit of
        // the new config (membership change), and now be the part of cluster.
        leader->fNet->execReqResp();
        // Wait for bg commit for new node.
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

        // One more heartbeat.
        leader->fTimer->invoke( timer_task_type::heartbeat_timer );
        // New node will clear the catch-up flag.
        leader->fNet->execReqResp();
        // Need one-more req/resp.
        leader->fNet->execReqResp();
        // Wait for bg commit for new node.
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }
    return 0;
}

// Delivers the requests to `ep` and handles the responses until both queues
// are empty. Returns the number of steps, or -1 if `max_steps` is reached.
static INT_UNUSED drain_peer(RaftPkg& leader,
                             const std::string& ep,
                             size_t max_steps) {
    for (size_t steps = 0; steps < max_steps; ++steps) {
        bool delivered = leader.fNet->delieverReqTo(ep);
        bool handled = leader.fNet->handleRespFrom(ep);
        if (!delivered && !handled) return (int)steps;
    }
    return -1;
}

static VOID_UNUSED print_stats(const std::vector<RaftPkg*>& pkgs) {
    for (auto& entry: pkgs) {
        RaftPkg* pkg = entry;
        _msg( "%s\n", pkg->myEndpoint.c_str() );
        for (auto& e2: pkgs) {
            RaftPkg* dst = e2;
            if (dst == pkg) continue;
            _msg("  to %s: %zu reqs %zu resps remaining\n",
                 dst->myEndpoint.c_str(),
                 pkg->fNet->getNumPendingReqs(dst->myEndpoint),
                 pkg->fNet->getNumPendingResps(dst->myEndpoint));
        }
        _msg( "  %zu remaining timer tasks\n",
              pkg->fTimer->getNumPendingTasks() );
    }
}

// Fails every request that is still waiting for a response, so that their
// handlers run while the test is still there to see them.
static VOID_UNUSED fail_pending_requests(const std::vector<RaftPkg*>& pkgs) {
    for (RaftPkg* src: pkgs) {
        for (RaftPkg* dst: pkgs) {
            if (src == dst || !src->fNet->findClient(dst->myEndpoint)) continue;
            src->fNet->makeReqFailAll(dst->myEndpoint);
        }
    }
}

// A buffer that holds `text` and its terminating zero.
static ptr<buffer> ATTR_UNUSED make_test_msg(const std::string& text) {
    ptr<buffer> msg = buffer::alloc(text.size() + 1);
    msg->put(text);
    return msg;
}

// Appends `text` on `leader`, as a test message.
static ptr< cmd_result< ptr<buffer> > > ATTR_UNUSED
    append_test_msg(RaftPkg& leader, const std::string& text = "test")
{
    return leader.raftServer->append_entries( { make_test_msg(text) } );
}

// === Requests built and delivered by hand ===
//
// A test uses these to deliver a request that a server would not send by
// itself: one of an old term, from another server, or with a payload that
// cannot be parsed.

// A join request from `src` in `term`, carrying `src`'s configuration.
static ptr<req_msg> ATTR_UNUSED make_join_req(RaftPkg& src, RaftPkg& dst, ulong term)
{
    ptr<req_msg> req = cs_new<req_msg>(
        term,
        msg_type::join_cluster_request,
        src.myId,
        dst.myId,
        0,
        src.raftServer->get_last_log_idx(),
        src.raftServer->get_committed_log_idx());
    req->log_entries().push_back(
        cs_new<log_entry>(term,
                          src.raftServer->get_config()->serialize(),
                          log_val_type::conf));
    return req;
}

// A vote request from `src` in `term`, at the log position of `dst`.
static ptr<req_msg> ATTR_UNUSED make_vote_req(RaftPkg& src, RaftPkg& dst, ulong term)
{
    ulong last_idx = dst.raftServer->get_last_log_idx();
    ulong last_term = dst.raftServer->get_last_log_term();
    // A log store compacted up to its last entry has only a dummy entry.
    ptr<snapshot> snp = dst.sm->last_snapshot();
    if (snp && snp->get_last_log_idx() == last_idx) {
        last_term = snp->get_last_log_term();
    }
    return cs_new<req_msg>(term,
                           msg_type::request_vote_request,
                           src.myId,
                           dst.myId,
                           last_term,
                           last_idx,
                           dst.raftServer->get_committed_log_idx());
}

// A custom notification from `src` in `term`, built as the leader builds it.
// `with_last_log_term`: carry the term of `src`'s last log entry, as the
// leadership takeover, the leadership request and the backpressure
// notification do. No handler reads it.
static ptr<req_msg> ATTR_UNUSED make_notification_req(
        RaftPkg& src,
        RaftPkg& dst,
        ulong term,
        custom_notification_msg::type type,
        ptr<buffer> ctx = nullptr,
        bool with_last_log_term = false)
{
    ptr<req_msg> req = cs_new<req_msg>(
        term,
        msg_type::custom_notification_request,
        src.myId,
        dst.myId,
        with_last_log_term ? src.raftServer->get_last_log_term() : 0,
        src.raftServer->get_last_log_idx(),
        src.raftServer->get_committed_log_idx());
    ptr<custom_notification_msg> msg = cs_new<custom_notification_msg>(type);
    msg->ctx_ = ctx;
    req->log_entries().push_back(
        cs_new<log_entry>(0, msg->serialize(), log_val_type::custom));
    return req;
}

// Delivers `req` from `src` to `dst` the way a delayed packet arrives, and
// handles the response. `accepted`, if given, gets the response's flag.
static int ATTR_UNUSED deliver_by_hand(RaftPkg& src,
                                       RaftPkg& dst,
                                       ptr<req_msg> req,
                                       bool* accepted = nullptr)
{
    bool responded = false;
    rpc_handler handler = [&](ptr<resp_msg>& resp, ptr<rpc_exception>&) {
        responded = resp != nullptr;
        if (accepted) *accepted = resp && resp->get_accepted();
    };
    ptr<FakeClient> client = src.fNet->findClient(dst.myEndpoint);
    CHK_NONNULL( client.get() );
    CHK_EQ( 0, src.fNet->getNumPendingReqs(dst.myEndpoint) );
    client->send(req, handler);
    CHK_TRUE( src.fNet->delieverReqTo(dst.myEndpoint) );
    CHK_TRUE( src.fNet->handleRespFrom(dst.myEndpoint) );
    CHK_TRUE( responded );
    return 0;
}

// The same, for a `req` whose payload `dst` cannot parse: the delivery
// throws, and the request stays queued.
static int ATTR_UNUSED deliver_by_hand_parse_fails(RaftPkg& src,
                                                   RaftPkg& dst,
                                                   ptr<req_msg> req)
{
    bool responded = false;
    rpc_handler handler = [&](ptr<resp_msg>& resp, ptr<rpc_exception>&) {
        responded = resp != nullptr;
    };
    ptr<FakeClient> client = src.fNet->findClient(dst.myEndpoint);
    CHK_NONNULL( client.get() );
    CHK_EQ( 0, src.fNet->getNumPendingReqs(dst.myEndpoint) );
    client->send(req, handler);
    bool thrown = false;
    try {
        src.fNet->delieverReqTo(dst.myEndpoint);
    } catch (const std::overflow_error&) {
        thrown = true;
    }
    CHK_TRUE( thrown );
    // A request whose processing threw stays queued.
    CHK_TRUE( src.fNet->makeReqFail(dst.myEndpoint) );
    CHK_FALSE( responded );
    return 0;
}

// Returns a copy of `buf` without its last byte.
static ptr<buffer> ATTR_UNUSED drop_last_byte(ptr<buffer> buf) {
    ptr<buffer> shorter = buffer::alloc(buf->size() - 1);
    memcpy(shorter->data_begin(), buf->data_begin(), buf->size() - 1);
    return shorter;
}

// The servers of a test, with the setup and the teardown that each test
// repeated: it removes the old log files and creates the network and the
// packages, with the given IDs (1 to N by default) and endpoints "S<id>". Its
// destructor prints the stats of the servers that were launched, fails their
// pending requests, shuts them down and destroys the network, in that order.
//
// A test that restarts a server needs no teardown of its own: the destructor
// shuts down the current `raftServer` of each package.
class FakeCluster {
public:
    // Servers with the IDs 1 to `num_servers`.
    explicit FakeCluster(size_t num_servers)
        : f_base(make_base())
    {
        for (size_t ii = 1; ii <= num_servers; ++ii) {
            add(static_cast<int>(ii));
        }
    }

    // Servers with the given IDs, in that order.
    explicit FakeCluster(std::initializer_list<int> srv_ids)
        : f_base(make_base())
    {
        for (int srv_id: srv_ids) add(srv_id);
    }

    ~FakeCluster() { shutdown(); }

    FakeCluster(const FakeCluster&) = delete;
    FakeCluster& operator=(const FakeCluster&) = delete;

    // One more server, for a test that creates it later. The teardown covers
    // it too.
    RaftPkg& add(int srv_id) {
        servers_.push_back( cs_new<RaftPkg>( f_base,
                                             srv_id,
                                             "S" + std::to_string(srv_id) ) );
        pkgs.push_back( servers_.back().get() );
        return *servers_.back();
    }

    // The teardown, which the destructor runs. A test whose callbacks use its
    // own locals calls it before those locals go out of scope: a failed
    // request invokes its handler, which can call them.
    void shutdown() {
        if (done_) return;
        done_ = true;

        std::vector<RaftPkg*> launched;
        for (ptr<RaftPkg>& pp: servers_) {
            if (pp->raftServer) launched.push_back(pp.get());
        }
        print_stats(launched);
        fail_pending_requests(launched);
        for (RaftPkg* pp: launched) pp->raftServer->shutdown();
        f_base->destroy();
    }

    // The package of the server `srv_id`.
    RaftPkg& operator[](int srv_id) {
        for (ptr<RaftPkg>& pp: servers_) {
            if (pp->myId == srv_id) return *pp;
        }
        throw std::out_of_range( "no server " + std::to_string(srv_id) +
                                 " in this cluster" );
    }

    ptr<FakeNetworkBase> f_base;

    // Every server, in the order they were created. A test may use a part of
    // it, but the teardown always covers every server.
    std::vector<RaftPkg*> pkgs;

private:
    // The base opens `base.log`, so the old log files go first.
    static ptr<FakeNetworkBase> make_base() {
        reset_log_files();
        return cs_new<FakeNetworkBase>();
    }

    std::vector<ptr<RaftPkg>> servers_;
    bool done_ = false;
};

// What `start_invalid_leader_s3` left behind.
struct invalid_leader_state {
    // The last log index of S3, which has none of the committed entries.
    uint64_t s3_last_idx = 0;
    // The last log index of S1, the deposed leader.
    uint64_t s1_last_idx = 0;
    // The commit index of S2, which S3 would roll back.
    uint64_t s2_commit_idx = 0;
};

// Brings a three-server group into the state that the tests of an invalid
// leader need: S1 commits `num_entries` entries with S2 only, S1 goes
// offline, and S3 wins a new term alone with a quorum of one, as in a force
// recovery. S3's first append to S2 would then roll back committed logs.
//
// `num_rejections` counts S2's `RejectedCommittedLogRollback` callbacks, so
// it must outlive the servers: end such a test with `c.shutdown()`.
// `tune_launch` can change the parameters the servers launch with, and
// `tune_each` the parameters of each server after the group is made.
static int ATTR_UNUSED start_invalid_leader_s3(
        FakeCluster& c,
        size_t num_entries,
        size_t& num_rejections,
        invalid_leader_state& state,
        std::function<void(raft_params&)> tune_launch = nullptr,
        std::function<void(RaftPkg*, raft_params&)> tune_each = nullptr)
{
    RaftPkg& s1 = c[1];
    RaftPkg& s2 = c[2];
    RaftPkg& s3 = c[3];
    const std::vector<RaftPkg*>& pkgs = c.pkgs;

    auto callback = [&num_rejections](cb_func::Type type, cb_func::Param* param) {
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
    if (tune_launch) tune_launch(custom_params);
    CHK_Z( launch_servers( pkgs, &custom_params, false, callback ) );
    CHK_Z( make_group( pkgs ) );

    for (RaftPkg* pp: pkgs) {
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        if (tune_each) tune_each(pp, param);
        pp->raftServer->update_params(param);
    }

    // S1 commits logs with S2 only.
    state.s3_last_idx = s3.raftServer->get_last_log_idx();
    for (size_t ii = 0; ii < num_entries; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        CHK_TRUE( s1.raftServer->append_entries( {msg} )->get_accepted() );
    }
    state.s1_last_idx = s1.raftServer->get_last_log_idx();
    for ( size_t ii = 0;
          ii < 10 && s2.raftServer->get_committed_log_idx() < state.s1_last_idx;
          ++ii ) {
        s1.fNet->execReqResp( s2.myEndpoint );
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );
    }
    s1.fNet->makeReqFailAll( s3.myEndpoint );
    state.s2_commit_idx = s2.raftServer->get_committed_log_idx();
    CHK_EQ( state.s3_last_idx + num_entries, state.s2_commit_idx );
    CHK_EQ( state.s3_last_idx, s3.raftServer->get_last_log_idx() );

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
    return 0;
}


