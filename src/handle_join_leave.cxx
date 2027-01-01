/************************************************************************
Modifications Copyright 2017-2019 eBay Inc.
Author/Developer(s): Jung-Sang Ahn

Original Copyright:
See URL: https://github.com/datatechnology/cornerstone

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

#include "internal_timer.hxx"
#include "raft_server.hxx"

#include "cluster_config.hxx"
#include "event_awaiter.hxx"
#include "peer.hxx"
#include "snapshot_sync_ctx.hxx"
#include "state_machine.hxx"
#include "state_mgr.hxx"
#include "tracer.hxx"

#include <cassert>
#include <sstream>
#include <stdexcept>

namespace nuraft {

ptr<resp_msg> raft_server::handle_add_srv_req(req_msg& req) {
    std::vector< ptr<log_entry> >& entries = req.log_entries();
    ptr<resp_msg> resp = cs_new<resp_msg>
                         ( state_->get_term(),
                           msg_type::add_server_response,
                           id_,
                           leader_ );

    if ( entries.size() != 1 ||
         entries[0]->get_val_type() != log_val_type::cluster_server ) {
        p_db( "bad add server request as we are expecting one log entry "
              "with value type of ClusterServer" );
        resp->set_result_code(cmd_result_code::BAD_REQUEST);
        return resp;
    }

    if (role_ != srv_role::leader || write_paused_) {
        p_er("this is not a leader, cannot handle AddServerRequest");
        resp->set_result_code(cmd_result_code::NOT_LEADER);
        return resp;
    }

    // Before checking duplicate ID, confirm srv_to_leave_ is gone.
    check_srv_to_leave_timeout();
    ptr<srv_config> srv_conf = srv_config::deserialize( entries[0]->get_buf() );

    ptr<raft_params> params = ctx_->get_params();
    if (params->use_new_joiner_type_) {
        srv_conf->set_new_joiner(true);
    }

    if ( peers_.find( srv_conf->get_id() ) != peers_.end() ||
         id_ == srv_conf->get_id() ) {
        p_wn( "the server to be added has a duplicated "
              "id with existing server %d",
              srv_conf->get_id() );
        resp->set_result_code(cmd_result_code::SERVER_ALREADY_EXISTS);
        return resp;
    }

    cmd_result_code admission = admit_membership_change();
    if (admission != cmd_result_code::OK) {
        resp->set_result_code(admission);
        return resp;
    }

    ulong join_seq = join_.start(std::move(srv_conf));
    timer_task<int32>::executor exec =
        (timer_task<int32>::executor)
        std::bind( &raft_server::handle_join_hb_timeout,
                   this,
                   join_seq,
                   std::placeholders::_1 );
    srv_to_join_ = cs_new< peer,
                           ptr<srv_config>&,
                           context&,
                           timer_task<int32>::executor&,
                           ptr<logger>& >
                         ( join_.conf_, *ctx_, exec, l_ );
    enable_hb_for_peer(*srv_to_join_);
    invite_srv_to_join_cluster();
    resp->accept(log_store_->next_slot());
    return resp;
}

// One change of the voting set at a time: a change is admitted only when
// no config change is uncommitted, no server is leaving and no server is joining.
cmd_result_code raft_server::admit_membership_change() {
    cmd_result_code rc = check_membership_change();
    if (rc != cmd_result_code::SERVER_IS_JOINING || !is_join_stalled()) {
        return rc;
    }

    // The `ServerJoinFailed` callback runs user code, so the checks run
    // again after it. A join that the callback starts is not abandoned.
    end_join();
    return check_membership_change();
}

cmd_result_code raft_server::check_membership_change() {
    if (role_ != srv_role::leader || write_paused_) {
        p_wn("this is not a leader, cannot change the membership");
        return cmd_result_code::NOT_LEADER;
    }

    if (config_changing_) {
        // the previous config has not committed yet
        p_wn("previous config has not committed yet");
        return cmd_result_code::CONFIG_CHANGING;
    }

    check_srv_to_leave_timeout();
    if (is_leave_pending()) {
        p_wn("a server has not left yet");
        return cmd_result_code::SERVER_IS_LEAVING;
    }

    if (!srv_to_join_) return cmd_result_code::OK;

    p_wn("previous adding server (%d) is in progress, "
         "last advance: %" PRIu64 " ms ago",
         srv_to_join_->get_id(),
         join_.progress_timer_.get_us() / 1000);
    return cmd_result_code::SERVER_IS_JOINING;
}

bool raft_server::record_join_progress(ulong start_idx) {
    bool advanced = false;
    if (start_idx > join_.log_idx_) {
        join_.log_idx_ = start_idx;
        // A later snapshot transfer is counted from scratch.
        join_.snp_.reset();
        advanced = true;
    }

    ptr<snapshot_sync_ctx> sync_ctx = srv_to_join_->get_snapshot_sync_ctx();
    if (!sync_ctx) return advanced;
    return join_.snp_.record(sync_ctx) || advanced;
}

void raft_server::join_snapshot_attempts::reset() {
    ctx_.reset();
    offset_ = 0;
    acked_.clear();
    acked_num_ = 0;
    best_ = 0;
    past_best_ = false;
    failed_ = 0;
}

bool raft_server::join_snapshot_attempts::record
     ( const ptr<snapshot_sync_ctx>& sync_ctx )
{
    // A new transfer starts at offset 0.
    if (ctx_.lock() != sync_ctx) {
        ctx_ = sync_ctx;
        start(0);
    }

    ulong offset = sync_ctx->get_offset();
    if (offset == offset_) return false;
    ulong prev_offset = offset_;
    offset_ = offset;

    // An offset that this attempt already acknowledged starts a new attempt.
    // Raw snapshot offsets grow within an attempt, object IDs need not.
    bool acked_before =
        ( sync_ctx->get_snapshot()->get_type() == snapshot::raw_binary )
        ? offset < prev_offset
        : !acked_.insert(offset).second;
    if (acked_before) {
        start(offset);
        return false;
    }

    if (++acked_num_ > best_) {
        best_ = acked_num_;
        past_best_ = true;
    }
    return true;
}

// An attempt that acknowledged no object, such as one that a restart at
// offset 0 started before its new context, is not counted.
void raft_server::join_snapshot_attempts::start(ulong offset) {
    if (acked_num_ > 0 && !past_best_) {
        ++failed_;
    }
    acked_.clear();
    acked_.insert(offset);
    acked_num_ = 0;
    offset_ = offset;
    past_best_ = false;
}

bool raft_server::is_join_stalled() {
    int32 attempt_limit = raft_limits_.join_snapshot_attempt_limit_;
    if (join_.snp_.failed() > attempt_limit) {
        p_wn("snapshot transfer to adding server (%d) started over %d times "
             "without getting past %" PRIu64 " objects, abandon the join",
             srv_to_join_->get_id(), join_.snp_.failed(),
             join_.snp_.best());
        return true;
    }

    ulong stalled_ms = join_.progress_timer_.get_us() / 1000;
    ulong sync_timeout = get_join_sync_timeout();
    if (stalled_ms <= sync_timeout) return false;
    p_wn("adding server (%d) has not advanced for %" PRIu64 " ms, "
         "sync timeout %" PRIu64 " ms, abandon the join",
         srv_to_join_->get_id(), stalled_ms, sync_timeout);
    return true;
}

ulong raft_server::get_join_sync_timeout() {
    // The new server needs a snapshot while the largest log index that it
    // reported is below the log start.
    if ( join_.log_idx_ &&
         join_.log_idx_ < log_store_->start_index() ) {
        return (ulong)get_snapshot_sync_ctx_timeout();
    }
    return (ulong)raft_limits_.response_limit_ *
           ctx_->get_params()->heart_beat_interval_;
}

// Nothing advances the join while its request is in flight, so the read of
// an invitation or a log sync response fails when the join would stall.
void raft_server::send_to_srv_to_join(ptr<req_msg>& req) {
    uint64_t timeout_ms = 0;
    if (req->get_type() != msg_type::install_snapshot_request) {
        ulong stalled_ms = join_.progress_timer_.get_us() / 1000;
        ulong sync_timeout = get_join_sync_timeout();
        timeout_ms = (sync_timeout > stalled_ms) ? sync_timeout - stalled_ms : 1;
    }
    srv_to_join_->send_req(srv_to_join_, req, ex_resp_handler_, false, timeout_ms);
}

bool raft_server::reconnect_srv_to_join() {
    ptr<srv_config> s_config =
        srv_config::deserialize( *srv_to_join_->get_config().serialize() );
    return srv_to_join_->recreate_rpc(s_config, *ctx_, true);
}

void raft_server::end_join() {
    int32 joiner_id = srv_to_join_->get_id();
    reset_srv_to_join();

    cb_func::Param param(id_, leader_, joiner_id);
    invoke_callback(cb_func::ServerJoinFailed, &param);
}

// A leave request is in flight, or the removed server has not received
// the config that removes it yet.
bool raft_server::is_leave_pending() const {
    if (srv_to_leave_) return true;
    for (auto& entry: peers_) {
        if (entry.second->is_leave_flag_set()) return true;
    }
    return false;
}

void raft_server::invite_srv_to_join_cluster() {
    ptr<req_msg> req = cs_new<req_msg>
                       ( state_->get_term(),
                         msg_type::join_cluster_request,
                         id_,
                         srv_to_join_->get_id(),
                         0L,
                         log_store_->next_slot() - 1,
                         quick_commit_index_.load() );

    ptr<cluster_config> c_conf = get_config();
    req->log_entries().push_back
        ( cs_new<log_entry>
          ( state_->get_term(), c_conf->serialize(), log_val_type::conf ) );
    send_to_srv_to_join(req);
    p_in("sent join request to peer %d, %s",
         srv_to_join_->get_id(),
         srv_to_join_->get_endpoint().c_str());
}

ptr<resp_msg> raft_server::handle_join_cluster_req(req_msg& req) {
    std::vector<ptr<log_entry>>& entries = req.log_entries();
    ptr<resp_msg> resp = cs_new<resp_msg>
                         ( state_->get_term(),
                           msg_type::join_cluster_response,
                           id_,
                           req.get_src() );
    if ( entries.size() != 1 ||
         entries[0]->get_val_type() != log_val_type::conf ) {
        p_in("receive an invalid JoinClusterRequest as the log entry value "
             "doesn't meet the requirements");
        return resp;
    }

    if (is_from_stale_term(req, "join cluster request")) {
        return resp;
    }

    // The append check would deny the config that adds this server.
    if (is_from_rejected_leader(req)) {
        return resp;
    }

    if (is_established_member()) {
        p_wn("refuse join request from %d: this server is a member of a cluster",
             req.get_src());
        return resp;
    }

    ptr<cluster_config> c_config = cluster_config::deserialize(entries[0]->get_buf());

    if (!yield_own_join(req)) {
        return resp;
    }

    // MONSTOR-8244:
    //   Adding server may be called multiple times while previous process is
    //   in progress. It should gracefully handle the new request and should
    //   not ruin the current request.
    if (state_->is_catching_up()) {
        p_wn("this server is already in log syncing mode, but let's do it again: "
             "sm idx %" PRIu64 ", quick commit idx %" PRIu64,
             sm_commit_index_.load(),
             quick_commit_index_.load());
    }

    p_in("got join cluster req from leader %d", req.get_src());
    state_->set_catching_up(true);
    // Accepting a join supersedes the pending self-removal. Without this
    // reset, the next election timeout can abandon the new peer epoch again.
    steps_to_down_ = 0;
    // As in `become_follower`: only a leader that an operator asked keeps
    // the slow member backpressure on, so every server reports its own copy
    // truthfully.
    if (ctx_->get_params()->slow_member_backpressure_enabled_) {
        p_in("slow member backpressure was on: switching it off, as this "
             "server is no longer the leader");
        switch_slow_member_backpressure(false);
    }
    {   // As in `become_follower`: a client request must not take a slot
        // after this server stops being the leader, and the results of the
        // requests of that leadership are cancelled. A commit answers them
        // only while this server is the leader, and a log sync of this join
        // replaces the uncommitted entries they wait for.
        std::lock_guard<std::recursive_mutex> ll(cli_lock_);
        role_ = srv_role::follower;
        drop_all_pending_commit_elems();
    }
    // A graceful handover of the ending leadership is over. `handle_hb_timeout`
    // resigns on `write_paused_` without checking the role.
    write_paused_ = false;
    next_leader_candidate_ = -1;
    index_at_becoming_leader_ = 0;
    leader_ = req.get_src();

    // As in `update_term`, the vote is cleared only together with a new term,
    // so a join from the leader of my current term keeps the vote I cast in it.
    if (req.get_term() != state_->get_term()) {
        state_->set_voted_for(-1);
    }
    state_->set_term(req.get_term());
    drop_unfinished_snapshot_transfer();
    ctx_->state_mgr_->save_state(*state_);

    cb_func::Param follower_param(id_, leader_);
    uint64_t my_term = state_->get_term();
    follower_param.ctx = &my_term;
    (void) ctx_->cb_func_.call(cb_func::BecomeFollower, &follower_param);

    // WARNING: We should make cluster config durable here. Otherwise, if
    //          this server gets restarted before receiving the first
    //          committed config (the first config that includes this server),
    //          this server will remove itself immediately by replaying
    //          previous config which does not include this server.
    ctx_->state_mgr_->save_config(*c_config);

    // A join starts a new membership epoch. Discard every pending membership
    // change from the previous leadership epoch before reconfiguring.
    // `reset_srv_to_leave` shuts down its retained peer, so the replacement
    // pass below creates a new peer object if the incoming configuration
    // still contains it.
    reset_srv_to_leave();
    config_changing_ = false;
    uncommitted_config_.reset();
    reconfigure(c_config);
    // The join request comes from the leader.
    hb_alive_ = true;

    replace_peers_for_join(*c_config);

    resp->accept( quick_commit_index_.load() + 1 );
    return resp;
}

// Two single-node clusters can add each other at the same time: both set
// `srv_to_join_` and send a join request. When one gets the request of the
// other, the higher term wins, then the lower ID (a join from a lower term
// was refused before). `false` if this server keeps adding the other server
// and refuses `req`.
bool raft_server::yield_own_join(req_msg& req) {
    if (!srv_to_join_) return true;

    if (req.get_term() > state_->get_term() || id_ > req.get_src()) {
        p_wn("Race condition detected: I (id %d, term %" PRIu64 ") am "
             "adding server %d, but detected incoming join request from "
             "%d with term %" PRIu64 ". "
             "Yielding (cancelling my operation) to join them.",
             id_, state_->get_term(), srv_to_join_->get_id(),
             req.get_src(), req.get_term());

        // Cancel my attempt to add them, so I can become their follower.
        reset_srv_to_join();
        return true;
    }

    p_wn("Race condition detected: I (id %d) am adding server %d, "
         "and detected incoming join request from higher ID %d "
         "with my term. Rejecting them so they can yield and join me.",
         id_, srv_to_join_->get_id(), req.get_src());

    // Reject their request. They yield when my join request reaches them.
    return false;
}

// `true` if this server serves a cluster with other servers, so that no leader
// has a reason to invite it. A server in the middle of a join is not one yet:
// its leader may send the join again. Neither is a server that waits for a
// leader without an election timer, or that has no log.
bool raft_server::is_established_member() {
    if (state_->is_catching_up() || !state_->is_election_timer_allowed()) {
        return false;
    }
    if (log_store_->next_slot() <= 1) return false;
    ptr<cluster_config> conf = get_config();
    return conf->get_servers().size() > 1 && conf->get_server(id_);
}

// Replaces every retained peer at the membership boundary of a join. In
// addition to RPC state, a peer contains leave flags, replication cursors,
// snapshot state, and heartbeat counters that must not cross into the new
// epoch. Old callbacks remain attached to detached, abandoned objects.
void raft_server::replace_peers_for_join(const cluster_config& c_config) {
    for (auto it = peers_.begin(); it != peers_.end(); ++it)
    {
        ptr<peer> pp = it->second;
        ptr<srv_config> s_config = c_config.get_server(pp->get_id());
        if (!s_config)
        {
            throw std::logic_error("retained peer is missing from join configuration");
        }

        clear_snapshot_sync_ctx(*pp);
        pp->shutdown();

        ptr<peer> replacement = new_member_peer(s_config);
        replacement->set_next_log_idx(log_store_->next_slot());
        it->second = replacement;
        p_in("replaced peer %d during join", pp->get_id());
    }
}

// `handle_ext_resp` passes only a reply from `srv_to_join_`.
void raft_server::handle_join_cluster_resp(resp_msg& resp) {
    if (!srv_to_join_) return;
    if (resp.get_accepted()) {
        p_in("new server (%d) confirms it will join, "
             "start syncing logs to it", srv_to_join_->get_id());
        sync_log_to_new_srv(resp.get_next_idx());
    } else {
        p_wn("new server (%d) cannot accept the invitation, give up",
             srv_to_join_->get_id());
        end_join();
    }
}

// `true` if the new server is close enough to the commit index to become a
// member: see `raft_params::log_sync_stop_gap_`.
static bool is_log_sync_done(const raft_params& params, ulong gap) {
    if (gap == 0 || params.use_new_joiner_type_) return true;
    if (params.log_sync_stop_gap_ == 0) return true;
    return params.log_sync_stop_gap_ > 0 &&
           gap < static_cast<ulong>(params.log_sync_stop_gap_);
}

void raft_server::sync_log_to_new_srv(ulong start_idx) {
    p_db("[SYNC LOG] peer %d start idx %" PRIu64 ", my log start idx %" PRIu64,
         srv_to_join_->get_id(), start_idx, log_store_->start_index());

    if (record_join_progress(start_idx)) {
        join_.progress_timer_.reset();
    }
    if (is_join_stalled()) {
        end_join();
        return;
    }
    // only sync committed logs
    ulong gap = ( quick_commit_index_ > start_idx )
                ? ( quick_commit_index_ - start_idx )
                : 0;
    ptr<raft_params> params = ctx_->get_params();
    if (is_log_sync_done(*params, gap)) {
        p_in( "[SYNC LOG] LogSync is done for server %d "
              "with log gap %" PRIu64 " (%" PRIu64 " - %" PRIu64 ", limit %d), "
              "now put the server into cluster",
              srv_to_join_->get_id(),
              gap, quick_commit_index_.load(), start_idx,
              params->log_sync_stop_gap_ );

        ptr<cluster_config> new_conf = clone_latest_config();
        new_conf->get_servers().push_back(join_.conf_);

        // Stops the heartbeat task of the join.
        srv_to_join_->enable_hb(false);
        store_config_entry(new_conf);
        request_append_entries();
        return;
    }

    ptr<req_msg> req;

    // Modified by Jung-Sang Ahn, 12/22, 2017.
    // When snapshot transmission is still in progress, start_idx can be 0.
    // We should tolerate this.
    if (/* start_idx > 0 && */ start_idx < log_store_->start_index()) {
        join_.snp_retry_required_ = false;
        bool succeeded_out = false;
        req = create_sync_snapshot_req( srv_to_join_,
                                        start_idx,
                                        state_->get_term(),
                                        quick_commit_index_,
                                        succeeded_out );
        if (!succeeded_out) {
            // The heartbeat task of the join retries the read.
            join_.snp_retry_required_ = true;
            return;
        }

    } else {
        ulong batch_size = params->log_sync_batch_size_ > 0
                           ? static_cast<ulong>(params->log_sync_batch_size_)
                           : 1;
        int32 size_to_sync = std::min(gap, batch_size);
        ptr<buffer> log_pack = log_store_->pack(start_idx, size_to_sync);
        p_db( "size to sync: %d, log_pack size %zu\n",
              size_to_sync, log_pack->size() );
        req = cs_new<req_msg>( state_->get_term(),
                               msg_type::sync_log_request,
                               id_,
                               srv_to_join_->get_id(),
                               0L,
                               start_idx - 1,
                               quick_commit_index_.load() );
        req->log_entries().push_back
            ( cs_new<log_entry>
              ( state_->get_term(), log_pack, log_val_type::log_pack) );
    }

    if (req) {
        // Dispatch on what was built, not on the IO mode: only the snapshot branch
        // defers to the IO thread, and nothing enqueues a log pack with
        // `snapshot_io_mgr`, so keying this on the mode dropped the log-pack request.
        send_to_srv_to_join(req);
    } else if (params->use_bg_thread_for_snapshot_io_) {
        // `create_sync_snapshot_req` queued the read; the IO thread sends it.
        snapshot_io_mgr::instance().invoke();
    }
}

ptr<resp_msg> raft_server::handle_log_sync_req(req_msg& req) {
    std::vector<ptr<log_entry>>& entries = req.log_entries();
    ptr<resp_msg> resp
        ( cs_new<resp_msg>
          ( state_->get_term(), msg_type::sync_log_response, id_,
            req.get_src(), log_store_->next_slot() ) );

    p_db("entries size %d, type %d, catching_up %s\n",
         (int)entries.size(), (int)entries[0]->get_val_type(),
         state_->is_catching_up() ? "true" : "false");
    if ( entries.size() != 1 ||
         entries[0]->get_val_type() != log_val_type::log_pack ) {
        p_wn("receive an invalid LogSyncRequest as the log entry value "
             "doesn't meet the requirements: entries size %zu",
             entries.size() );
        return resp;
    }

    if (is_from_stale_term(req, "log sync request")) {
        return resp;
    }

    if (!state_->is_catching_up()) {
        p_wn("This server is ready for cluster, ignore the request, "
             "my next log idx %" PRIu64 "", resp->get_next_idx());
        return resp;
    }

    ulong first_idx = req.get_last_log_idx() + 1;
    if (first_idx != quick_commit_index_ + 1) {
        // Apply a pack only from the commit index + 1: an earlier start is a resent or
        // late copy, and a later one would commit the entries below its start.
        if (first_idx <= quick_commit_index_) {
            p_in("ignore a log sync pack starting at %" PRIu64
                 ", commit idx %" PRIu64,
                 first_idx, quick_commit_index_.load());
        } else {
            p_wn("ignore a log sync pack starting at %" PRIu64
                 " past commit idx %" PRIu64 " + 1, from an older leader "
                 "or sent before this server restarted",
                 first_idx, quick_commit_index_.load());
        }
        resp->accept(quick_commit_index_ + 1);
        return resp;
    }

    // The pack replaces or removes every pre-committed entry from its
    // start, so roll those back first, from the last one down.
    rollback_log_range(first_idx, log_store_->next_slot() - 1);

    log_store_->apply_pack(first_idx, entries[0]->get_buf());
    ulong last_idx = log_store_->next_slot() - 1;
    p_db("last log %" PRIu64, last_idx);
    for (ulong idx = first_idx; idx <= last_idx; ++idx) {
        ptr<log_entry> entry = log_store_->entry_at(idx);
        if (entry->get_val_type() != log_val_type::app_log) continue;
        ptr<buffer> buf = entry->get_buf_ptr();
        buf->pos(0);
        state_machine_->pre_commit_ext
            ( state_machine::ext_op_params( idx, buf, entry ) );
    }
    precommit_index_ = last_idx;
    commit(last_idx);
    resp->accept(log_store_->next_slot());
    return resp;
}

// `handle_ext_resp` passes only a reply from `srv_to_join_`.
void raft_server::handle_log_sync_resp(resp_msg& resp) {
    if (!srv_to_join_) return;
    p_db("srv_to_join: %d\n", srv_to_join_->get_id());
    // A refusal carries the joiner's own log end, not what it received.
    if (!resp.get_accepted()) {
        p_wn("new server (%d) refused the log sync, next log idx %" PRIu64
             ", give up",
             srv_to_join_->get_id(), resp.get_next_idx());
        end_join();
        return;
    }
    // we are reusing heartbeat interval value to indicate when to stop retry
    srv_to_join_->resume_hb_speed();
    srv_to_join_->set_next_log_idx(resp.get_next_idx());
    srv_to_join_->set_matched_idx(resp.get_next_idx() - 1);
    sync_log_to_new_srv(resp.get_next_idx());
}

ptr<resp_msg> raft_server::handle_rm_srv_req(req_msg& req) {
    std::vector<ptr<log_entry>>& entries = req.log_entries();
    ptr<resp_msg> resp = cs_new<resp_msg>
                         ( state_->get_term(),
                           msg_type::remove_server_response,
                           id_,
                           leader_ );

    if (entries.size() != 1 || entries[0]->get_buf().size() != sz_int) {
        p_wn("bad remove server request as we are expecting "
             "one log entry with value type of int");
        resp->set_result_code(cmd_result_code::BAD_REQUEST);
        return resp;
    }

    cmd_result_code admission = admit_membership_change();
    if (admission != cmd_result_code::OK) {
        resp->set_result_code(admission);
        return resp;
    }

    int32 srv_id = entries[0]->get_buf().get_int();
    if (srv_id == id_) {
        p_wn("cannot request to remove leader");
        resp->set_result_code(cmd_result_code::CANNOT_REMOVE_LEADER);
        return resp;
    }

    peer_itor pit = peers_.find(srv_id);
    if (pit == peers_.end()) {
        p_wn("server %d does not exist", srv_id);
        resp->set_result_code(cmd_result_code::SERVER_NOT_FOUND);
        return resp;
    }

    ptr<peer> p = pit->second;
    ptr<req_msg> leave_req( cs_new<req_msg>
                            ( state_->get_term(),
                              msg_type::leave_cluster_request,
                              id_, srv_id, 0,
                              log_store_->next_slot() - 1,
                              quick_commit_index_.load() ) );
    // No leave is pending (`admit_membership_change`), so the heartbeat
    // counters of `p` are 0: they count only while its leave flag is set,
    // and `become_follower` resets them with the flag.
    p->set_leave_flag();

    if (p->make_busy()) {
        p->send_req(p, leave_req, ex_resp_handler_);
        p_in("sent leave request to peer %d", p->get_id());
    } else {
        p->set_rsv_msg(leave_req, ex_resp_handler_);
        p_in("peer %d is currently busy, keep the message", p->get_id());
    }

    resp->accept(log_store_->next_slot());
    return resp;
}

ptr<resp_msg> raft_server::handle_leave_cluster_req(req_msg& req) {
    ptr<resp_msg> resp
        ( cs_new<resp_msg>( state_->get_term(),
                            msg_type::leave_cluster_response,
                            id_,
                            req.get_src() ) );
    if (is_from_stale_term(req, "leave cluster request")) {
        return resp;
    }

    // A leader that tried to roll back committed logs cannot remove this server.
    if (is_from_rejected_leader(req)) {
        return resp;
    }

    if (!config_changing_) {
        p_db("leave cluster, set steps to down to 2");
        // NOTE: We don't call `RemovedFromCluster` callback here,
        //       as cluster config still contains this server.
        //       The callback will be called by either `reconfigure()` (normal path)
        //       or `handle_prevote_resp()` (otherwise).
        //
        //       If this leave cluster message cannot reach quorum,
        //       the new leader's config log (containing this server) will clear
        //       `steps_to_down_` to 0.
        steps_to_down_ = 2;
        accepted_leave_term_ = req.get_term();
        resp->accept(log_store_->next_slot());
    }

    return resp;
}

void raft_server::handle_leave_cluster_resp(resp_msg& resp) {
    // `become_follower` clears the leave flag, so only the leadership
    // that sent the leave request acts on its result.
    peer_itor pit = peers_.find(resp.get_src());
    if (pit == peers_.end() || !pit->second->is_leave_flag_set()) {
        p_wn("no leave request of this leadership to server %d, "
             "ignore its leave response", resp.get_src());
        return;
    }

    if (!resp.get_accepted()) {
        p_db("peer doesn't accept to stepping down, stop proceeding");
        return;
    }

    p_db("peer accepted to stepping down, removing this server from cluster");
    // An accepted leave response restarts the response window, like an
    // accepted append response.
    pit->second->reset_resp_timer();
    rm_srv_from_cluster(resp.get_src());
}

void raft_server::rm_srv_from_cluster(int32 srv_id) {
    if (srv_to_leave_) {
        p_wn("to-be-removed server %d already exists, "
             "cannot remove server %d for now",
             srv_to_leave_->get_id(), srv_id);
        return;
    }

    ptr<cluster_config> new_conf = clone_latest_config();
    new_conf->get_servers().remove_if(
        [srv_id](const ptr<srv_config>& s) { return s->get_id() == srv_id; } );

    store_config_entry(new_conf);

    p_in( "removed server %d from configuration and "
          "save the configuration to log store at %" PRIu64,
          srv_id,
          new_conf->get_log_idx() );

    auto p_entry = peers_.find(srv_id);
    if (p_entry != peers_.end()) {
        set_srv_to_leave(p_entry->second, new_conf->get_log_idx());
        p_in("set srv_to_leave_, "
             "server %d will be removed from cluster, config %" PRIu64,
             srv_id, srv_to_leave_target_idx_);
    }

    request_append_entries();
}

void raft_server::force_remove_leaving_srv(ptr<peer> p) {
    // Same as in `handle_leave_cluster_resp`.
    if (!p->is_leave_flag_set()) {
        p_wn("no leave request of this leadership to server %d, "
             "do not remove it", p->get_id());
        return;
    }

    p_in( "rpc failed for removing server (%d), "
          "will remove this server directly",
          p->get_id() );

    /**
     * In case of there are only two servers in the cluster,
     * it will be safe to remove the server directly from peers
     * as at most one config change could happen at a time
     *   prove:
     *     assume there could be two config changes at a time
     *     this means there must be a leader after previous leader
     *     offline, which is impossible (no leader could be elected
     *     after one server goes offline in case of only two servers
     *     in a cluster)
     * so the bug
     *   https://groups.google.com/forum/#!topic/raft-dev/t4xj6dJTP6E
     * does not apply to cluster which only has two members
     */
    if (peers_.size() == 1) {
        peer_itor pit = peers_.find(p->get_id());
        if (pit != peers_.end()) {
            remove_peer_from_peers(pit->second);
        } else {
            p_in("peer %d cannot be found, no action for removing",
                 p->get_id());
        }

        reset_srv_to_leave();
    }

    if (srv_to_leave_) {
        // WARNING:
        //   If `srv_to_leave_` is already set, this function is probably
        //   invoked by `handle_hb_timeout`. In such a case, the server
        //   to be removed does not respond while the leader already
        //   generated the log for the configuration change. We should
        //   abandon the peer entry from `peers_`.
        p_wn("srv_to_leave_ is already set to %d, will remove it from "
             "peer list", srv_to_leave_->get_id());
        finish_srv_to_leave();

    } else {
        // Set `srv_to_leave_` and generate a log for configuration change.
        rm_srv_from_cluster(p->get_id());
    }
}

void raft_server::reset_srv_to_join() {
    if (!srv_to_join_) return;
    clear_snapshot_sync_ctx(*srv_to_join_);
    srv_to_join_->shutdown();
    srv_to_join_.reset();
    join_.snp_retry_required_ = false;
}

void raft_server::reset_srv_to_leave() {
    if (!srv_to_leave_) return;
    clear_snapshot_sync_ctx(*srv_to_leave_);
    srv_to_leave_->shutdown();
    srv_to_leave_.reset();
    srv_to_leave_target_idx_ = 0;
    p_in("clearing srv_to_leave_");
}

void raft_server::set_srv_to_leave(const ptr<peer>& pp, ulong config_idx) {
    // The wait for this server to get the config starts now: the response
    // window restarts, and the heartbeat counts run from the commit.
    pp->reset_hb_cnt_since_leave();
    pp->reset_hb_cnt_since_removal();
    pp->reset_resp_timer();
    srv_to_leave_ = pp;
    srv_to_leave_target_idx_ = config_idx;
}

void raft_server::finish_srv_to_leave() {
    remove_peer_from_peers(srv_to_leave_);
    reset_srv_to_leave();
}

} // namespace nuraft;
