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

    conf_to_add_ = std::move(srv_conf);
    timer_task<int32>::executor exec =
        (timer_task<int32>::executor)
        std::bind( &raft_server::handle_join_hb_timeout,
                   this,
                   ++srv_to_join_seq_,
                   std::placeholders::_1 );
    srv_to_join_ = cs_new< peer,
                           ptr<srv_config>&,
                           context&,
                           timer_task<int32>::executor&,
                           ptr<logger>& >
                         ( conf_to_add_, *ctx_, exec, l_ );
    srv_to_join_log_idx_ = 0;
    srv_to_join_snp_ctx_.reset();
    srv_to_join_snp_acked_.clear();
    srv_to_join_snp_acked_num_ = 0;
    srv_to_join_snp_best_ = 0;
    srv_to_join_snp_attempts_ = 0;
    srv_to_join_progress_timer_.reset();
    enable_hb_for_peer(*srv_to_join_);
    invite_srv_to_join_cluster();
    resp->accept(log_store_->next_slot());
    return resp;
}

// One change of the voting set at a time: a change is admitted only when
// no config change is uncommitted, no server is leaving and no server is joining.
cmd_result_code raft_server::admit_membership_change() {
    // The `ServerJoinFailed` callback runs user code, so the checks run
    // again after it. A join that the callback starts is not abandoned.
    bool callback_ran = false;
    while (true) {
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
             srv_to_join_progress_timer_.get_us() / 1000);
        if (callback_ran || !is_join_stalled()) {
            return cmd_result_code::SERVER_IS_JOINING;
        }

        end_join();
        callback_ran = true;
    }
}

bool raft_server::record_join_progress(ulong start_idx) {
    bool advanced = false;
    if (start_idx > srv_to_join_log_idx_) {
        srv_to_join_log_idx_ = start_idx;
        // A later snapshot transfer is counted from scratch.
        srv_to_join_snp_ctx_.reset();
        srv_to_join_snp_acked_.clear();
        srv_to_join_snp_acked_num_ = 0;
        srv_to_join_snp_best_ = 0;
        srv_to_join_snp_attempts_ = 0;
        advanced = true;
    }

    ptr<snapshot_sync_ctx> sync_ctx = srv_to_join_->get_snapshot_sync_ctx();
    if (!sync_ctx) return advanced;

    // A new transfer starts at offset 0.
    if (srv_to_join_snp_ctx_.lock() != sync_ctx) {
        srv_to_join_snp_ctx_ = sync_ctx;
        start_join_snapshot_attempt(0);
    }

    ulong offset = sync_ctx->get_offset();
    if (offset == srv_to_join_snp_offset_) return advanced;
    ulong prev_offset = srv_to_join_snp_offset_;
    srv_to_join_snp_offset_ = offset;

    // An offset that this attempt already acknowledged starts a new attempt.
    // Raw snapshot offsets grow within an attempt, object IDs need not.
    bool acked_before =
        ( sync_ctx->get_snapshot()->get_type() == snapshot::raw_binary )
        ? offset < prev_offset
        : !srv_to_join_snp_acked_.insert(offset).second;
    if (acked_before) {
        start_join_snapshot_attempt(offset);
        return advanced;
    }

    if (++srv_to_join_snp_acked_num_ > srv_to_join_snp_best_) {
        srv_to_join_snp_best_ = srv_to_join_snp_acked_num_;
        srv_to_join_snp_past_best_ = true;
    }
    return true;
}

// An attempt that acknowledged no object, such as one that a restart at
// offset 0 started before its new context, is not counted.
void raft_server::start_join_snapshot_attempt(ulong offset) {
    if (srv_to_join_snp_acked_num_ > 0 && !srv_to_join_snp_past_best_) {
        ++srv_to_join_snp_attempts_;
    }
    srv_to_join_snp_acked_.clear();
    srv_to_join_snp_acked_.insert(offset);
    srv_to_join_snp_acked_num_ = 0;
    srv_to_join_snp_offset_ = offset;
    srv_to_join_snp_past_best_ = false;
}

bool raft_server::is_join_stalled() {
    int32 attempt_limit = raft_limits_.join_snapshot_attempt_limit_;
    if (srv_to_join_snp_attempts_ > attempt_limit) {
        p_wn("snapshot transfer to adding server (%d) started over %d times "
             "without getting past %" PRIu64 " objects, abandon the join",
             srv_to_join_->get_id(), srv_to_join_snp_attempts_,
             srv_to_join_snp_best_);
        return true;
    }

    ulong stalled_ms = srv_to_join_progress_timer_.get_us() / 1000;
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
    if ( srv_to_join_log_idx_ &&
         srv_to_join_log_idx_ < log_store_->start_index() ) {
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
        ulong stalled_ms = srv_to_join_progress_timer_.get_us() / 1000;
        ulong sync_timeout = get_join_sync_timeout();
        timeout_ms = (sync_timeout > stalled_ms) ? sync_timeout - stalled_ms : 1;
    }
    srv_to_join_->send_req(srv_to_join_, req, ex_resp_handler_, false, timeout_ms);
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
    if (req.get_dst() != id_) {
        p_wn("ignore join cluster request from %d to server %d, my id %d",
             req.get_src(), req.get_dst(), id_);
        return resp;
    }

    if ( entries.size() != 1 ||
         entries[0]->get_val_type() != log_val_type::conf ) {
        p_in("receive an invalid JoinClusterRequest as the log entry value "
             "doesn't meet the requirements");
        return resp;
    }

    if (req.get_term() < state_->get_term()) {
        p_wn("ignore join cluster request from %d with stale term %" PRIu64
             ", my term %" PRIu64,
             req.get_src(), req.get_term(), state_->get_term());
        return resp;
    }

    // The append check would deny the config that adds this server.
    if (is_from_rejected_leader(req)) {
        return resp;
    }

    ptr<cluster_config> c_config = cluster_config::deserialize(entries[0]->get_buf());

    // Handle Race Condition: Simultaneous Add Server
    // Problem: Two single-node clusters try to add each other at the same time.
    // Both set srv_to_join_ (busy state) and send JoinRequests.
    // When they receive the request from the other, they must decide who yields.

    if (srv_to_join_) {
        // Symmetry Breaking: the higher term wins, then the lower ID.
        // A join from a lower term was refused above.
        if (req.get_term() > state_->get_term() || id_ > req.get_src()) {
            p_wn("Race condition detected: I (id %d, term %" PRIu64 ") am "
                 "adding server %d, but detected incoming join request from "
                 "%d with term %" PRIu64 ". "
                 "Yielding (cancelling my operation) to join them.",
                 id_, state_->get_term(), srv_to_join_->get_id(),
                 req.get_src(), req.get_term());

            // Cancel my attempt to add them, so I can become their follower.
            reset_srv_to_join();
        } else {
            p_wn("Race condition detected: I (id %d) am adding server %d, "
                 "and detected incoming join request from higher ID %d "
                 "with my term. Rejecting them so they can yield and join me.",
                 id_, srv_to_join_->get_id(), req.get_src());

            // Reject their request. They yield when my join request reaches
            // them.
            return resp;
        }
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
    role_ = srv_role::follower;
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
    if (srv_to_leave_)
    {
        reset_srv_to_leave();
    }
    config_changing_ = false;
    uncommitted_config_.reset();
    reconfigure(c_config);
    // The join request comes from the leader.
    hb_alive_ = true;

    // Replace every retained peer at the membership boundary. In addition to
    // RPC state, a peer contains leave flags, replication cursors, snapshot
    // state, and heartbeat counters that must not cross into the new epoch.
    // Old callbacks remain attached to detached, abandoned objects.
    for (auto it = peers_.begin(); it != peers_.end(); ++it)
    {
        ptr<peer> pp = it->second;
        ptr<srv_config> s_config = c_config->get_server(pp->get_id());
        if (!s_config)
        {
            throw std::logic_error("retained peer is missing from join configuration");
        }

        clear_snapshot_sync_ctx(*pp);
        pp->shutdown();

        timer_task<int32>::executor exec =
            std::bind( &raft_server::handle_hb_timeout,
                       this,
                       std::placeholders::_1 );
        ptr<peer> replacement = cs_new< peer,
                                          ptr<srv_config>&,
                                          context&,
                                          timer_task<int32>::executor&,
                                          ptr<logger>& >
                                        ( s_config, *ctx_, exec, l_ );
        replacement->set_next_log_idx(log_store_->next_slot());
        it->second = replacement;
        p_in("replaced peer %d during join", pp->get_id());
    }

    resp->accept( quick_commit_index_.load() + 1 );
    return resp;
}

void raft_server::handle_join_cluster_resp(resp_msg& resp) {
    if (srv_to_join_ && srv_to_join_ == resp.get_peer()) {
        if (resp.get_accepted()) {
            p_in("new server (%d) confirms it will join, "
                 "start syncing logs to it", srv_to_join_->get_id());
            sync_log_to_new_srv(resp.get_next_idx());
        } else {
            p_wn("new server (%d) cannot accept the invitation, give up",
                 srv_to_join_->get_id());
            end_join();
        }
    } else {
        p_wn("no server to join, drop the message");
    }
}

void raft_server::sync_log_to_new_srv(ulong start_idx) {
    p_db("[SYNC LOG] peer %d start idx %" PRIu64 ", my log start idx %" PRIu64,
         srv_to_join_->get_id(), start_idx, log_store_->start_index());

    if (record_join_progress(start_idx)) {
        srv_to_join_progress_timer_.reset();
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
    if ( ( params->log_sync_stop_gap_ > 0 &&
           gap < (ulong)params->log_sync_stop_gap_ ) ||
         params->log_sync_stop_gap_ == 0 ||
         params->use_new_joiner_type_ ) {
        p_in( "[SYNC LOG] LogSync is done for server %d "
              "with log gap %" PRIu64 " (%" PRIu64 " - %" PRIu64 ", limit %d), "
              "now put the server into cluster",
              srv_to_join_->get_id(),
              gap, quick_commit_index_.load(), start_idx,
              params->log_sync_stop_gap_ );

        ptr<cluster_config> cur_conf = get_config();

        // WARNING:
        //   If there is any uncommitted changed config,
        //   new config should be generated on top of it.
        if (uncommitted_config_) {
            p_in("uncommitted config exists at log %" PRIu64 ", prev log %" PRIu64,
                 uncommitted_config_->get_log_idx(),
                 uncommitted_config_->get_prev_log_idx());
            cur_conf = uncommitted_config_;
        }

        ptr<cluster_config> new_conf = cs_new<cluster_config>
                                       ( cur_conf->get_log_idx() );
        new_conf->get_servers().insert( new_conf->get_servers().end(),
                                        cur_conf->get_servers().begin(),
                                        cur_conf->get_servers().end() );
        new_conf->get_servers().push_back(conf_to_add_);
        new_conf->set_user_ctx( cur_conf->get_user_ctx() );
        new_conf->set_async_replication
                  ( cur_conf->is_async_replication() );

        // Stops the heartbeat task of the join.
        srv_to_join_->enable_hb(false);
        store_config_entry(new_conf);
        config_changing_ = true;
        uncommitted_config_ = new_conf;
        request_append_entries();
        return;
    }

    ptr<req_msg> req;

    // Modified by Jung-Sang Ahn, 12/22, 2017.
    // When snapshot transmission is still in progress, start_idx can be 0.
    // We should tolerate this.
    if (/* start_idx > 0 && */ start_idx < log_store_->start_index()) {
        srv_to_join_snp_retry_required_ = false;
        bool succeeded_out = false;
        req = create_sync_snapshot_req( srv_to_join_,
                                        start_idx,
                                        state_->get_term(),
                                        quick_commit_index_,
                                        succeeded_out );
        if (!succeeded_out) {
            // The heartbeat task of the join retries the read.
            srv_to_join_snp_retry_required_ = true;
            return;
        }

    } else {
        int32 size_to_sync = std::min(gap, (ulong)params->log_sync_batch_size_);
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

    if (req.get_term() < state_->get_term()) {
        p_wn("ignore log sync request from %d with stale term %" PRIu64
             ", my term %" PRIu64,
             req.get_src(), req.get_term(), state_->get_term());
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
    ulong rollback_to = log_store_->next_slot() - 1;
    for (ulong idx = rollback_to; idx >= first_idx; --idx) {
        ptr<log_entry> old_entry = log_store_->entry_at(idx);
        ptr<buffer> buf = old_entry->get_buf_ptr();
        if (old_entry->get_val_type() == log_val_type::app_log) {
            buf->pos(0);
            state_machine_->rollback_ext
                ( state_machine::ext_op_params( idx, buf, old_entry ) );
            p_in( "rollback log %" PRIu64 ", term %" PRIu64,
                  idx, old_entry->get_term() );

        } else if (old_entry->get_val_type() == log_val_type::conf) {
            ptr<cluster_config> conf_to_rollback =
                cluster_config::deserialize(*buf);
            state_machine_->rollback_config(idx, conf_to_rollback);
            p_in( "revert from a prev config change to config at %" PRIu64,
                  get_config()->get_log_idx() );
            config_changing_ = false;
        }
    }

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

void raft_server::handle_log_sync_resp(resp_msg& resp) {
    if (srv_to_join_) {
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
    } else {
        p_wn("got log sync resp while srv_to_join is null");
    }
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

    if (role_ != srv_role::leader || write_paused_) {
        p_wn("this is not a leader, cannot handle RemoveServerRequest");
        resp->set_result_code(cmd_result_code::NOT_LEADER);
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
    // WARNING:
    //   DO NOT reset HB counter to 0 as removing server
    //   may be requested multiple times, and anyway we should
    //   remove that server.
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
    if (req.get_term() < state_->get_term()) {
        p_wn("ignore leave cluster request from %d with stale term %" PRIu64
             ", my term %" PRIu64,
             req.get_src(), req.get_term(), state_->get_term());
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

    ptr<cluster_config> cur_conf = get_config();

    // NOTE: Need to honor uncommitted config,
    //       refer to comment in `sync_log_to_new_srv()`
    if (uncommitted_config_) {
        p_in("uncommitted config exists at log %" PRIu64 ", prev log %" PRIu64,
             uncommitted_config_->get_log_idx(),
             uncommitted_config_->get_prev_log_idx());
        cur_conf = uncommitted_config_;
    }

    ptr<cluster_config> new_conf = cs_new<cluster_config>
                                   ( cur_conf->get_log_idx() );
    for (auto it = cur_conf->get_servers().cbegin();
          it != cur_conf->get_servers().cend();
          ++it ) {
        if ((*it)->get_id() != srv_id) {
            new_conf->get_servers().push_back(*it);
        }
    }
    new_conf->set_user_ctx( cur_conf->get_user_ctx() );
    new_conf->set_async_replication
              ( cur_conf->is_async_replication() );

    store_config_entry(new_conf);
    config_changing_ = true;
    uncommitted_config_ = new_conf;

    p_in( "removed server %d from configuration and "
          "save the configuration to log store at %" PRIu64,
          srv_id,
          new_conf->get_log_idx() );

    auto p_entry = peers_.find(srv_id);
    if (p_entry != peers_.end()) {
        ptr<peer> pp = p_entry->second;
        srv_to_leave_ = pp;
        // The wait for this server to get the config starts now: the
        // response window restarts, and the counts run from the commit.
        pp->reset_hb_cnt_since_leave();
        pp->reset_hb_cnt_since_removal();
        pp->reset_resp_timer();
        srv_to_leave_target_idx_ = new_conf->get_log_idx();
        p_in("set srv_to_leave_, "
             "server %d will be removed from cluster, config %" PRIu64,
             srv_id, srv_to_leave_target_idx_);
    }

    request_append_entries();
}

void raft_server::handle_join_leave_rpc_err(msg_type t_msg, ptr<peer> p) {
    if (t_msg == msg_type::leave_cluster_request) {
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

            if (srv_to_leave_) {
                reset_srv_to_leave();
            }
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
            remove_peer_from_peers(srv_to_leave_);
            reset_srv_to_leave();

        } else {
            // Set `srv_to_leave_` and generate a log for configuration change.
            rm_srv_from_cluster(p->get_id());
        }

    } else {
        p_in( "rpc failed again for the new coming server (%d), "
              "will stop retry for this server",
              p->get_id() );
        end_join();
    }
}

void raft_server::reset_srv_to_join() {
    clear_snapshot_sync_ctx(*srv_to_join_);
    srv_to_join_->shutdown();
    srv_to_join_.reset();
    srv_to_join_snp_retry_required_ = false;
}

void raft_server::reset_srv_to_leave() {
    clear_snapshot_sync_ctx(*srv_to_leave_);
    srv_to_leave_->shutdown();
    srv_to_leave_.reset();
    srv_to_leave_target_idx_ = 0;
    p_in("clearing srv_to_leave_");
}

} // namespace nuraft;
