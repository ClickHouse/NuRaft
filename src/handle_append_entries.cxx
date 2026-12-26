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

#include "global_mgr.hxx"
#include "pp_util.hxx"
#include "raft_params.hxx"
#include "raft_server.hxx"

#include "cluster_config.hxx"
#include "error_code.hxx"
#include "event_awaiter.hxx"
#include "exit_handler.hxx"
#include "handle_custom_notification.hxx"
#include "peer.hxx"
#include "snapshot.hxx"
#include "state_machine.hxx"
#include "state_mgr.hxx"
#include "tracer.hxx"

#include <algorithm>
#include <cassert>
#include <sstream>

namespace nuraft {

/**
 * Additional information in addition to `append_entries_response`.
 */
struct resp_appendix {
    enum extra_order : uint8_t {
        NONE = 0,
        DO_NOT_REWIND = 1,
        RECEIVING_SNAPSHOT = 2,
        COMPACTED_SNAPSHOT_BOUNDARY = 3,
        NOTIFYING_SM_COMMITTED_INDEX = 4,
    };

    resp_appendix()
        : extra_order_(NONE)
        , sm_committed_idx_(0)
        , config_idx_(0)
        {}

    ptr<buffer> serialize() const {
        const static uint8_t CUR_VERSION = 0;
        size_t buf_len = sizeof(CUR_VERSION) + sizeof(extra_order_);
        if (extra_order_ == NOTIFYING_SM_COMMITTED_INDEX) {
            buf_len += sizeof(sm_committed_idx_);
            if (config_idx_) buf_len += sizeof(config_idx_);
        }

        //  << Format >>
        // Format version       1 byte
        // Extra order          1 byte

        //  << Format (if order == NOTIFYING_SM_COMMITTED_INDEX) >>
        // Format version       1 byte
        // Extra order          1 byte
        // SM committed index   8 bytes
        // Config log index     8 bytes (optional, sent by a server with
        //                      the snapshot receiver exclusion)

        ptr<buffer> result = buffer::alloc(buf_len);
        buffer_serializer bs(*result);
        bs.put_u8(CUR_VERSION);
        bs.put_u8(extra_order_);
        if (extra_order_ == NOTIFYING_SM_COMMITTED_INDEX) {
            bs.put_u64(sm_committed_idx_);
            if (config_idx_) bs.put_u64(config_idx_);
        }

        return result;
    }

    static ptr<resp_appendix> deserialize(buffer& buf) {
        buffer_serializer bs(buf);
        ptr<resp_appendix> res = cs_new<resp_appendix>();
        if (buf.size() < sizeof(uint8_t) + sizeof(res->extra_order_)) {
            // Too short for the version and the order.
            return res;
        }

        uint8_t cur_ver = bs.get_u8();
        if (cur_ver != 0) {
            // Not supported version.
            return res;
        }

        res->extra_order_ = static_cast<extra_order>(bs.get_u8());
        if (res->extra_order_ == NOTIFYING_SM_COMMITTED_INDEX &&
            bs.pos() + sizeof(uint64_t) <= buf.size()) {
            res->sm_committed_idx_ = bs.get_u64();
            if (bs.pos() + sizeof(uint64_t) <= buf.size()) {
                res->config_idx_ = bs.get_u64();
            }
        }
        return res;
    }

    static const char* extra_order_msg(extra_order v) {
        switch (v) {
        case NONE:
            return "NONE";
        case DO_NOT_REWIND:
            return "DO_NOT_REWIND";
        case RECEIVING_SNAPSHOT:
            return "RECEIVING_SNAPSHOT";
        case COMPACTED_SNAPSHOT_BOUNDARY:
            return "COMPACTED_SNAPSHOT_BOUNDARY";
        case NOTIFYING_SM_COMMITTED_INDEX:
            return "NOTIFYING_SM_COMMITTED_INDEX";
        default:
            return "UNKNOWN";
        }
    };

    /**
     * Extra order for the response.
     */
    extra_order extra_order_;

    /**
     * If non-zero, it indicates the committed log index of
     * the state machine of the follower who sent this response.
     */
    uint64_t sm_committed_idx_;

    /**
     * If non-zero, the log index of the config of the follower who sent
     * this response, which refuses votes as
     * `exclude_snp_receiver_from_quorum_` describes.
     */
    uint64_t config_idx_;
};

const static int32 APPEND_ENTRIES_SAME_START_THROTTLE_THRESHOLD = 5;

void raft_server::append_entries_in_bg() {
    std::string thread_name = "nuraft_append";
#if defined(__linux__) || defined(__FreeBSD__)
    pthread_setname_np(pthread_self(), thread_name.c_str());
#elif __APPLE__
    pthread_setname_np(thread_name.c_str());
#endif

    p_in("bg append_entries thread initiated");
    do {
        bg_append_ea_->wait();
        bg_append_ea_->reset();
        if (stopping_) break;

        append_entries_in_bg_exec();
    } while (!stopping_);
    append_bg_stopped_ = true;
    p_in("bg append_entries thread terminated");
}

void raft_server::append_entries_in_bg_exec() {
    recur_lock(lock_);
    request_append_entries();
}

void raft_server::request_append_entries() {
    if (role_ != srv_role::leader) {
        return;
    }

    // Special case:
    //   1) one-node cluster, OR
    //   2) quorum size == 1 (including leader).
    //
    // In those cases, we may not enter `handle_append_entries_resp`,
    // which calls `commit()` function.
    // We should call it here.
    if ( peers_.size() == 0 ||
         get_quorum_for_commit() == 0 ) {
        uint64_t leader_index = get_current_leader_index();
        commit(leader_index);
        return;
    }

    for (peer_itor it = peers_.begin(); it != peers_.end(); ++it) {
        request_append_entries(it->second);
    }
}

bool raft_server::request_append_entries(ptr<peer> p) {
    static timer_helper chk_timer(1000*1000);

    // Checking the validity of role first.
    if (role_ != srv_role::leader) {
        // WARNING: We should allow `write_paused_` state for
        //          graceful resignation.
        return false;
    }

    cb_func::Param cb_param(id_, leader_, p->get_id());
    CbReturnCode rc = ctx_->cb_func_.call(cb_func::RequestAppendEntries, &cb_param);
    if (rc == CbReturnCode::ReturnNull) {
        p_wn("by callback, abort request_append_entries");
        return true;
    }

    ptr<raft_params> params = ctx_->get_params();

    if ( params->auto_adjust_quorum_for_small_cluster_ &&
         get_num_voting_members() == 2 &&
         chk_timer.timeout_and_reset() ) {
        // If auto adjust mode is on for 2-node cluster, and
        // the follower is not responding, adjust the quorum.
        size_t num_not_responding_peers = get_not_responding_peers_count();
        size_t cur_quorum_size = get_quorum_for_commit();
        size_t num_stale_peers = get_num_stale_peers();
        if (cur_quorum_size >= 1) {
            bool do_adjustment = false;
            if (num_not_responding_peers) {
                p_wn("2-node cluster's follower is not responding long time, "
                     "adjust quorum to 1");
                do_adjustment = true;
            } else if (num_stale_peers) {
                p_wn("2-node cluster's follower is lagging behind, "
                     "adjust quorum to 1");
                do_adjustment = true;
            }
            if ( do_adjustment &&
                 auto_adjust_quorum_to_one(params, p->get_id()) ) {
                // When the quorum size is 1 and the server is idle, there is no
                // opportunity to commit pending logs
                uint64_t leader_index = get_current_leader_index();
                commit(leader_index);
            }

        } else if ( num_not_responding_peers == 0 &&
                    num_stale_peers == 0 ) {
            // Recovered, both cases should be clear.
            restore_auto_adjusted_quorum("2-node cluster's follower is responding now");
        }
    }

    bool need_to_reconnect = p->need_to_reconnect();
    int32 last_active_time_ms = p->get_active_timer_us() / 1000;
    if ( last_active_time_ms >
             params->heart_beat_interval_ *
                 raft_server::raft_limits_.reconnect_limit_ ) {
        if (srv_to_leave_ && srv_to_leave_->get_id() == p->get_id()) {
            // We should not re-establish the connection to
            // to-be-removed server, as it will block removing it
            // from `peers_` list.
            p_wn( "connection to peer %d is not active long time: %d ms, "
                  "but this peer should be removed. do nothing",
                  p->get_id(),
                  last_active_time_ms );
        } else {
            p_wn( "connection to peer %d is not active long time: %d ms, "
                  "force re-connect",
                  p->get_id(),
                  last_active_time_ms );
            need_to_reconnect = true;
            p->reset_active_timer();
        }
    }
    if (need_to_reconnect) {
        bool reconnected = reconnect_client(*p);
        uint64_t p_next_log_idx = p->get_next_log_idx();
        if (reconnected && p_next_log_idx) {
            // NOTE:
            //   Discussions in https://github.com/eBay/NuRaft/issues/181
            //
            //   The leader keeps the last sent log info for each peer
            //   and sends the next `append_entries` request based on
            //   that data. This process disrupts offline data change,
            //   such as snapshot install, as the leader's peer info
            //   remains unchanged and results in wrong decisions. The
            //   right way to do this is to remove the node, install
            //   the snapshot, and then add the node back.
            //
            //   To avoid those hassles, we can reset the peer info that
            //   the leader has. Once any disconnection happens to a
            //   peer, we reset the last sent log info. The log info will
            //   be re-adjusted by the first `append_entries`
            //   communication between the leader and the peer. It will
            //   eventually have the same impact of removing and then
            //   re-adding the peer.
            //
            p_ts("new rpc for peer %d is created, "
                 "reset next log idx (%" PRIu64 ") and matched log idx (%" PRIu64 ")",
                 p->get_id(), p_next_log_idx, p->get_matched_idx());
            p->set_next_log_idx(0);
            p->set_matched_idx(0);
            p->set_next_log_idx_floor(0);
        }
        p->clear_reconnection();
    }

    if (params->use_bg_thread_for_snapshot_io_) {
        ptr<snapshot_sync_ctx> sync_ctx = p->get_snapshot_sync_ctx();
        if ( sync_ctx &&
             sync_ctx->is_async_snapshot_request_in_progress() ) {
            check_snapshot_timeout(p);
            snapshot_io_mgr::instance().invoke();
            return true;
        }

        // Check the current queue if previous request exists.
        if (snapshot_io_mgr::instance().has_pending_request(this, p->get_id())) {
            p_tr( "previous snapshot request for peer %d already exists",
                  p->get_id() );
            check_snapshot_timeout(p);
            snapshot_io_mgr::instance().invoke();
            return true;
        }
    }

    // If reserved message exists, process it first.
    ptr<req_msg> msg = p->get_rsv_msg();
    rpc_handler m_handler = p->get_rsv_msg_handler();
    if (msg) {
        if (p->make_busy()) {
            // Clear the reserved message.
            p->set_rsv_msg(nullptr, nullptr);
            p_in("found reserved message to peer %d, type %d",
                    p->get_id(), msg->get_type());
            return send_request(p, msg, m_handler);
        }
    } else {
        ulong last_streamed_log_idx = p->get_last_streamed_log_idx();
        int32 max_gap_in_stream = params->max_log_gap_in_stream_;
        if (last_streamed_log_idx > 0 && max_gap_in_stream == 0) {
            p_in("disable stream mode for peer %d at runtime, "
                 "current streamed log: %" PRIu64 "", p->get_id(),
                 last_streamed_log_idx);
            last_streamed_log_idx = 0;
            p->reset_stream();
        } else if (last_streamed_log_idx > 0) {
            ulong log_start_idx = log_store_->start_index();
            if (last_streamed_log_idx + 1 < log_start_idx) {
                // The next streamed entry is compacted: use the peer's next log index.
                p_in("stop stream mode for peer %d at idx: %" PRIu64 ", "
                     "log start idx: %" PRIu64 "",
                     p->get_id(), last_streamed_log_idx, log_start_idx);
                last_streamed_log_idx = 0;
                p->reset_stream();
            }
        }
        bool streaming = last_streamed_log_idx > 0;

        if (streaming || p->make_busy()) {
            p_ts("send request to %d, streaming: %d, is_busy: %d\n", (int)p->get_id(),
                 streaming, p->is_busy());
            msg = create_append_entries_req(p, last_streamed_log_idx);
            m_handler = resp_handler_;

            if (msg) {
                streaming = streaming &&
                            msg->get_type() == msg_type::append_entries_request;
                bool make_busy_result = p->is_busy();
                if (streaming) {
                    // throttling
                    int64_t max_stream_bytes =
                        params->max_bytes_in_flight_in_stream_ > 0
                        ? params->max_bytes_in_flight_in_stream_ : 0;

                    if (max_gap_in_stream + p->get_next_log_idx() <=
                            (last_streamed_log_idx + 1) ||
                        (max_stream_bytes &&
                         p->get_bytes_in_flight() > max_stream_bytes)) {
                        streaming = false;
                    } else {
                        p_ts("send following request to %d in stream mode, "
                             "start idx: %" PRIu64 "", (int)p->get_id(),
                             msg->get_last_log_idx());
                        p->set_last_streamed_log_idx(
                            last_streamed_log_idx,
                            last_streamed_log_idx + msg->log_entries().size());
                    }
                } else if (!make_busy_result) {
                    make_busy_result = p->make_busy();
                }

                if (streaming || make_busy_result) {
                    return send_request(p, msg, m_handler, streaming);
                }
            } else {
                if (!streaming) {
                    p->set_free();
                }

                if ( params->use_bg_thread_for_snapshot_io_ &&
                     p->get_snapshot_sync_ctx() ) {
                    // If this is an async snapshot request, invoke IO thread.
                    snapshot_io_mgr::instance().invoke();
                }
                return true;
            }
        }
    }

    p_db("Server %d is busy, skip the request", p->get_id());
    check_snapshot_timeout(p);

    int32 last_ts_ms = p->get_ls_timer_us() / 1000;
    if ( last_ts_ms > params->heart_beat_interval_ ) {
        // Waiting time becomes longer than HB interval, warning.
        // At most `warning_limit_` lines are logged per window.
        long_pause_log::verdict verdict = p->long_pause().on_pause
            ( timer_helper::get_timeofday_us(),
              raft_server::raft_limits_.warning_limit_,
              raft_server::raft_limits_.warning_rearm_interval_ms_ );
        if (verdict == long_pause_log::verdict::WARN) {
            p_wn("skipped sending msg to %d too long time, "
                 "last streamed idx: %" PRIu64 ", "
                 "next log idx: %" PRIu64 ", "
                 "in-flight: %" PRIu64 " bytes, "
                 "last msg sent %d ms ago",
                 p->get_id(), p->get_last_streamed_log_idx(),
                 p->get_next_log_idx(), p->get_bytes_in_flight(), last_ts_ms);
        } else if (verdict == long_pause_log::verdict::SUPPRESS) {
            p_wn("long pause warning to %d is too verbose, "
                 "will suppress it from now", p->get_id());
        }
    }
    return false;
}

bool raft_server::send_request(ptr<peer>& p,
                               ptr<req_msg>& msg,
                               rpc_handler& m_handler,
                               bool streaming) {
    p->send_req(p, msg, m_handler, streaming);
    p->reset_ls_timer();

    cb_func::Param param(id_, leader_, p->get_id(), msg.get());
    ctx_->cb_func_.call(cb_func::SentAppendEntriesReq, &param);

    p_tr("sent\n");
    return true;
}

// Warns a peer that the leader can send it neither the log entries it needs
// nor a snapshot to replace them with.
//
// Marking the peer is part of building the warning rather than something the
// caller has to remember: replication cannot get such a peer anywhere, but it
// still answers the warning, and an answer is what the idle time measures, so
// nothing else tells a caller waiting on peers to catch up that this one never
// will. The mark is cleared in `create_append_entries_req`, so it lasts only
// until the leader has something to send again.
ptr<req_msg> raft_server::create_out_of_log_range_req(peer& p,
                                                      ulong term,
                                                      ulong last_log_idx,
                                                      ulong commit_idx,
                                                      ulong starting_idx) {
    p.set_out_of_log_range(true);

    ptr<req_msg> req = cs_new<req_msg>
                       ( term, msg_type::custom_notification_request,
                         id_, p.get_id(), 0, last_log_idx, commit_idx );

    // Out-of-log message.
    ptr<out_of_log_msg> ool_msg = cs_new<out_of_log_msg>();
    ool_msg->start_idx_of_leader_ = starting_idx;

    // Create a notification containing OOL message.
    ptr<custom_notification_msg> custom_noti =
        cs_new<custom_notification_msg>
        ( custom_notification_msg::out_of_log_range_warning );
    custom_noti->ctx_ = ool_msg->serialize();

    // Wrap it using log_entry.
    ptr<log_entry> custom_noti_le =
        cs_new<log_entry>(0, custom_noti->serialize(), log_val_type::custom);

    req->log_entries().push_back(custom_noti_le);
    return req;
}

ptr<req_msg> raft_server::create_append_entries_req(ptr<peer>& pp ,
                                                    ulong custom_last_log_idx) {
    peer& p = *pp;

    // Recomputed below: the only branch that cannot serve this peer marks it
    // again. Clearing here rather than on each way out keeps the mark from
    // outliving the decision that set it, whatever paths this function grows.
    p.set_out_of_log_range(false);

    ulong cur_nxt_idx(0L);
    ulong commit_idx(0L);
    ulong last_log_idx(0L);
    ulong term(0L);
    ulong starting_idx(1L);

    {
        recur_lock(lock_);
        starting_idx = log_store_->start_index();
        cur_nxt_idx = precommit_index_ + 1;
        commit_idx = quick_commit_index_;
        term = state_->get_term();
    }

    {
        std::lock_guard<std::mutex> guard(p.get_lock());
        if (p.get_next_log_idx() == 0L) {
            p.set_next_log_idx(cur_nxt_idx);
            p.reset_cnt_backward_log_probe();
        }

        if (custom_last_log_idx > 0) {
            last_log_idx = custom_last_log_idx;
        } else {
            last_log_idx = p.get_next_log_idx() - 1;
        }
    }

    if (last_log_idx >= cur_nxt_idx) {
        // LCOV_EXCL_START
        p_er( "Peer's lastLogIndex is too large %" PRIu64 " v.s. %" PRIu64 ", ",
              last_log_idx, cur_nxt_idx );
        ctx_->state_mgr_->system_exit(raft_err::N8_peer_last_log_idx_too_large);
        _sys_exit(-1);
        return ptr<req_msg>();
        // LCOV_EXCL_STOP
    }

    // cur_nxt_idx: last log index of myself (leader).
    // starting_idx: start log index of myself (leader).
    // last_log_idx: last log index of replica (follower).
    // end_idx: if (cur_nxt_idx - last_log_idx) > max_append_size, limit it.

    p_ts("last_log_idx: %" PRIu64 ", starting_idx: %" PRIu64
         ", cur_nxt_idx: %" PRIu64 "\n",
         last_log_idx, starting_idx, cur_nxt_idx);

    ptr<raft_params> params = ctx_->get_params();
    ptr<snapshot_sync_ctx> active_sync_ctx = p.get_snapshot_sync_ctx();
    ptr<snapshot> active_snp =
        active_sync_ctx ? active_sync_ctx->get_snapshot() : nullptr;
    const bool active_async_snapshot_transfer =
        params->use_bg_thread_for_snapshot_io_ &&
        active_sync_ctx &&
        active_sync_ctx->is_async_snapshot_transfer_started() &&
        active_snp;

    // Verify log index range.
    bool entries_valid = (last_log_idx + 1 >= starting_idx);
    if (entries_valid && pp->is_snapshot_sync_needed()) {
        // Check if the peer has already caught up past the snapshot.
        // If so, clear the stale flag and proceed with normal log
        // replication instead of incorrectly forcing entries_valid
        // to false (which would send an erroneous out_of_log_range
        // warning to the follower, blocking its election timer).
        ptr<snapshot> snp_local = get_last_snapshot();
        if (!snp_local || last_log_idx >= snp_local->get_last_log_idx()) {
            if (active_async_snapshot_transfer) {
                entries_valid = false;
            } else {
                // Either no snapshot exists (flag is stale — nothing to sync)
                // or the peer has caught up past the snapshot. In both cases,
                // clear the flag and proceed with normal log replication.
                if (snp_local) {
                    p_in("peer %d log idx %" PRIu64 " has caught up past "
                         "snapshot %" PRIu64 ", clearing stale snapshot sync "
                         "flag before log replication",
                         p.get_id(), last_log_idx,
                         snp_local->get_last_log_idx());
                } else {
                    p_in("peer %d log idx %" PRIu64 ", no snapshot exists, "
                         "clearing stale snapshot sync flag",
                         p.get_id(), last_log_idx);
                }
                clear_snapshot_sync_ctx(p);
                pp->set_snapshot_sync_is_needed(false);
            }
        } else {
            entries_valid = false;
        }
    }

    // Read log entries. The underlying log store may have removed some log entries
    // causing some of the requested entries to be unavailable. The log store should
    // return nullptr to indicate such errors.
    ulong end_idx = std::min( cur_nxt_idx,
                              last_log_idx + 1 + params->max_append_size_ );

    // NOTE: If this is a retry, probably the follower is down.
    //       Send just one log until it comes back
    //       (i.e., max_append_size_ = 1).
    //       Only when end_idx - start_idx > 1, and 5th try.
    ulong peer_last_sent_idx = p.get_last_sent_idx();
    if ( last_log_idx + 1 == peer_last_sent_idx &&
         last_log_idx + 2 < end_idx ) {
        int32 cur_cnt = p.inc_cnt_not_applied();
        p_ts("last sent log (%" PRIu64 ") to peer %d is not applied, cnt %d",
             peer_last_sent_idx, p.get_id(), cur_cnt);
        if (cur_cnt >= APPEND_ENTRIES_SAME_START_THROTTLE_THRESHOLD) {
            ulong prev_end_idx = end_idx;
            end_idx = std::min( cur_nxt_idx, last_log_idx + 1 + 1 );
            p_ts("reduce end_idx %" PRIu64 " -> %" PRIu64, prev_end_idx, end_idx);
        }
    } else {
        p.reset_cnt_not_applied();
    }

    int32 backward_probe_cnt = p.get_cnt_backward_log_probe();
    int32 backward_probe_threshold =
        params->append_entries_backward_probe_throttle_threshold_;
    if ( backward_probe_threshold > 0 &&
         backward_probe_cnt >= backward_probe_threshold &&
         last_log_idx + 2 < end_idx ) {
        ulong prev_end_idx = end_idx;
        end_idx = std::min( cur_nxt_idx, last_log_idx + 1 + 1 );
        p_ts("reduce end_idx %" PRIu64 " -> %" PRIu64
             " for peer %d after %d backward log probes",
             prev_end_idx, end_idx, p.get_id(), backward_probe_cnt);
    }

    ptr<std::vector<ptr<log_entry>>> log_entries;
    if ((last_log_idx + 1) >= cur_nxt_idx) {
        log_entries = ptr<std::vector<ptr<log_entry>>>();
    } else if (entries_valid) {
        int64 batch_size_hint = p.get_next_batch_size_hint_in_bytes() == 0
                                    ? params->max_append_size_bytes_
                                    : std::min(params->max_append_size_bytes_,
                                               p.get_next_batch_size_hint_in_bytes());
        log_entries = log_store_->log_entries_ext(last_log_idx + 1, end_idx,
                                                  batch_size_hint, p.get_id());
        if (log_entries == nullptr) {
            p_wn("failed to retrieve log entries: %" PRIu64 " - %" PRIu64,
                 last_log_idx + 1, end_idx);
            entries_valid = false;
        }
    }

    if (!entries_valid) {
        // Required log entries are missing. First, we try to use snapshot to recover.
        // To avoid inconsistency due to smart pointer, should have local varaible
        // to increase its ref count.
        ptr<snapshot> snp_local =
            active_async_snapshot_transfer ? active_snp : get_last_snapshot();

        // Modified by Jung-Sang Ahn (Oct 11 2017):
        // As `reserved_log` has been newly added, need to check snapshot
        // in addition to `starting_idx`.
        if ( snp_local &&
             ( pp->is_snapshot_sync_needed() ||
               ( last_log_idx < starting_idx &&
                last_log_idx < snp_local->get_last_log_idx() ) ) ) {
            // If peer has advanced past our snapshot, it doesn't need
            // snapshot sync anymore — clear the flag and fall through
            // to normal log replication or out-of-log-range handling.
            if ( last_log_idx >= snp_local->get_last_log_idx() &&
                 !active_async_snapshot_transfer &&
                 pp->is_snapshot_sync_needed() ) {
                p_in( "peer %d log idx %" PRIu64 " has caught up past "
                      "snapshot %" PRIu64 ", clearing snapshot sync flag",
                      p.get_id(), last_log_idx,
                      snp_local->get_last_log_idx() );
                clear_snapshot_sync_ctx(p);
                pp->set_snapshot_sync_is_needed(false);
                // Fall through to log-based replication or OOL handling.
            } else {
                p_db( "send snapshot peer %d, peer log idx: %" PRIu64
                      ", my starting idx: %" PRIu64 ", "
                      "my log idx: %" PRIu64 ", last_snapshot_log_idx: %" PRIu64
                      ", snapshot sync needed: %d",
                      p.get_id(),
                      last_log_idx, starting_idx, cur_nxt_idx,
                      snp_local->get_last_log_idx(),
                      pp->is_snapshot_sync_needed() );

                bool succeeded_out = false;
                return create_sync_snapshot_req( pp, last_log_idx, term,
                                                 commit_idx, succeeded_out );
            }
        }

        // Cannot recover using snapshot. Return here to protect the leader.
        static timer_helper msg_timer(5000000);
        int log_lv = msg_timer.timeout_and_reset() ? L_ERROR : L_TRACE;
        p_lv(log_lv,
             "neither snapshot nor log exists, peer %d, last log %" PRIu64 ", "
             "leader's start log %" PRIu64,
             p.get_id(), last_log_idx, starting_idx);

        p.reset_cnt_backward_log_probe();
        return create_out_of_log_range_req( p, term, last_log_idx,
                                            commit_idx, starting_idx );
    }

    ulong last_log_term = term_for_log(last_log_idx);
    ulong adjusted_end_idx = end_idx;
    if (log_entries) adjusted_end_idx = last_log_idx + 1 + log_entries->size();
    if (adjusted_end_idx != end_idx) {
        p_tr("adjusted end_idx due to batch size hint: %" PRIu64 " -> %" PRIu64,
             end_idx, adjusted_end_idx);
    }

    p_tr( "append_entries for %d with LastLogIndex=%" PRIu64 ", "
          "LastLogTerm=%" PRIu64 ", EntriesLength=%zu, CommitIndex=%" PRIu64 ", "
          "Term=%" PRIu64 ", peer_last_sent_idx %" PRIu64,
          p.get_id(), last_log_idx, last_log_term,
          ( log_entries ? log_entries->size() : 0 ), commit_idx, term,
          peer_last_sent_idx );
    if (last_log_idx+1 == adjusted_end_idx) {
        p_ts( "EMPTY PAYLOAD" );
    } else if (last_log_idx+1 + 1 == adjusted_end_idx) {
        p_ts( "idx: %" PRIu64, last_log_idx+1 );
    } else {
        p_ts( "idx range: %" PRIu64 "-%" PRIu64, last_log_idx+1, adjusted_end_idx-1 );
    }

    ptr<req_msg> req
        ( cs_new<req_msg>
          ( term, msg_type::append_entries_request, id_, p.get_id(),
            last_log_term, last_log_idx, commit_idx ) );
    std::vector<ptr<log_entry>>& v = req->log_entries();
    if (log_entries) {
        v.insert(v.end(), log_entries->begin(), log_entries->end());
    }
    p.set_last_sent_idx(last_log_idx + 1);

    if (params->use_full_consensus_among_healthy_members_) {
        // Full consensus mode: set flag indicating the member is excluded.
        //
        // NOTE: Unlike `get_expected_committed_log_idx`, this is not gated on
        //       `custom_commit_quorum_size_ == 0`. So when a custom quorum
        //       size is set, the leader commits by that quorum, but it still
        //       tells a member that full consensus would have left it out.
        //       This is the safer of the two mistakes: without the flag every
        //       member would believe that it belongs to the quorum.
        uint64_t last_resp_time_ms = p.get_resp_timer_us() / 1000;
        uint64_t expiry = params->heart_beat_interval_ *
                          raft_server::raft_limits_.full_consensus_leader_limit_;
        uint64_t required_log_idx =
            quick_commit_index_ > (uint64_t)params->max_append_size_
            ? quick_commit_index_ - params->max_append_size_ : 0;
        if (is_excluded_from_quorum(p, last_resp_time_ms, expiry, required_log_idx,
                                    /* include_self_mark_down = */ false)) {
            req->set_extra_flags(
                req->get_extra_flags() | req_msg::EXCLUDED_FROM_THE_QUORUM);
        }
    }

    if (params->max_log_gap_in_stream_ > 0) {
        // Streaming mode: let the follower pipeline the next request
        // while this one's response is still pending.
        req->set_extra_flags(
            req->get_extra_flags() | req_msg::ALLOW_ASYNC_LOG_APPENDING);
    }

    return req;
}

// Make `resp` ask the leader not to rewind its `next_idx` and to slow down.
static void deny_not_rewind(resp_msg& resp) {
    resp_appendix appendix;
    appendix.extra_order_ = resp_appendix::DO_NOT_REWIND;
    resp.set_ctx( appendix.serialize() );

    // Set the hint to a negative number to slow down the leader.
    resp.set_next_batch_size_hint_in_bytes(-1);
}

void raft_server::fail_pending_follower_resps(cmd_result_code code) {
    auto_lock(pending_follower_resps_lock_);
    if (!pending_follower_resps_.empty()) {
        p_in( "discarding %zu pending pipelined responses, result code %d",
              pending_follower_resps_.size(), static_cast<int>(code) );
        for (pending_follower_resp& resp: pending_follower_resps_) {
            ptr<buffer> empty_buf;
            ptr<std::exception> no_err;
            resp.promise->set_result(empty_buf, no_err, code);
        }
        pending_follower_resps_.clear();
    }
}

void raft_server::rollback_log_range(ulong first_idx, ulong last_idx) {
    for (ulong idx = last_idx; idx >= first_idx; --idx) {
        ptr<log_entry> entry = log_store_->entry_at(idx);
        ptr<buffer> buf = entry->get_buf_ptr();
        if (entry->get_val_type() == log_val_type::app_log) {
            buf->pos(0);
            state_machine_->rollback_ext
                ( state_machine::ext_op_params( idx, buf, entry ) );
            p_in( "rollback log %" PRIu64 ", term %" PRIu64,
                  idx, entry->get_term() );

        } else if (entry->get_val_type() == log_val_type::conf) {
            ptr<cluster_config> conf_to_rollback =
                cluster_config::deserialize(*buf);
            state_machine_->rollback_config(idx, conf_to_rollback);
            p_in( "revert from a prev config change to config at %" PRIu64,
                  get_config()->get_log_idx() );
            config_changing_ = false;
        }

        // `ulong` cannot go below `first_idx` == 0.
        if (idx == first_idx) break;
    }
}

// Logs at most one warning per second, the rest at trace level.
bool raft_server::is_from_rejected_leader(req_msg& req) {
    if ( !rejected_leader_term_ ||
         req.get_term() != rejected_leader_term_ ) {
        return false;
    }
    static timer_helper invalid_leader_log_timer(1000 * 1000, true);
    int invalid_leader_log_lv =
        invalid_leader_log_timer.timeout_and_reset() ? L_WARN : L_TRACE;
    p_lv( invalid_leader_log_lv,
          "deny %s from invalid leader %d of term %" PRIu64
          ", it tried to roll back committed logs",
          msg_type_to_string(req.get_type()).c_str(),
          req.get_src(), req.get_term() );
    return true;
}

bool raft_server::is_from_stale_term(req_msg& req, const char* what) {
    if (req.get_term() >= state_->get_term()) {
        return false;
    }
    p_wn("ignore %s from %d with stale term %" PRIu64 ", my term %" PRIu64,
         what, req.get_src(), req.get_term(), state_->get_term());
    return true;
}

ptr<resp_msg> raft_server::handle_append_entries(req_msg& req)
{
    ptr<raft_params> params = ctx_->get_params();
    uint64_t time_gap_ms = last_rcvd_append_entries_req_.get_ms();
    last_rcvd_append_entries_req_.reset();
    if (params->use_full_consensus_among_healthy_members_ &&
        time_gap_ms > (uint64_t)params->heart_beat_interval_ *
            raft_limits_.full_consensus_follower_limit_) {
        // If full consensus mode is on, and heartbeat or append_entries request
        // arrives after the limit. We cannot accept it due to the case as follows:
        //
        // [L] Sends heartbeat, still in-flight.
        // [L] At 4*H, the leader will exclude the follower and make another commit.
        // [F] Receives heartbeat after 5*H, at this moment,
        //     it thinks it is part of consensus and able to server reads.
        //     But it does not have the latest commit.
        //
        // To avoid this, we should accept the request only when its interval
        // is smaller than the limit.
        //
        // If all the request have longer interval than the limit,
        // it is reasonable to say this follower is not healthy and excluded.
        p_wn("heartbeat or append_entries request arrives after %" PRIu64 " ms, "
             "which is larger than the limit: %d ms, reject it",
             time_gap_ms,
             params->heart_beat_interval_ *
                 raft_limits_.full_consensus_follower_limit_);

        return nullptr;
    }

    bool supp_exp_warning = false;
    if (state_->is_catching_up()) {
        // WARNING:
        //   We should clear the `catching_up_` flag only after this node's
        //   config has been added to the cluster config. Otherwise, if we
        //   clear it before that, any membership change configs (which is
        //   already outdated but committed after the received snapshot)
        //   may cause stepping down of this node.
        ptr<cluster_config> cur_config = get_config();
        ptr<srv_config> my_config = cur_config->get_server(id_);
        if (my_config && !my_config->is_new_joiner()) {
            p_in("catch-up process is done, clearing the flag");
            state_->set_catching_up(false);
            ctx_->state_mgr_->save_state(*state_);
        }
        supp_exp_warning = true;
    }

    // To avoid election timer wakes up while we are in the middle
    // of this function, this structure sets the flag and automatically
    // clear it when we return from this function.
    struct ServingReq {
        ServingReq(std::atomic<bool>* _val) : val(_val) { val->store(true); }
        ~ServingReq() { val->store(false); }
        std::atomic<bool>* val;
    } _s_req(&serving_req_);
    timer_helper tt;

    uint64_t log_write_time_us = 0;
    struct LogWriteTimer {
        LogWriteTimer(uint64_t* total_us)
            : total_us_(total_us)
            , start_us_(timer_helper::get_timeofday_us()) {}
        ~LogWriteTimer() { *total_us_ += timer_helper::get_timeofday_us() - start_us_; }
        uint64_t* total_us_;
        uint64_t start_us_;
    };

    p_ts("from peer %d, req type: %d, req term: %" PRIu64 ", "
         "req l idx: %" PRIu64 " (%zu), req c idx: %" PRIu64 ", "
         "my term: %" PRIu64 ", my role: %d\n",
         req.get_src(), (int)req.get_type(), req.get_term(),
         req.get_last_log_idx(), req.log_entries().size(), req.get_commit_idx(),
         state_->get_term(), (int)role_);

    // A term has only one leader. If the leader of this term tried to roll
    // back committed logs, it is invalid for the whole term, so deny all its
    // requests, including heartbeats and empty batches. Otherwise, the empty
    // request sent after our `-1` hint would be accepted, and it would reset
    // the election timer and set `leader_`, and the cluster could never elect
    // a valid leader. Do this before any state change: a denied request must
    // not mark the heartbeat alive (`update_target_priority`), as that makes
    // this node reject pre-votes from the other nodes.
    if ( is_from_rejected_leader(req) ) {
        ptr<resp_msg> invalid_leader_resp = cs_new<resp_msg>(
            state_->get_term(),
            msg_type::append_entries_response,
            id_,
            req.get_src(),
            log_store_->next_slot() );
        deny_not_rewind(*invalid_leader_resp);
        return invalid_leader_resp;
    }

    if (req.get_term() == state_->get_term()) {
        if (role_ == srv_role::candidate) {
            become_follower();
        } else if (role_ == srv_role::leader) {
            p_wn( "Receive AppendEntriesRequest from another leader (%d) "
                  "with same term, there must be a bug. Invoking the callback.",
                  req.get_src() );

            cb_func::Param param(id_, leader_, -1, &req);
            cb_func::ReqResp req_resp;
            req_resp.req = &req;

            ctx_->cb_func_.call(cb_func::ReceivedMisbehavingMessage, &param);
            if (!req_resp.resp.get()) {
                p_wn("callback function didn't return response, ignore this request");
            } else {
                p_wn("callback function returned response, send it back");
            }
            return req_resp.resp;
        }

        update_target_priority();
        // A request from the leader means it is alive: deny pre-votes.
        hb_alive_ = true;
        // Modified by JungSang Ahn, Mar 28 2018:
        //   As we have `serving_req_` flag, restarting election timer
        //   should be move to the end of this function.
        // restart_election_timer();
    }

    // After a snapshot the req.get_last_log_idx() may less than
    // log_store_->next_slot() but equals to log_store_->next_slot() -1
    //
    // In this case, log is Okay if
    //   req.get_last_log_idx() == lastSnapshot.get_last_log_idx() &&
    //   req.get_last_log_term() == lastSnapshot.get_last_log_term()
    //
    ptr<snapshot> local_snp = get_last_snapshot();
    ulong log_term = 0;
    if (req.get_last_log_idx() < log_store_->next_slot()) {
        log_term = term_for_log( req.get_last_log_idx() );
    }
    bool log_okay =
            req.get_last_log_idx() == 0 ||
            ( log_term &&
              req.get_last_log_term() == log_term ) ||
            ( local_snp &&
              local_snp->get_last_log_idx() == req.get_last_log_idx() &&
              local_snp->get_last_log_term() == req.get_last_log_term() );

    // In not accepted case, we will return log_store_->next_slot() for
    // the leader to quick jump to the index that might aligned.
    ulong response_next_idx = log_store_->next_slot();
    bool compacted_snapshot_boundary =
        req.get_term() == state_->get_term() &&
        !state_->is_receiving_snapshot() &&
        local_snp &&
        !log_okay &&
        req.get_last_log_idx() < log_store_->start_index() &&
        req.get_last_log_idx() < local_snp->get_last_log_idx();
    if (compacted_snapshot_boundary) {
        response_next_idx = local_snp->get_last_log_idx() + 1;
    }

    ptr<resp_msg> resp = cs_new<resp_msg>( state_->get_term(),
                                           msg_type::append_entries_response,
                                           id_,
                                           req.get_src(),
                                           response_next_idx );

    int log_lv = log_okay ? L_TRACE : (supp_exp_warning ? L_INFO : L_WARN);
    static timer_helper log_timer(500*1000, true);
    if (log_lv == L_WARN) {
        // To avoid verbose logs.
        if (!log_timer.timeout_and_reset()) {
            log_lv = L_TRACE;
        }
    }

    if (!log_okay)
        p_lv( log_lv,
            "[LOG %s] req log idx: %" PRIu64 ", req log term: %" PRIu64
            ", my last log idx: %" PRIu64 ", "
            "my log (%" PRIu64 ") term: %" PRIu64,
            (log_okay ? "OK" : "XX"),
            req.get_last_log_idx(),
            req.get_last_log_term(),
            log_store_->next_slot() - 1,
            req.get_last_log_idx(),
            log_term );

    if ( req.get_term() < state_->get_term() ||
         log_okay == false ||
         state_->is_receiving_snapshot() ) {
        p_lv( log_lv,
              "deny, req term %" PRIu64 ", my term %" PRIu64
              ", req log idx %" PRIu64 ", my log idx %" PRIu64
              ", receiving snapshot %s",
              req.get_term(), state_->get_term(),
              req.get_last_log_idx(), log_store_->next_slot() - 1,
              ( state_->is_receiving_snapshot() ? "TRUE" : "FALSE" ) );
        if (local_snp) {
            p_lv( log_lv, "snp idx %" PRIu64 " term %" PRIu64,
                  local_snp->get_last_log_idx(),
                  local_snp->get_last_log_term() );
        }
        if (state_->is_receiving_snapshot()) {
            // If it is in `receiving_snapshot` status but received a normal
            // `append_entries` request, that means the leader is not aware of
            // this node's status. We should send an additional hint.
            resp_appendix appendix;
            appendix.extra_order_ = resp_appendix::RECEIVING_SNAPSHOT;
            resp->set_ctx( appendix.serialize() );
            p_lv(log_lv, "appended extra order %s",
                 resp_appendix::extra_order_msg(appendix.extra_order_));
        } else if (compacted_snapshot_boundary) {
            resp_appendix appendix;
            appendix.extra_order_ = resp_appendix::COMPACTED_SNAPSHOT_BOUNDARY;
            resp->set_ctx( appendix.serialize() );
            p_lv(log_lv, "appended extra order %s",
                 resp_appendix::extra_order_msg(appendix.extra_order_));
        }
        // A denied append of the current term still comes from its leader.
        if ( req.get_term() == state_->get_term() &&
             role_ == srv_role::follower ) {
            leader_ = req.get_src();
        }
        resp->set_next_batch_size_hint_in_bytes(
            state_machine_->get_next_batch_size_hint_in_bytes());
        return resp;
    }

    // --- Now this node is a follower, and given log is okay. ---

    // set initialized flag
    if (!initialized_) initialized_ = true;

    bool old_excluded_from_the_quorum_ = excluded_from_the_quorum_;
    bool new_excluded_from_the_quorum_ =
        req.get_extra_flags() & req_msg::EXCLUDED_FROM_THE_QUORUM;
    if (old_excluded_from_the_quorum_ != new_excluded_from_the_quorum_) {
        p_in("excluded from the quorum changed from %s to %s",
             old_excluded_from_the_quorum_ ? "true" : "false",
             new_excluded_from_the_quorum_ ? "true" : "false");
        excluded_from_the_quorum_ = new_excluded_from_the_quorum_;
    }

    // Callback if necessary.
    cb_func::Param param(id_, leader_, -1, &req);
    cb_func::ReturnCode cb_ret =
        ctx_->cb_func_.call(cb_func::GotAppendEntryReqFromLeader, &param);
    // If callback function decided to refuse this request, return here.
    if (cb_ret != cb_func::Ok) {
        // If this request is declined by the application, not because of
        // term mismatch, we should request leader not to rewind the log.
        resp_appendix appendix;
        appendix.extra_order_ = resp_appendix::DO_NOT_REWIND;
        resp->set_ctx( appendix.serialize() );

        // Also we should set the hint to a negative number,
        // to slow down the leader.
        resp->set_next_batch_size_hint_in_bytes(-1);

        static timer_helper log_timer(1000 * 1000);
        int log_lv = log_timer.timeout_and_reset() ? L_INFO : L_TRACE;
        p_lv(log_lv, "appended extra order %s",
             resp_appendix::extra_order_msg(appendix.extra_order_));

        // Since this decline is on purpose, we should not let this server
        // initiaite leader election.
        restart_election_timer();

        return resp;
    }

    // Reset timer.
    last_rcvd_valid_append_entries_req_.reset();

    // Pipelined processing requires both sides to opt in. Old NuRaft on
    // either side falls back to the blocking path.
    bool async_log_appending =
        params->parallel_log_appending_ &&
        (req.get_extra_flags() & req_msg::ALLOW_ASYNC_LOG_APPENDING);

    if (req.log_entries().size() > 0) {
        // Write logs to store, start from overlapped logs

        // Actual log number.
        ulong log_idx = req.get_last_log_idx() + 1;
        // Local counter for iterating req.log_entries().
        size_t cnt = 0;

        p_tr("[INIT] log_idx: %" PRIu64 ", count: %zu, "
             "log_store_->next_slot(): %" PRIu64 ", "
             "req.log_entries().size(): %zu",
             log_idx, cnt, log_store_->next_slot(), req.log_entries().size());

        // Skipping already existing (with the same term) logs.
        while ( log_idx < log_store_->next_slot() &&
                cnt < req.log_entries().size() )
        {
            if ( log_store_->term_at(log_idx) ==
                     req.log_entries().at(cnt)->get_term() ) {
                log_idx++;
                cnt++;
            } else {
                break;
            }
        }
        p_tr("[after SKIP] log_idx: %" PRIu64 ", count: %zu", log_idx, cnt);

        // Rollback (only if necessary).
        // WARNING:
        //   1) Rollback should be done separately before overwriting,
        //      and MUST BE in backward direction.
        //   2) Should do rollback ONLY WHEN we have at least one log
        //      to overwrite.
        ulong my_last_log_idx = log_store_->next_slot() - 1;
        bool rollback_in_progress = false;
        if ( my_last_log_idx >= log_idx &&
             cnt < req.log_entries().size() ) {

            // Raft's Log Matching and Leader Completeness properties mean a
            // legitimate leader never rolls back an already committed entry
            // (`sm_commit_index_` or `quick_commit_index_`). If the rollback
            // point is at or before either, the sender is not a valid
            // leader. Check this before any state below is changed.
            if ( log_idx <= sm_commit_index_ ||
                 log_idx <= quick_commit_index_ ) {
                p_er( "refuse to roll back committed logs: rollback point %"
                      PRIu64 " <= commit idx (quick %" PRIu64 ", sm %" PRIu64
                      "), my last log idx %" PRIu64 ", log store start idx %"
                      PRIu64 ", req src %d, req term %" PRIu64 ". keeping "
                      "local data and denying the request; the sender is "
                      "likely not a valid leader for this term, e.g. it "
                      "restarted with an empty data directory, or it has a "
                      "duplicated or mismatched server id",
                      log_idx,
                      quick_commit_index_.load(),
                      sm_commit_index_.load(),
                      my_last_log_idx,
                      log_store_->start_index(),
                      req.get_src(),
                      req.get_term() );

                cb_func::RejectedCommittedLogRollbackArgs reject_args
                    ( log_idx,
                      my_last_log_idx,
                      quick_commit_index_.load(),
                      sm_commit_index_.load(),
                      log_store_->start_index(),
                      req.get_src(),
                      req.get_term() );
                cb_func::Param reject_param(id_, leader_, req.get_src(), &reject_args);
                ctx_->cb_func_.call(cb_func::RejectedCommittedLogRollback, &reject_param);

                // Deny without changing the log or the commit index. `resp` is
                // already not-accepted, with next_idx_ at our own log tail.
                // Later requests of this term are denied by
                // `is_from_rejected_leader`. This term has no valid leader,
                // so do not deny pre-votes for it, and do not stay out of
                // elections because of its out-of-log-range warning.
                rejected_leader_term_ = req.get_term();
                hb_alive_ = false;
                out_of_log_range_ = false;

                // The leave request of this term came from the same invalid
                // leader. A committed removal of this server still stands.
                if ( steps_to_down_ > 0 &&
                     accepted_leave_term_ == rejected_leader_term_ &&
                     get_config()->get_server(id_) ) {
                    p_wn("cancel the step-down started by the leave request of "
                         "invalid leader %d of term %" PRIu64,
                         req.get_src(), req.get_term());
                    steps_to_down_ = 0;
                }
                deny_not_rewind(*resp);

                // Do NOT restart the election timer: the sender is not a
                // valid leader. This node must still time out and elect one
                // that has all committed entries, or the cluster is stuck.

                return resp;
            }
            rollback_in_progress = true;
        }

        // Parse the config entries before the first rollback or store: a
        // stored config entry that does not parse exits the process later, in
        // `commit_conf`. The check above comes first, so that a leader that
        // rolls back committed logs is rejected for its term either way.
        for (size_t ii = 0; ii < req.log_entries().size(); ++ii) {
            ptr<log_entry>& entry = req.log_entries().at(ii);
            if (entry->get_val_type() != log_val_type::conf) continue;
            try {
                cluster_config::deserialize(entry->get_buf());
            } catch (std::exception& ex) {
                p_er( "config entry %" PRIu64 " of term %" PRIu64
                      " from peer %d does not parse: %s",
                      req.get_last_log_idx() + 1 + ii,
                      entry->get_term(),
                      req.get_src(),
                      ex.what() );
                throw;
            }
        }

        if (rollback_in_progress) {
            p_in( "rollback logs: %" PRIu64 " - %" PRIu64
                  ", commit idx req %" PRIu64 ", quick %" PRIu64 ", sm %" PRIu64 ", "
                  "num log entries %zu, current count %zu",
                  log_idx,
                  my_last_log_idx,
                  req.get_commit_idx(),
                  quick_commit_index_.load(),
                  sm_commit_index_.load(),
                  req.log_entries().size(),
                  cnt );

            // Fail any pending async append_entries requests: any entries they refer to
            // are likely being rolled back, and leader term has changed.
            fail_pending_follower_resps(cmd_result_code::TERM_MISMATCH);
            rollback_log_range(log_idx, my_last_log_idx);
        }

        // Dealing with overwrites (logs with different term).
        while ( log_idx < log_store_->next_slot() &&
                cnt < req.log_entries().size() )
        {
            ptr<log_entry> entry = req.log_entries().at(cnt);

            param.ctx = &entry;
            CbReturnCode rc = ctx_->cb_func_.call(cb_func::PreAppendLogFollower, &param);
            if (rc == CbReturnCode::ReturnNull) return resp;

            p_in("overwrite at %" PRIu64 ", term %" PRIu64 ", timestamp %" PRIu64 "\n",

                 log_idx, entry->get_term(), entry->get_timestamp());
            {
                LogWriteTimer lw_tm(&log_write_time_us);
                store_log_entry(entry, log_idx);
            }

            if (entry->get_val_type() == log_val_type::app_log) {
                ptr<buffer> buf = entry->get_buf_ptr();
                buf->pos(0);
                state_machine_->pre_commit_ext
                    ( state_machine::ext_op_params( log_idx, buf, entry ) );

            } else if(entry->get_val_type() == log_val_type::conf) {
                p_in("receive a config change from leader at %" PRIu64, log_idx);
                config_changing_ = true;
            }

            log_idx += 1;
            cnt += 1;

            if (stopping_) return resp;
        }
        p_tr("[after OVWR] log_idx: %" PRIu64 ", count: %zu", log_idx, cnt);

        if (rollback_in_progress) {
            p_in("last log index after rollback and overwrite: %" PRIu64,
                 log_store_->next_slot() - 1);
        }

        // Append new log entries
        while (cnt < req.log_entries().size()) {
            ptr<log_entry> entry = req.log_entries().at( cnt++ );

            param.ctx = &entry;
            CbReturnCode rc = ctx_->cb_func_.call(cb_func::PreAppendLogFollower, &param);
            if (rc == CbReturnCode::ReturnNull) return resp;

            p_tr("append at %" PRIu64 ", term %" PRIu64 "\n",
                 log_store_->next_slot(), entry->get_term());
            ulong idx_for_entry;
            {
                LogWriteTimer lw_tm(&log_write_time_us);
                idx_for_entry = store_log_entry(entry);
            }
            if (entry->get_val_type() == log_val_type::conf) {
                p_in( "receive a config change from leader at %" PRIu64,
                      idx_for_entry );
                config_changing_ = true;

            } else if(entry->get_val_type() == log_val_type::app_log) {
                ptr<buffer> buf = entry->get_buf_ptr();
                buf->pos(0);
                state_machine_->pre_commit_ext
                    ( state_machine::ext_op_params( idx_for_entry, buf, entry ) );
            }

            if (stopping_) return resp;
        }

        // End of batch.
        {
            LogWriteTimer lw_tm(&log_write_time_us);
            log_store_->end_of_append_batch( req.get_last_log_idx() + 1,
                                             req.log_entries().size() );
        }

        if (params->parallel_log_appending_) {
            ulong required_durable =
                req.get_last_log_idx() + req.log_entries().size();

            if (async_log_appending) {
                // Pipelined mode (streaming + parallel log appending):
                // defer the response until entries become durable.
                // Unblock this thread to allow processing more appends
                // while waiting for durability (typically fsync, slow).
                // `notify_log_append_completion` will fulfill the promise.

                auto_lock(pending_follower_resps_lock_);

                // Read last_durable_index after locking pending_follower_resps_lock_
                // to avoid missing a notification if notify_log_append_completion
                // happens after we check last_durable_index but before we add to
                // pending_follower_resps_.
                uint64_t last_durable_index = log_store_->last_durable_index();
                p_ts( "durable index %" PRIu64 ", required %" PRIu64
                        ", deferring response (pipelined)",
                        last_durable_index, required_durable );
                if (last_durable_index < required_durable) {
                    auto promise = cs_new<cmd_result<ptr<buffer>>>();
                    pending_follower_resps_.push_back(
                        {required_durable, req.log_entries().back()->get_term(), promise});
                    resp->set_async_cb([promise]() { return promise; });
                }
            } else {
                // Blocking mode (no streaming): before waiting for the new
                // entries of this request (they start at
                // `get_last_log_idx() + 1`), apply the leader's commit index to
                // the entries this node already has. Entries <=
                // `get_last_log_idx()` match the leader's log (`log_okay` check
                // above), so entries <= min(`get_commit_idx()`,
                // `get_last_log_idx()`) are committed by the leader's quorum.
                // The `last_durable_index` bound is a conservative choice, not
                // a Raft safety need (the pipelined path and a leader with
                // parallel log appending apply entries that are not durable
                // yet): it keeps the blocking-mode rule that this node applies
                // only entries it holds durably.
                // Bounded by `precommit_index_` because `commit_app_log` aborts
                // if an applied index exceeds it (the commit after the wait gets
                // that guarantee from `try_update_precommit_index`, which runs
                // only after the wait).
                // The response still waits for durability below, and the commit
                // covering the new entries still happens after the wait.
                uint64_t last_durable_index = log_store_->last_durable_index();
                uint64_t early_commit_idx = std::min<uint64_t>(
                    { req.get_commit_idx(),
                      req.get_last_log_idx(),
                      last_durable_index,
                      precommit_index_.load() } );
                // Not with a global manager: its shared workers can drop the
                // second commit of this request.
                if (early_commit_idx > quick_commit_index_ && !get_global_mgr()) {
                    // Publish the sender and its commit index before `commit`,
                    // so the callbacks and the fresh/stale checks in `commit`
                    // and `commit_in_bg_exec` see this request's values.
                    leader_ = req.get_src();
                    leader_commit_index_.store(req.get_commit_idx());
                    p_ts( "early commit upto %" PRIu64 " before durability wait, "
                          "req commit idx %" PRIu64 ", req last log idx %" PRIu64,
                          early_commit_idx, req.get_commit_idx(),
                          req.get_last_log_idx() );
                    commit(early_commit_idx);
                }

                LogWriteTimer lw_tm(&log_write_time_us);
                while ( last_durable_index < required_durable ) {
                    if (stopping_) return resp;

                    // Some logs are not durable yet, wait here and block the thread.
                    p_ts( "durable index %" PRIu64
                        ", sleep and wait for log appending completion",
                        last_durable_index );
                    ea_follower_log_append_->wait_ms(params->heart_beat_interval_);

                    // --- `notify_log_append_completion` API will wake it up. ---

                    ea_follower_log_append_->reset();
                    last_durable_index = log_store_->last_durable_index();
                    p_tr( "wake up, durable index %" PRIu64, last_durable_index );
                }
            }
        }
    } else if (async_log_appending) {
        // Previous handle_append_entries calls may have appended some
        // log entries without waiting for durability.
        // We should wait for those entries to become durable before
        // sending response with `next_log_idx = target_precommit_index + 1`,
        // even if this request had no new entries.
        auto_lock(pending_follower_resps_lock_);
        if (!pending_follower_resps_.empty()) {
            uint64_t last_durable_index = log_store_->last_durable_index();
            ulong required_durable =
                req.get_last_log_idx() + req.log_entries().size();
            if (last_durable_index < required_durable) {
                p_ts( "durable index %" PRIu64 ", required %" PRIu64
                        ", deferring response (pipelined)",
                        last_durable_index, required_durable );
                auto promise = cs_new<cmd_result<ptr<buffer>>>();
                pending_follower_resps_.push_back(
                    {required_durable, /*last_entry_term=*/ 0, promise});
                resp->set_async_cb([promise]() { return promise; });
            }
        }
    }

    leader_ = req.get_src();

    // WARNING:
    //   If this node was leader but now follower, and right after
    //   leader election, new leader's committed index can be
    //   smaller than this node's quick/sm commit index.
    //   But that doesn't mean that rollback can happen on
    //   already committed index. Committed log index should never go back,
    //   in the state machine's point of view.
    //
    // e.g.)
    //   1) All replicas have log 1, and also committed up to 1.
    //   2) Leader appends log 2 and 3, replicates them, reaches consensus,
    //      so that commits up to 3.
    //   3) Leader appends a new log 4, but before replicating log 4 with
    //      committed log index 3, leader election happens.
    //   4) New leader has logs up to 3, but its last committed index is still 1.
    //   5) In such case, the old leader's log 4 should be rolled back,
    //      and new leader's commit index (1) can be temporarily smaller
    //      than old leader's commit index (3), but that doesn't mean
    //      old leader's commit index is wrong. New leader will soon commit
    //      logs up to 3 that is identical to what old leader has, and make
    //      progress after that. Logs already reached consensus (1, 2, and 3)
    //      will remain unchanged.
    leader_commit_index_.store(req.get_commit_idx());

    // WARNING:
    //   If `commit_idx > next_slot()`, it may cause problem
    //   on next `append_entries()` call, due to racing
    //   between BG commit thread and appending logs.
    //   Hence, we always should take smaller one.
    ulong target_precommit_index = req.get_last_log_idx() + req.log_entries().size();

    // WARNING:
    //   Since `peer::set_free()` is called prior than response handler
    //   without acquiring `raft_server::lock_`, there can be an edge case
    //   that leader may send duplicate logs, and their last log index may not
    //   be greater than the last log index this server already has. We should
    //   always compare the target index with current precommit index, and take
    //   it only when it is greater than the previous one.
    bool pc_updated = try_update_precommit_index(target_precommit_index);
    if (!pc_updated) {
        // If updating `precommit_index_` failed, we SHOULD NOT update
        // commit index as well.
    } else {
        commit( std::min( req.get_commit_idx(), target_precommit_index ) );
    }

    resp->accept(target_precommit_index + 1);

    int32 time_ms = tt.get_us() / 1000;
    if (time_ms >= ctx_->get_params()->heart_beat_interval_) {
        // Append entries took longer than HB interval. Warning.
        // log_write: time in store_log_entry (append or write_at, plus the
        // flush of a conf entry), end_of_append_batch and the blocking wait
        // for durability. Log store reads are not counted. In pipelined mode
        // the durability wait happens after this handler returns, so it is
        // not in this value or in the total.
        p_wn("appending entries from peer %d took long time (%d ms), "
             "log_write %d ms\n"
             "req type: %d, req term: %" PRIu64 ", "
             "req l idx: %" PRIu64 " (%zu), req c idx: %" PRIu64 ", "
             "my term: %" PRIu64 ", my role: %d",
             req.get_src(), time_ms, (int32)(log_write_time_us / 1000),
             (int)req.get_type(), req.get_term(),
             req.get_last_log_idx(), req.log_entries().size(), req.get_commit_idx(),
             state_->get_term(), (int)role_);
    }

    // Modified by Jung-Sang Ahn, Mar 28 2018.
    // Restart election timer here, as this function may take long time.
    if ( req.get_term() == state_->get_term() &&
         role_ == srv_role::follower ) {
        restart_election_timer();
    }

    int64 bs_hint = state_machine_->get_next_batch_size_hint_in_bytes();
    resp->set_next_batch_size_hint_in_bytes(bs_hint);
    if (self_mark_down_) {
        resp->set_extra_flags(
            resp->get_extra_flags() | resp_msg::SELF_MARK_DOWN
        );
    }
    if ( ( params->track_peers_sm_commit_idx_ ||
           params->exclude_snp_receiver_from_quorum_ ) &&
         !resp->get_ctx() ) {
        // With peer tracking or the snapshot receiver exclusion, send the
        // current state machine index to the leader.
        resp_appendix appendix;
        appendix.extra_order_ = resp_appendix::NOTIFYING_SM_COMMITTED_INDEX;
        appendix.sm_committed_idx_ = sm_commit_index_.load();
        if (params->exclude_snp_receiver_from_quorum_) {
            appendix.config_idx_ = get_config()->get_log_idx();
        }
        resp->set_ctx( appendix.serialize() );
        p_tr("appended extra order %s, sm committed index: %" PRIu64,
             resp_appendix::extra_order_msg(appendix.extra_order_),
             appendix.sm_committed_idx_);
    }

    p_ts("batch size hint: %" PRId64 " bytes, flags: %" PRIx64,
         bs_hint, resp->get_extra_flags());

    out_of_log_range_ = false;

    return resp;
}

bool raft_server::try_update_precommit_index(ulong desired, const size_t MAX_ATTEMPTS) {
    // If `MAX_ATTEMPTS == 0`, try forever.
    size_t num_attempts = 0;
    ulong prev_precommit_index = precommit_index_;
    while ( prev_precommit_index < desired &&
            (num_attempts < MAX_ATTEMPTS || MAX_ATTEMPTS == 0) ) {
        if ( precommit_index_.compare_exchange_strong( prev_precommit_index,
                                                       desired ) ) {
            return true;
        }
        // Otherwise: retry until `precommit_index_` is equal to or greater than
        //            `desired`.
        num_attempts++;
    }
    if (precommit_index_ >= desired) {
        return true;
    }
    p_er("updating precommit_index_ failed after %zu/%zu attempts, "
         "last seen precommit_index_ %" PRIu64 ", target %" PRIu64,
         num_attempts, MAX_ATTEMPTS, prev_precommit_index, desired);
    return false;
}

void raft_server::handle_append_entries_resp(resp_msg& resp) {
    // Only the leader that sent the request may act on its acknowledgement.
    // A rejection of an earlier term is still used, because the log probe
    // needs it to move the peer's next log index back.
    if ( role_ != srv_role::leader ||
         ( resp.get_accepted() && resp.get_term() != state_->get_term() ) ) {
        p_db( "ignore append_entries response from peer %d: role %s, "
              "response term %" PRIu64 ", my term %" PRIu64,
              resp.get_src(), srv_role_to_string(role_).c_str(),
              resp.get_term(), state_->get_term() );
        return;
    }

    // Before the lookup: it can erase the leaving server from `peers_`.
    check_srv_to_leave_timeout();

    peer_itor it = peers_.find(resp.get_src());
    if (it == peers_.end()) {
        p_in("the response is from an unknown peer %d", resp.get_src());
        return;
    }

    if ( srv_to_leave_ &&
         srv_to_leave_->get_id() == resp.get_src() &&
         resp.get_accepted() &&
         resp.get_req_commit_idx() >= srv_to_leave_target_idx_ &&
         resp.get_next_idx() > srv_to_leave_target_idx_ ) {
        p_in("server to be removed %d accepted the commit of the config "
             "that removes it, config log %" PRIu64,
             srv_to_leave_->get_id(),
             srv_to_leave_target_idx_);
        finish_srv_to_leave();
        return;
    }

    // If there are pending logs to be synced or commit index need to be advanced,
    // continue to send appendEntries to this peer
    bool need_to_catchup = true;

    ptr<peer> p = it->second;
    p_ts("handle append entries resp (from %d), resp.get_next_idx(): %" PRIu64,
         (int)p->get_id(), resp.get_next_idx());

    int64 bs_hint = resp.get_next_batch_size_hint_in_bytes();
    p_ts("peer %d batch size hint: %" PRId64 " bytes, in-flight: %" PRId64 " bytes",
         p->get_id(), bs_hint, p->get_bytes_in_flight());
    p->set_next_batch_size_hint_in_bytes(bs_hint);

    if (resp.get_accepted()) {
        bool new_mark_down_status = (resp.get_extra_flags() & resp_msg::SELF_MARK_DOWN);
        bool old_mark_down_status = p->set_self_mark_down(new_mark_down_status);
        if (old_mark_down_status != new_mark_down_status) {
            p_in("peer %d self mark down status changed from %s to %s",
                 p->get_id(),
                 (old_mark_down_status ? "true" : "false"),
                 (new_mark_down_status ? "true" : "false"));
        }

        uint64_t prev_matched_idx = 0;
        uint64_t new_matched_idx = 0;
        uint64_t prev_sm_committed_idx = p->get_sm_committed_idx();
        uint64_t new_sm_committed_idx = 0;

        {
            std::lock_guard<std::mutex> l(p->get_lock());
            p->set_next_log_idx(resp.get_next_idx());
            p->reset_cnt_backward_log_probe();
            prev_matched_idx = p->get_matched_idx();
            new_matched_idx = resp.get_next_idx() - 1;

            if (prev_matched_idx != new_matched_idx)
                p_tr("peer %d, prev matched idx: %" PRIu64 ", new matched idx: %" PRIu64,
                    p->get_id(), prev_matched_idx, new_matched_idx);

            p->set_matched_idx(new_matched_idx);
            p->set_last_accepted_log_idx(new_matched_idx);
        }

        // busy flag was intentionally held by `handle_rpc_result()` until
        // the peer's log positions were updated; release it now, before
        // any follow-up send.
        p->consume_deferred_free(resp.get_rpc_client_id());

        if (p == srv_to_leave_ && new_matched_idx > prev_matched_idx) {
            // A leaving server that still catches up is not force-removed,
            // until `response_limit_` heartbeats since its removal commit.
            p->reset_hb_cnt_since_leave();
        }

        bool sm_committed_idx_updated = false;
        if ( resp.get_ctx() &&
             ( ctx_->get_params()->track_peers_sm_commit_idx_ ||
               ctx_->get_params()->exclude_snp_receiver_from_quorum_ ) ) {
            // If the response contains appendix, it should be
            // `resp_appendix` type.
            ptr<resp_appendix> appendix = resp_appendix::deserialize(*resp.get_ctx());
            if (appendix->extra_order_ == resp_appendix::NOTIFYING_SM_COMMITTED_INDEX) {
                {
                    std::lock_guard<std::mutex> l(p->get_lock());
                    new_sm_committed_idx = appendix->sm_committed_idx_;
                    p_tr("sm committed index of peer %d: %" PRIu64 " -> %" PRIu64,
                         p->get_id(), prev_sm_committed_idx, new_sm_committed_idx);
                    p->set_sm_committed_idx(new_sm_committed_idx);
                    p->set_config_report
                        ( appendix->config_idx_ ? resp.get_rpc_client_id() : 0,
                          appendix->config_idx_ );
                    sm_committed_idx_updated = true;
                }

                // The notifier scan runs only with peer tracking.
                if ( ctx_->get_params()->track_peers_sm_commit_idx_ &&
                     sm_committed_idx_updated &&
                     prev_sm_committed_idx < new_sm_committed_idx ) {
                    uint64_t target_idx = find_sm_commit_idx_to_notify();
                    target_idx = update_sm_commit_notifier_target_idx(target_idx);
                    p_tr("sm commit notify ready: %" PRIu64 ", target idx: %" PRIu64
                         ", notified idx: %" PRIu64,
                          new_sm_committed_idx, target_idx,
                          sm_commit_notifier_notified_idx_.load());
                    wake_up_sm_commit();
                }
            }
        }
        if (!sm_committed_idx_updated) {
            p->set_sm_committed_idx(0);
            p->set_config_report(0, 0);
        }

        cb_func::Param param(id_, leader_, p->get_id());
        param.ctx = &new_matched_idx;
        CbReturnCode rc = ctx_->cb_func_.call
                          ( cb_func::GotAppendEntryRespFromPeer, &param );
        (void)rc;

        // Try to enable stream
        int32 max_gap_in_stream = ctx_->get_params()->max_log_gap_in_stream_;
        ulong acceptable_precommit_idx = resp.get_next_idx() +
                                         max_gap_in_stream;
        ulong last_streamed_log_idx = p->get_last_streamed_log_idx();
        p_tr("peer %d, max gap: %d, acceptable_precommit_idx: %" PRIu64 ", "
             "last_streamed_log_idx: %" PRIu64 ", "
             "last_sent: %" PRIu64 ", next_idx: %" PRIu64 "", p->get_id(),
             max_gap_in_stream, acceptable_precommit_idx, last_streamed_log_idx,
             p->get_last_sent_idx(), resp.get_next_idx());
        if (max_gap_in_stream > 0 &&
            last_streamed_log_idx == 0 &&
            resp.get_next_idx() > 0 &&
            p->get_last_sent_idx() < resp.get_next_idx() &&
            precommit_index_ < acceptable_precommit_idx) {
            p_in("start stream mode for peer %d at idx: %" PRIu64 "",
                 p->get_id(), resp.get_next_idx() - 1);
            p->set_last_streamed_log_idx(0, resp.get_next_idx() - 1);
        }

        // Try to commit with this response.
        ulong committed_index = get_expected_committed_log_idx();

        // NOTE:
        //   In full consensus mode, `committed_index` can move back when
        //   a non-responding peer is re-included in the quorum.
        //   However, such decreased `committed_index` should not
        //   cause any problem, as it will be gracefully handled in
        //   `commit()` function below.
        commit( committed_index );

        // As commit might send requests, so refresh streamed log idx here
        last_streamed_log_idx = p->get_last_streamed_log_idx();
        ulong next_idx_to_send = last_streamed_log_idx
                                 ? last_streamed_log_idx + 1
                                 : resp.get_next_idx();
        need_to_catchup = p->clear_pending_commit() ||
                          next_idx_to_send < log_store_->next_slot();
        if (ctx_->get_params()->track_peers_sm_commit_idx_ &&
            is_regular_member(p) &&
            p->get_sm_committed_idx() &&
            p->get_sm_committed_idx() < quick_commit_index_) {
            // If peer's SM committed index is lagging behind the
            // quick commit index, we should keep sending messages
            // to listen to the peer's SM commit progress.

            // However, if stream mode is on, and if there are
            // requests already in flight, those requests will do the job.
            // So we don't need to set `need_to_catchup` true in that case.
            bool streaming = last_streamed_log_idx > 0;
            int64_t bytes_in_flight = p->get_bytes_in_flight();
            if (streaming && bytes_in_flight > 0) {
                // No need to send.
            } else {
                need_to_catchup = true;
            }
        }
        p_tr("need to catchup peer %d: %d", p->get_id(), need_to_catchup);

    } else {
        std::lock_guard<std::mutex> guard(p->get_lock());
        ulong prev_next_log = p->get_next_log_idx();
        resp_appendix::extra_order extra_order = resp_appendix::NONE;
        if (resp.get_ctx()) {
            ptr<resp_appendix> appendix = resp_appendix::deserialize(*resp.get_ctx());
            extra_order = appendix->extra_order_;

            static timer_helper extra_order_timer(1000 * 1000, true);
            int log_lv = extra_order_timer.timeout_and_reset() ? L_INFO : L_TRACE;
            p_lv(log_lv, "received extra order: %s",
                 resp_appendix::extra_order_msg(appendix->extra_order_));
            if (extra_order == resp_appendix::NOTIFYING_SM_COMMITTED_INDEX) {
                extra_order = resp_appendix::NONE;
            }
        }

        bool current_term_log_probe =
            extra_order == resp_appendix::NONE &&
            resp.get_term() == state_->get_term();
        bool stale_term_log_probe =
            extra_order == resp_appendix::NONE &&
            resp.get_term() != state_->get_term();
        bool unknown_extra_order =
            extra_order != resp_appendix::NONE &&
            extra_order != resp_appendix::DO_NOT_REWIND &&
            extra_order != resp_appendix::COMPACTED_SNAPSHOT_BOUNDARY &&
            extra_order != resp_appendix::RECEIVING_SNAPSHOT;

        if (extra_order == resp_appendix::DO_NOT_REWIND) {
            // Application-level rejection. Keep peer progress unchanged.
            p->reset_cnt_backward_log_probe();
        } else if (extra_order == resp_appendix::COMPACTED_SNAPSHOT_BOUNDARY) {
            p->reset_cnt_backward_log_probe();
            ulong floor = p->get_next_log_idx_floor();
            ulong target = std::max(resp.get_next_idx(), floor);
            ulong max_next_idx = precommit_index_ + 1;
            ulong matched_idx = p->get_matched_idx();
            ulong last_accepted_log_idx = p->get_last_accepted_log_idx();
            if ( resp.get_term() == state_->get_term() &&
                 resp.get_next_idx() > 0 &&
                 target > matched_idx &&
                 target > last_accepted_log_idx &&
                 target <= max_next_idx ) {
                p->set_next_log_idx(target);
                p->set_next_log_idx_floor(target);
                p_in("peer %d compacted snapshot boundary: "
                     "resp next_idx %" PRIu64 ", floor %" PRIu64
                     ", target %" PRIu64,
                     p->get_id(), resp.get_next_idx(), floor, target);
            } else {
                p_wn("invalid compacted snapshot boundary from peer %d: "
                     "resp term %" PRIu64 ", my term %" PRIu64
                     ", resp next_idx %" PRIu64 ", floor %" PRIu64
                     ", target %" PRIu64 ", matched idx %" PRIu64
                     ", last accepted log idx %" PRIu64
                     ", max next_idx %" PRIu64,
                     p->get_id(), resp.get_term(), state_->get_term(),
                     resp.get_next_idx(), floor, target, matched_idx,
                     last_accepted_log_idx, max_next_idx);
            }
        } else {
            if (unknown_extra_order) {
                p->reset_cnt_backward_log_probe();
                p_wn("unknown append response extra order from peer %d: %d",
                     p->get_id(), (int)extra_order);
            }
            if (extra_order == resp_appendix::RECEIVING_SNAPSHOT) {
                p->reset_cnt_backward_log_probe();
                p->set_snapshot_sync_is_needed(true);
                p_in("peer %d was in snapshot sync mode, re-sending a snapshot",
                     p->get_id());
            }

            if (resp.get_next_idx() > 0 && prev_next_log > resp.get_next_idx()) {
                // fast move for the peer to catch up
                ulong floor = p->get_next_log_idx_floor();
                ulong target = std::max(resp.get_next_idx(), floor);
                if (target != resp.get_next_idx()) {
                    p_wn("fast-move clamped to snapshot floor: "
                         "resp next_idx %" PRIu64 ", floor %" PRIu64,
                         resp.get_next_idx(), floor);
                }
                p->set_next_log_idx(target);
                p->reset_cnt_backward_log_probe();
            } else {
                // if not, move one log backward.
                // WARNING: Make sure that `next_log_idx_` shouldn't be smaller than 0.
                if (prev_next_log) {
                    ulong floor = p->get_next_log_idx_floor();
                    if (prev_next_log - 1 >= floor) {
                        ulong new_next_log = prev_next_log - 1;
                        p->set_next_log_idx(new_next_log);
                        if (current_term_log_probe) {
                            int32 probe_cnt = p->inc_cnt_backward_log_probe();
                            p_tr("peer %d backward log probe: prev next idx %" PRIu64
                                 ", new next idx %" PRIu64 ", cnt %d",
                                 p->get_id(), prev_next_log, new_next_log, probe_cnt);
                        } else if (stale_term_log_probe) {
                            p->reset_cnt_backward_log_probe();
                            p_tr("ignore stale-term backward log probe from peer %d: "
                                 "resp term %" PRIu64 ", my term %" PRIu64,
                                 p->get_id(), resp.get_term(), state_->get_term());
                        }
                    } else {
                        p->reset_cnt_backward_log_probe();
                        p_wn("skip log rewind: next_log_idx %" PRIu64
                             " would go below snapshot floor %" PRIu64
                             ", resp next_idx %" PRIu64,
                             prev_next_log - 1, floor, resp.get_next_idx());
                    }
                } else if (current_term_log_probe || stale_term_log_probe) {
                    p->reset_cnt_backward_log_probe();
                }
            }
        }
        bool suppress = p->need_to_suppress_error();

        // To avoid verbose logs here.
        static timer_helper log_timer(500 * 1000, true);
        int log_lv = suppress ? L_INFO : L_WARN;
        if (log_lv == L_WARN) {
            if (!log_timer.timeout_and_reset()) {
                log_lv = L_TRACE;
            }
        }
        p_lv( log_lv,
              "declined append: peer %d, prev next log idx %" PRIu64 ", "
              "resp next %" PRIu64 ", new next log idx %" PRIu64
              ", my start idx: %" PRIu64 ", my last idx: %" PRIu64,
              p->get_id(), prev_next_log,
              resp.get_next_idx(), p->get_next_log_idx(),
              log_store_->start_index(), log_store_->next_slot() - 1 );

        // disable stream
        uint64_t last_streamed_log_idx = p->get_last_streamed_log_idx();
        p->reset_stream();
        if (last_streamed_log_idx) {
            p_in("stop stream mode for peer %d at idx: %" PRIu64 "",
                 p->get_id(), last_streamed_log_idx);
        }

        // busy flag was intentionally held by `handle_rpc_result()` until
        // the peer's log positions were updated; release it now, before
        // any follow-up send.
        p->consume_deferred_free(resp.get_rpc_client_id());
    }

    if ( !config_changing_ &&
         !is_leave_pending() &&
         p->get_config().is_new_joiner() ) {
        auto params = ctx_->get_params();
        uint64_t log_sync_stop_gap =
            params->log_sync_stop_gap_ ? params->log_sync_stop_gap_ : 1;
        uint64_t matched_idx = p->get_matched_idx();
        uint64_t next_slot = log_store_->next_slot();
        ptr<cluster_config> new_conf;
        ptr<srv_config> joiner;
        if (matched_idx + log_sync_stop_gap >= next_slot) {
            new_conf = clone_latest_config();
            joiner = new_conf->get_server(p->get_id());
        }
        if (joiner && joiner->is_new_joiner()) {
            p_in("peer %d is no longer a new joiner, matched index: %" PRIu64 ", "
                 "next slot: %" PRIu64 ", sync stop gap: %" PRIu64
                 ", set new joiner flag to false",
                 p->get_id(), matched_idx, next_slot, log_sync_stop_gap);

            joiner->set_new_joiner(false);

            store_config_entry(new_conf);
            request_append_entries();
            return;
        }
    }

    // NOTE:
    //   If all other followers are not responding, we may not make
    //   below condition true. In that case, we check the timeout of
    //   re-election timer in heartbeat handler, and do force resign.
    ulong p_matched_idx = p->get_matched_idx();
    if ( write_paused_ &&
         p->get_id() == next_leader_candidate_ &&
         p_matched_idx &&
         p_matched_idx == log_store_->next_slot() - 1 &&
         p->make_busy() ) {
        // NOTE:
        //   If `make_busy` fails (very unlikely to happen), next
        //   response handler (of heartbeat, append_entries ..) will
        //   retry this.
        p_in("ready to resign, server id %d, "
             "latest log index %" PRIu64 ", "
             "%" PRIu64 " us elapsed, resign now",
             next_leader_candidate_.load(),
             p_matched_idx,
             reelection_timer_.get_us());
        leader_ = -1;

        become_follower();

        // To avoid this node becomes next leader again, set timeout
        // value bigger than any others, just once at this time.
        // `become_follower` arms the election timer, and it can set the
        // timeout again itself (it switches off the slow member
        // backpressure, which updates the parameters), so the long timeout
        // is set and armed after it.
        rand_timeout_ = [this]() -> int32 {
            return this->ctx_->get_params()->election_timeout_upper_bound_ +
                   this->ctx_->get_params()->election_timeout_lower_bound_;
        };
        restart_election_timer();
        update_rand_timeout();

        // Clear live flag to avoid pre-vote rejection.
        hb_alive_ = false;

        // Send leadership takeover request to this follower.
        ptr<req_msg> req = cs_new<req_msg>
                           ( state_->get_term(),
                             msg_type::custom_notification_request,
                             id_, p->get_id(),
                             term_for_log(log_store_->next_slot() - 1),
                             log_store_->next_slot() - 1,
                             quick_commit_index_.load() );

        // Create a notification.
        ptr<custom_notification_msg> custom_noti =
            cs_new<custom_notification_msg>
            ( custom_notification_msg::leadership_takeover );

        // Wrap it using log_entry.
        ptr<log_entry> custom_noti_le =
            cs_new<log_entry>(0, custom_noti->serialize(), log_val_type::custom);

        req->log_entries().push_back(custom_noti_le);
        p->send_req(p, req, resp_handler_);
        return;
    }

    if (bs_hint < 0) {
        // If hint is a negative number, we should set `need_to_catchup`
        // to `false` to avoid sending meaningless messages continuously
        // which eats up CPU. Then the leader will send heartbeats only.
        need_to_catchup = false;
    }

    // A callback called above, such as `GotAppendEntryRespFromPeer`,
    // can resign this server inline.
    // Try to match up the logs for this peer
    if (role_ == srv_role::leader) {
        if (need_to_catchup) {
            p_db("reqeust append entries need to catchup, p %d\n",
                 (int)p->get_id());
            request_append_entries(p);
        }
        if (status_check_timer_.timeout_and_reset()) {
            check_overall_status();
        }
    }
}

uint64_t raft_server::get_current_leader_index() {
    uint64_t leader_index = precommit_index_;
    ptr<raft_params> params = ctx_->get_params();
    if (params->parallel_log_appending_) {
        // For parallel appending, take the smaller one.
        uint64_t durable_index = log_store_->last_durable_index();
        p_ts("last durable index %" PRIu64 ", precommit index %" PRIu64,
             durable_index, precommit_index_.load());
        leader_index = std::min(precommit_index_.load(), durable_index);
    }
    return leader_index;
}

ulong raft_server::get_expected_committed_log_idx() {
    std::vector<ulong> matched_indexes;
    state_machine::adjust_commit_index_params aci_params;
    matched_indexes.reserve(16);
    aci_params.peer_index_map_.reserve(16);

    // Put the index of leader itself.
    uint64_t leader_index = get_current_leader_index();
    matched_indexes.push_back( leader_index );
    aci_params.peer_index_map_[id_] = leader_index;

    for (auto& entry: peers_) {
        ptr<peer>& p = entry.second;
        aci_params.peer_index_map_[p->get_id()] = p->get_matched_idx();

        if (!is_regular_member(p)) continue;
        matched_indexes.push_back( p->get_matched_idx() );
    }
    int voting_members = get_num_voting_members();
    assert((int32)matched_indexes.size() == voting_members);

    // NOTE: Descending order.
    //       e.g.) 100 100 99 95 92
    //             => commit on 99 if `quorum_idx == 2`.
    std::sort( matched_indexes.begin(),
               matched_indexes.end(),
               std::greater<ulong>() );

    size_t quorum_idx = get_quorum_for_commit();
    ptr<raft_params> params = ctx_->get_params();

    if (ctx_->get_params()->use_full_consensus_among_healthy_members_ &&
        params->custom_commit_quorum_size_ == 0) {
        // In full consensus mode, a peer is considered unhealthy when
        //   1) it is not responding for 3 times of heartbeat interval, or
        //   2) its last log index is smaller (older) than
        //      the current committed log index - max batch size.
        //
        // WARNING: If custom quorum size is set, we should prioritize
        //          the custom quorum size over full consensus mode.

        int32_t allowed_interval =
            params->heart_beat_interval_ *
            raft_server::raft_limits_.full_consensus_leader_limit_;;
        uint64_t allowed_log_index =
            quick_commit_index_ > (uint64_t)params->max_append_size_
            ? quick_commit_index_ - params->max_append_size_
            : 0;

        size_t not_responding_peers =
            get_not_responding_peers_count(allowed_interval, allowed_log_index);

        if (not_responding_peers < voting_members - quorum_idx) {
            // If full consensus option is on, commit should be
            // agreed by all healthy members, and the number of
            // aggreed members should be bigger than regular quorum size.
            size_t prev_quorum_idx = quorum_idx;
            quorum_idx = voting_members - not_responding_peers - 1;
            p_tr( "full consensus mode: %zu peers are not responding out of %d, "
                  "adjust quorum idx %zu -> %zu",
                  not_responding_peers, voting_members,
                  prev_quorum_idx, quorum_idx );
        } else {
            // Majority of voting members are not responding.
            // We should not commit anything (regardless of full consensus mode).
            p_tr( "full consensus mode, but %zu peers are not responding, "
                  "required quorum size %zu/%d",
                  not_responding_peers, quorum_idx + 1, voting_members );
        }
    }

    if (l_ && l_->get_level() >= 7) {
        std::string tmp_str = "[";
        for (size_t ii = 0; ii < matched_indexes.size(); ++ii) {
            tmp_str += std::to_string(matched_indexes[ii]);
            if (ii == quorum_idx) {
                tmp_str += "] ";
            } else {
                tmp_str += " ";
            }
        }
        p_ts("quorum idx %zu, %s", quorum_idx, tmp_str.c_str());
    }

    aci_params.current_commit_index_ = quick_commit_index_;
    aci_params.expected_commit_index_ =
        apply_slow_member_backpressure(matched_indexes[quorum_idx]);
    uint64_t adjusted_commit_index = state_machine_->adjust_commit_index(aci_params);
    if (aci_params.expected_commit_index_ != adjusted_commit_index) {
        p_tr( "commit index adjusted: %" PRIu64 " -> %" PRIu64,
              aci_params.expected_commit_index_, adjusted_commit_index );
    }
    return adjusted_commit_index;
}

uint64_t raft_server::apply_slow_member_backpressure(uint64_t expected_commit_index) {
    ptr<raft_params> params = ctx_->get_params();
    if (!params->slow_member_backpressure_enabled_) {
        return expected_commit_index;
    }

    if (params->custom_commit_quorum_size_) {
        // The quorum size is overridden on purpose, for example in recovery
        // mode. Waiting for every member would work against that.
        return expected_commit_index;
    }

    // How long a member may make no progress at all and still be waited for.
    // `0` means the leader waits for as long as it can reach the member.
    int32 no_progress_timeout = params->slow_member_backpressure_no_progress_timeout_;
    uint64_t clamped_commit_index = expected_commit_index;
    int32 slowest_member = -1;
    bool slowest_is_receiving_snapshot = false;

    for (auto& entry: peers_) {
        ptr<peer>& pp = entry.second;
        if (!is_regular_member(pp)) continue;

        // Read the snapshot context before `matched_idx`, so that an install
        // finishing in between is seen as the position it produced rather
        // than as the reset value it replaced.
        bool receiving_snapshot = pp->get_snapshot_sync_ctx() != nullptr;
        uint64_t matched_idx = pp->get_matched_idx();

        // Waiting for a member only helps if waiting can still get it
        // anywhere. The leader stops waiting for a member when:
        //   - its last request failed, so it cannot be reached at all. The
        //     idle time below does not show this on its own: a member that
        //     has just stopped still looks busy until the timeout passes.
        //   - it made no progress within the no progress timeout.
        //   - the leader does not know where it stands: it has not answered
        //     at all yet on a new connection, and no snapshot is on its way
        //     to it either.
        //   - it is out of the leader's log range, so the leader has nothing
        //     left to send it. Such a member answers the warning it is sent,
        //     which keeps the idle time low, but no amount of waiting
        //     recovers it.
        //
        // The response timer is reset only by an accepted response, and an
        // accepted response means the member took log entries or saved a
        // snapshot object, so the idle time measures progress rather than
        // reachability. That is why a member receiving a snapshot is waited
        // for: it keeps making progress, one object at a time. The transfer
        // is no faster for waiting, but the log stops growing, so the member
        // does not have to catch up on everything written during it and then
        // need another snapshot.
        uint64_t idle_ms = pp->get_resp_timer_us() / 1000;
        bool making_progress = !no_progress_timeout ||
                               idle_ms <= (uint64_t)no_progress_timeout;
        bool position_is_known = matched_idx || receiving_snapshot;
        bool can_be_reached = !pp->get_rpc_errs() && making_progress &&
                              position_is_known && !pp->is_out_of_log_range();

        p_tr("backpressure: peer %d matched %" PRIu64 ", idle %" PRIu64 " ms, "
             "no progress timeout %d ms, rpc errors %d, snapshot %s, "
             "out of log range %s, can be reached %s",
             pp->get_id(), matched_idx, idle_ms, no_progress_timeout,
             pp->get_rpc_errs(),
             receiving_snapshot ? "YES" : "NO",
             pp->is_out_of_log_range() ? "YES" : "NO",
             can_be_reached ? "YES" : "NO");

        if (!can_be_reached) continue;

        // `matched_idx` is reset to zero when the connection to a member is
        // remade, and written again only once an install completes, so a
        // member that reconnected and now receives a snapshot reports no
        // position for the whole transfer. Zero is not a position, it means
        // the member holds nothing of the log yet, so hold where the leader
        // already is: that is as far as waiting for it can go.
        uint64_t member_bound = (receiving_snapshot && !matched_idx)
                                ? quick_commit_index_.load()
                                : matched_idx;

        if (member_bound < clamped_commit_index) {
            clamped_commit_index = member_bound;
            slowest_member = pp->get_id();
            slowest_is_receiving_snapshot = receiving_snapshot && !matched_idx;
        }
    }

    // The leader waits for as long as an operator leaves the backpressure on,
    // so writing a message on every batch would flood the log.
    if (slowest_member >= 0 &&
        slow_member_backpressure_log_timer_.timeout_and_reset()) {
        uint64_t last_log_idx = log_store_->next_slot() - 1;
        uint64_t behind = last_log_idx > clamped_commit_index
                          ? last_log_idx - clamped_commit_index : 0;
        if (slowest_is_receiving_snapshot) {
            // The member reports no log index at all until the install
            // finishes, so there is nothing to name but where it is held.
            p_in("slow member backpressure: waiting for peer %d to receive a "
                 "snapshot, holding the commit index at %" PRIu64 ", "
                 "%" PRIu64 " entries behind the log tail; without it the "
                 "quorum would commit up to %" PRIu64,
                 slowest_member, clamped_commit_index, behind,
                 expected_commit_index);
        } else {
            p_in("slow member backpressure: waiting for peer %d at log index "
                 "%" PRIu64 ", %" PRIu64 " entries behind the log tail; without it "
                 "the quorum would commit up to %" PRIu64,
                 slowest_member, clamped_commit_index, behind,
                 expected_commit_index);
        }
    }

    // A member can be behind the commit index, and one receiving a snapshot
    // always is, so this can return less than the current commit index.
    // `commit` ignores anything that does not move it forward, so the most
    // backpressure can do is freeze the commit index where it is.
    return clamped_commit_index;
}

void raft_server::notify_log_append_completion(bool ok) {
    if (stopping_) {
        // Send errors for pending async append_entries requests.
        fail_pending_follower_resps(cmd_result_code::CANCELLED);
        return;
    }

    if (!ok) {
        // If log appending fails for follower, there is no way to proceed it.
        // We should stop the server immediately.
        p_ft("log appending failed, stop this server");
        stopping_ = true;
        ctx_->state_mgr_->system_exit(N21_log_flush_failed);
        return;
    }

    ptr<raft_params> params = ctx_->get_params();
    if (params->parallel_log_appending_) {
        // Send responses for pipelined append_entries requests whose
        // entries are now durable, whatever the role: a follower that
        // became leader still owes them.
        std::vector<std::pair<ptr<cmd_result<ptr<buffer>>>, cmd_result_code>> resps;
        {
            auto_lock(pending_follower_resps_lock_);
            if (!pending_follower_resps_.empty()) {
                uint64_t durable_idx = log_store_->last_durable_index();
                while ( !pending_follower_resps_.empty() &&
                        pending_follower_resps_.front().last_entry_idx <= durable_idx ) {
                    pending_follower_resp& entry = pending_follower_resps_.front();

                    // Redundant check that the entries that became durable are the ones we wrote.
                    ulong term_in_log_store = log_store_->term_at(entry.last_entry_idx);
                    if (entry.last_entry_term == 0 || term_in_log_store == entry.last_entry_term) {
                        resps.emplace_back(std::move(entry.promise), cmd_result_code::OK);
                    } else {
                        // This should be impossible because we clear pending_follower_resps_
                        // when doing log_store_ rollback.
                        p_er( "term mismatch in async append_entries: "
                              "appended entry with idx %" PRIu64 " "
                              "term %" PRIu64 ", durable entry has "
                              "term %" PRIu64,
                              entry.last_entry_idx,
                              entry.last_entry_term,
                              term_in_log_store);
                        resps.emplace_back(std::move(entry.promise), cmd_result_code::TERM_MISMATCH);
                    }
                    pending_follower_resps_.pop_front();
                }
            }
        }

        ptr<buffer> empty_buf;
        ptr<std::exception> no_err;
        for (auto& p: resps) {
            p.first->set_result(empty_buf, no_err, p.second);
        }
    }

    if (role_ == srv_role::leader) {
        recur_lock(lock_);
        // The role can change while waiting for `lock_`.
        if (role_ == srv_role::leader) {
            // Leader: commit the log and send append_entries request, if needed.
            uint64_t prev_committed_index = quick_commit_index_.load();
            uint64_t committed_index = get_expected_committed_log_idx();
            commit( committed_index );

            if (quick_commit_index_ > prev_committed_index) {
                // Commit index has been changed as a result of log appending.
                // Send replication messages.
                request_append_entries_for_all();
            }
        }
    }

    // Wake the blocking-path waiter in `handle_append_entries`.
    // No-op if nothing waits.
    ea_follower_log_append_->invoke();
}

} // namespace nuraft;
