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

#ifndef _PEER_HXX_
#define _PEER_HXX_

#include "context.hxx"
#include "delayed_task_scheduler.hxx"
#include "internal_timer.hxx"
#include "timer_task.hxx"
#include "rpc_cli_factory.hxx"
#include "snapshot_sync_ctx.hxx"
#include "srv_config.hxx"

#include <atomic>
#include <cassert>

namespace nuraft {

/**
 * Rate limit of the "skipped sending" warnings of a peer. Times are
 * `timer_helper::get_timeofday_us()` (steady clock).
 *
 * At most `limit` warnings are logged per window of `window_ms` (0: the
 * window never ends). When the budget runs out, one "too verbose" line is
 * logged, at most once per window, and the peer stays suppressed until a
 * fast reply. A new window refills the budget and keeps the suppression.
 */
class long_pause_log {
public:
    enum class verdict {
        // Log the warning.
        WARN,
        // Log that the warnings are suppressed from now.
        SUPPRESS,
        // Log nothing.
        SILENT,
    };

    long_pause_log()
        : warnings_(0)
        , window_start_us_(0)
        , suppressed_since_us_(0)
        , suppressed_(false)
        {}

    // A fresh budget and no suppression, with a window from `now_us`.
    void restart(uint64_t now_us) {
        warnings_ = 0;
        window_start_us_ = now_us;
        suppressed_ = false;
    }

    // What to log for a pause longer than the heartbeat interval.
    verdict on_pause(uint64_t now_us, int32 limit, uint64_t window_ms) {
        if ( window_ms > 0 &&
             ( now_us - window_start_us_ ) / 1000 >= window_ms ) {
            // A new window: a fresh budget, the suppression stays.
            warnings_ = 0;
            window_start_us_ = now_us;
        }
        if (warnings_ < limit) {
            warnings_.fetch_add(1);
            return verdict::WARN;
        }
        if ( limit > 0 &&
             !suppressed_ &&
             suppressed_since_us_ <= window_start_us_ ) {
            // Reported once per window: a new episode in the same
            // window has no budget left and stays silent.
            suppressed_since_us_ = now_us;
            suppressed_ = true;
            return verdict::SUPPRESS;
        }
        return verdict::SILENT;
    }

    bool is_suppressed() const { return suppressed_; }

    // Ends the suppression after a fast reply. Returns how long it lasted,
    // in ms.
    uint64_t end_suppression(uint64_t now_us) {
        suppressed_ = false;
        return ( now_us - suppressed_since_us_ ) / 1000;
    }

    // Number of warnings logged in the current window.
    int32 warnings() const { return warnings_; }

    // Moves the start of the current window, for tests.
    void set_window_start_us(uint64_t v) { window_start_us_ = v; }

private:
    std::atomic<int32> warnings_;
    std::atomic<uint64_t> window_start_us_;

    // When the budget ran out. It stays after `suppressed_` is cleared.
    std::atomic<uint64_t> suppressed_since_us_;

    // `true` from the moment the budget ran out until a fast reply.
    std::atomic<bool> suppressed_;
};

class snapshot;
class peer {
public:
    peer( ptr<srv_config>& config,
          const context& ctx,
          timer_task<int32>::executor& hb_exec,
          ptr<logger>& logger )
        : config_(config)
        , scheduler_(ctx.scheduler_)
        , rpc_( ctx.rpc_cli_factory_->create_client(config->get_endpoint()) )
        , current_hb_interval_( ctx.get_params()->heart_beat_interval_ )
        , hb_interval_( ctx.get_params()->heart_beat_interval_ )
        , rpc_backoff_( ctx.get_params()->rpc_failure_backoff_ )
        , max_hb_interval_( ctx.get_params()->max_hb_interval() )
        , next_log_idx_(0)
        , last_accepted_log_idx_(0)
        , sm_committed_idx_(0)
        , reported_config_idx_(0)
        , config_report_rpc_id_(0)
        , next_batch_size_hint_in_bytes_(0)
        , matched_idx_(0)
        , next_log_idx_floor_(0)
        , busy_flag_(false)
        , deferred_free_rpc_id_(0)
        , pending_commit_flag_(false)
        , hb_enabled_(false)
        , hb_task_( cs_new< timer_task<int32>,
                            timer_task<int32>::executor&,
                            int32 >
                          ( hb_exec, config->get_id(),
                            timer_task_type::heartbeat_timer ) )
        , snp_sync_ctx_(nullptr)
        , lock_()
        , rpc_errs_(0)
        , stale_rpc_responses_(0)
        , other_server_responses_(0)
        , last_sent_idx_(0)
        , cnt_not_applied_(0)
        , cnt_backward_log_probe_(0)
        , leave_requested_(false)
        , hb_cnt_since_leave_(0)
        , hb_cnt_since_removal_(0)
        , reconn_scheduled_(false)
        , reconn_backoff_(0)
        , suppress_following_error_(false)
        , abandoned_(false)
        , lost_by_leader_(false)
        , rsv_msg_(nullptr)
        , rsv_msg_handler_(nullptr)
        , last_streamed_log_idx_(0)
        , bytes_in_flight_(0)
        , snapshot_sync_is_needed_(false)
        , out_of_log_range_(false)
        , self_mark_down_(false)
        , l_(logger)
    {
        reset_ls_timer();
        reset_resp_timer();
        reset_active_timer();
        long_pause_.restart(timer_helper::get_timeofday_us());
    }

    __nocopy__(peer);

public:
    int32 get_id() const {
        std::lock_guard<std::mutex> lock(config_mutex_);
        return config_->get_id();
    }

    const std::string& get_endpoint() const {
        std::lock_guard<std::mutex> lock(config_mutex_);
        return config_->get_endpoint();
    }

    bool is_learner() const {
        std::lock_guard<std::mutex> lock(config_mutex_);
        return config_->is_learner();
    }

    bool is_new_joiner() const {
        return config_->is_new_joiner();
    }

    const srv_config& get_config() {
        std::lock_guard<std::mutex> lock(config_mutex_);
        return *config_;
    }

    void set_config(ptr<srv_config> new_config) {
        std::lock_guard<std::mutex> lock(config_mutex_);
        config_ = new_config;
    }

    ptr<delayed_task>& get_hb_task() {
        return hb_task_;
    }

    std::mutex& get_lock() {
        return lock_;
    }

    int32 get_current_hb_interval() const {
        return current_hb_interval_;
    }

    bool make_busy() {
        bool f = false;
        return busy_flag_.compare_exchange_strong(f, true);
    }

    bool is_busy() {
        return busy_flag_;
    }

    void set_free() {
        busy_flag_.store(false);
    }

    bool is_hb_enabled() const {
        return hb_enabled_;
    }

    void enable_hb(bool enable) {
        if (abandoned_) return;

        hb_enabled_ = enable;
        if (!enable) {
            scheduler_->cancel(hb_task_);
        }
    }

    ulong get_next_log_idx() const {
        return next_log_idx_;
    }

    void set_next_log_idx(ulong idx) {
        next_log_idx_ = idx;
    }

    ulong get_next_log_idx_floor() const {
        return next_log_idx_floor_;
    }

    void set_next_log_idx_floor(ulong idx) {
        next_log_idx_floor_ = idx;
    }

    uint64_t get_last_accepted_log_idx() const {
        return last_accepted_log_idx_;
    }

    void set_last_accepted_log_idx(uint64_t to) {
        last_accepted_log_idx_ = to;
    }

    uint64_t get_sm_committed_idx() const {
        return sm_committed_idx_;
    }

    void set_sm_committed_idx(uint64_t to) {
        sm_committed_idx_ = to;
    }

    // The config log index that this peer last reported, or 0. A report
    // holds only for the RPC client that delivered it: a peer that
    // reconnects may have restarted without the snapshot receiver exclusion.
    uint64_t get_reported_config_idx() {
        std::lock_guard<std::mutex> l(rpc_protector_);
        uint64_t rpc_client_id = config_report_rpc_id_;
        if (!rpc_client_id || !rpc_ || rpc_->get_id() != rpc_client_id) {
            return 0;
        }
        return reported_config_idx_;
    }

    void set_config_report(uint64_t rpc_client_id, uint64_t config_idx) {
        reported_config_idx_ = config_idx;
        config_report_rpc_id_ = rpc_client_id;
    }

    int64 get_next_batch_size_hint_in_bytes() const {
        return next_batch_size_hint_in_bytes_;
    }

    void set_next_batch_size_hint_in_bytes(int64 batch_size) {
        next_batch_size_hint_in_bytes_ = batch_size;
    }

    ulong get_matched_idx() const {
        return matched_idx_;
    }

    void set_matched_idx(ulong idx) {
        matched_idx_ = idx;
    }

    void set_pending_commit() {
        pending_commit_flag_.store(true);
    }

    bool clear_pending_commit() {
        bool t = true;
        return pending_commit_flag_.compare_exchange_strong(t, false);
    }

    void set_snapshot_in_sync(const ptr<snapshot>& s,
                              ulong timeout_ms = 10 * 1000) {
        std::lock_guard<std::mutex> l(snp_sync_ctx_lock_);
        if (s == nilptr) {
            snp_sync_ctx_.reset();
        }
        else {
            snp_sync_ctx_ = cs_new<snapshot_sync_ctx>(s, get_id(), timeout_ms);
        }
    }

    ptr<snapshot_sync_ctx> get_snapshot_sync_ctx() const {
        std::lock_guard<std::mutex> l(snp_sync_ctx_lock_);
        return snp_sync_ctx_;
    }

    void slow_down_hb() {
        current_hb_interval_ =
            std::min(max_hb_interval_, current_hb_interval_ + rpc_backoff_);
    }

    void resume_hb_speed() {
        current_hb_interval_ = hb_interval_;
    }

    void set_hb_interval(int32 new_interval) {
        hb_interval_ = new_interval;
    }

    // A non-zero `timeout_ms` bounds the connection, the send and the read
    // of the response.
    void send_req(ptr<peer> myself,
                  ptr<req_msg>& req,
                  rpc_handler& handler,
                  bool streaming = false,
                  uint64_t timeout_ms = 0);

    void shutdown();

    void reopen(context& ctx, timer_task<int32>::executor& hb_exec);

    bool is_abandoned() const { return abandoned_; }

    // Time that sent the last request.
    void reset_ls_timer()       { last_sent_timer_.reset(); }
    uint64_t get_ls_timer_us()  { return last_sent_timer_.get_us(); }

    // Time that got last successful response.
    void reset_resp_timer()         { last_resp_timer_.reset(); }
    uint64_t get_resp_timer_us()    { return last_resp_timer_.get_us(); }

    // Time of the last network activity from peer (including failure).
    void reset_active_timer()       { last_active_timer_.reset(); }
    uint64_t get_active_timer_us()  { return last_active_timer_.get_us(); }

    long_pause_log& long_pause() { return long_pause_; }
    const long_pause_log& long_pause() const { return long_pause_; }

    bool recreate_rpc(ptr<srv_config>& config,
                      context& ctx,
                      bool force = false);

    bool is_current_rpc(uint64_t rpc_client_id);

    void reset_rpc() {
        std::lock_guard<std::mutex> l(rpc_protector_);
        rpc_.reset();
    }

    // Closes the RPC client `rpc_client_id` if it is still the current one,
    // as an RPC error does, so the next request connects again.
    void close_rpc(uint64_t rpc_client_id);

    void reset_rpc_errs()   { rpc_errs_ = 0; }
    void inc_rpc_errs()     { rpc_errs_.fetch_add(1); }
    int32 get_rpc_errs()    { return rpc_errs_; }

    void reset_stale_rpc_responses()    { stale_rpc_responses_ = 0; }
    int32_t inc_stale_rpc_responses()   { return stale_rpc_responses_.fetch_add(1); }
    int32_t get_stale_rpc_responses()   { return stale_rpc_responses_; }

    void reset_other_server_responses()     { other_server_responses_ = 0; }
    int32_t inc_other_server_responses()    { return other_server_responses_.fetch_add(1); }

    void set_last_sent_idx(ulong to)    { last_sent_idx_ = to; }
    ulong get_last_sent_idx() const     { return last_sent_idx_.load(); }

    void reset_cnt_not_applied()        { cnt_not_applied_ = 0; }
    int32 inc_cnt_not_applied()         { cnt_not_applied_++;
                                          return cnt_not_applied_; }
    int32 get_cnt_not_applied() const   { return cnt_not_applied_; }

    void reset_cnt_backward_log_probe()       { cnt_backward_log_probe_ = 0; }
    int32 inc_cnt_backward_log_probe()        { return cnt_backward_log_probe_.fetch_add(1) + 1; }
    int32 get_cnt_backward_log_probe() const  { return cnt_backward_log_probe_; }

    void set_leave_flag()           { leave_requested_= true; }
    void reset_leave_flag()         { leave_requested_ = false; }
    bool is_leave_flag_set() const  { return leave_requested_.load(); }

    void inc_hb_cnt_since_leave()           { hb_cnt_since_leave_.fetch_add(1); }
    void reset_hb_cnt_since_leave()         { hb_cnt_since_leave_ = 0; }
    int32 get_hb_cnt_since_leave() const    { return hb_cnt_since_leave_; }

    void inc_hb_cnt_since_removal()         { hb_cnt_since_removal_.fetch_add(1); }
    void reset_hb_cnt_since_removal()       { hb_cnt_since_removal_ = 0; }
    int32 get_hb_cnt_since_removal() const  { return hb_cnt_since_removal_; }

    void schedule_reconnection() {
        reconn_timer_.set_duration_sec(3);
        reconn_timer_.reset();
        reconn_scheduled_ = true;
    }
    void clear_reconnection()   { reconn_scheduled_ = false; }
    bool need_to_reconnect() {
        if (abandoned_) return false;

        if (reconn_scheduled_ && reconn_timer_.timeout()) {
            return true;
        }
        {   std::lock_guard<std::mutex> l(rpc_protector_);
            if (!rpc_.get()) {
                return true;
            }
        }
        return false;
    }

    void set_suppress_following_error() { suppress_following_error_ = true; }
    bool need_to_suppress_error() {
        bool exp = true, desired = false;
        return suppress_following_error_.compare_exchange_strong(exp, desired);
    }

    void set_rsv_msg(const ptr<req_msg>& m, const rpc_handler& h) {
        rsv_msg_ = m;
        rsv_msg_handler_ = h;
    }

    ptr<req_msg> get_rsv_msg() const { return rsv_msg_; }
    rpc_handler get_rsv_msg_handler() const { return rsv_msg_handler_; }

    ulong get_last_streamed_log_idx() {
        return last_streamed_log_idx_.load();
    }

    void set_last_streamed_log_idx(ulong expected, ulong idx) {
        last_streamed_log_idx_.compare_exchange_strong(expected, idx);
    }

    void reset_stream() {
        last_streamed_log_idx_.store(0);
    }

    int64_t get_bytes_in_flight() {
        return bytes_in_flight_.load();
    }

    void bytes_in_flight_add(size_t req_size_bytes) {
        bytes_in_flight_.fetch_add(req_size_bytes);
    }

    void bytes_in_flight_sub(size_t req_size_bytes) {
        bytes_in_flight_.fetch_sub(req_size_bytes);
        assert(bytes_in_flight_ >= 0);
    }

    void reset_bytes_in_flight() {
        bytes_in_flight_.store(0);
    }

    void try_set_free(msg_type type, bool streaming);

    /**
     * For a non-streamed `append_entries_request`, the busy flag
     * (`busy_flag_`) must not be released before this peer's
     * `next_log_idx_` / `matched_idx_` have actually been advanced
     * from the response, i.e. before
     * `raft_server::handle_append_entries_resp()` has updated them
     * under `lock_`.
     *
     * If the flag were freed earlier (as `try_set_free()` does for
     * every other response type, right after the RPC callback fires),
     * a concurrent `raft_server::request_append_entries()` call for
     * the same peer (e.g. from the commit path, which fires hundreds
     * of times per second) can win `make_busy()` while `next_log_idx_`
     * is still stale, and build a duplicate append_entries request
     * that re-reads the just-served log range from the log store --
     * an expensive redundant read (and network send), especially with
     * changelog read-ahead enabled.
     *
     * To avoid that, `peer::handle_rpc_result()` records the originating RPC
     * client instead of calling `try_set_free()` for this one case,
     * transferring free-ownership of the busy flag to
     * `raft_server::handle_append_entries_resp()`. That function calls
     * `consume_deferred_free()` right after updating the peer's log
     * positions in the accepted case, and again after adjusting them
     * in the declined case.
     *
     * As a safety net for response types / early-return paths in
     * `handle_append_entries_resp()` that never reach a
     * `consume_deferred_free()` call (e.g. a response from an already
     * removed peer, or a peer that just finished catching up right
     * before being removed), `handle_rpc_result()` also calls
     * `consume_deferred_free()` itself, right after delivering the
     * response. That call is a no-op if the flag has already been
     * consumed, which is the common case.
     */
    // Retained for callers that consume the deferred release immediately on
    // the current client. RPC callbacks use the ID-aware overload below.
    void mark_deferred_free() {
        std::lock_guard<std::mutex> l(rpc_protector_);
        deferred_free_rpc_id_ = rpc_ ? rpc_->get_id() : 0;
    }

    bool consume_deferred_free() {
        std::lock_guard<std::mutex> l(rpc_protector_);
        uint64_t rpc_client_id = rpc_ ? rpc_->get_id() : 0;
        if (deferred_free_rpc_id_ &&
            deferred_free_rpc_id_ == rpc_client_id) {
            deferred_free_rpc_id_ = 0;
            set_free();
            return true;
        }
        return false;
    }

    bool consume_deferred_free(uint64_t rpc_client_id) {
        std::lock_guard<std::mutex> l(rpc_protector_);
        if (deferred_free_rpc_id_ &&
            deferred_free_rpc_id_ == rpc_client_id) {
            deferred_free_rpc_id_ = 0;
            set_free();
            return true;
        }
        return false;
    }

    bool is_lost() const { return lost_by_leader_; }
    void set_lost() { lost_by_leader_ = true; }
    void set_recovered() { lost_by_leader_ = false; }

    void set_snapshot_sync_is_needed(bool to) {
        snapshot_sync_is_needed_ = to;
    }
    bool is_snapshot_sync_needed() const {
        return snapshot_sync_is_needed_;
    }

    void set_out_of_log_range(bool to) {
        out_of_log_range_ = to;
    }
    bool is_out_of_log_range() const {
        return out_of_log_range_;
    }

    bool is_self_mark_down() const {
        return self_mark_down_;
    }
    bool set_self_mark_down(bool to) {
        bool old = self_mark_down_;
        if (old != to) {
            self_mark_down_ = to;
        }
        return old;
    }

private:
    friend class raft_server_handler;

    void handle_rpc_result(ptr<peer> myself,
                           uint64_t my_rpc_client_id,
                           ptr<req_msg>& req,
                           ptr<rpc_result>& pending_result,
                           bool streaming,
                           size_t req_size_bytes,
                           uint64_t req_send_time_us,
                           ptr<resp_msg>& resp,
                           ptr<rpc_exception>& err);

    // Requires `rpc_protector_`.
    void close_rpc_locked();

    /**
     * Information (config) of this server.
     */
    ptr<srv_config> config_;

    mutable std::mutex config_mutex_;

    /**
     * Heartbeat scheduler for this server.
     */
    ptr<delayed_task_scheduler> scheduler_;

    /**
     * RPC client to this server.
     */
    ptr<rpc_client> rpc_;

    /**
     * Guard of `rpc_`.
     */
    std::mutex rpc_protector_;

    /**
     * Current heartbeat interval after adding back-off.
     */
    std::atomic<int32> current_hb_interval_;

    /**
     * Original heartbeat interval.
     */
    int32 hb_interval_;

    /**
     * RPC backoff.
     */
    int32 rpc_backoff_;

    /**
     * Upper limit of heartbeat interval.
     */
    int32 max_hb_interval_;

    /**
     * Next log index of this server.
     */
    std::atomic<ulong> next_log_idx_;

    /**
     * The last log index accepted by this server.
     */
    std::atomic<uint64_t> last_accepted_log_idx_;

    /**
     * The committed log index of the state machine of this peer.
     */
    std::atomic<uint64_t> sm_committed_idx_;

    /**
     * Log index of the config of this peer, as its last report says.
     */
    std::atomic<uint64_t> reported_config_idx_;

    /**
     * ID of the RPC client that delivered the last report of this peer,
     * if that report has its config log index, or zero.
     */
    std::atomic<uint64_t> config_report_rpc_id_;

    /**
     * Hint of the next log batch size in bytes.
     */
    std::atomic<int64> next_batch_size_hint_in_bytes_;

    /**
     * The last log index whose term matches up with the leader.
     */
    ulong matched_idx_;

    /**
     * Floor for `next_log_idx_`, set after successful snapshot sync.
     * Prevents stale RPC responses from rewinding `next_log_idx_`
     * below the snapshot-established position.
     */
    ulong next_log_idx_floor_;

    /**
     * `true` if we sent message to this server and waiting for
     * the response.
     */
    std::atomic<bool> busy_flag_;

    /**
     * RPC client ID that owns the deferred release of `busy_flag_` for an
     * in-flight non-streamed `append_entries_request`, or zero if none.
     * Access is protected by `rpc_protector_`; an old callback must not
     * release busy for a request sent on a newer client.
     */
    uint64_t deferred_free_rpc_id_;

    /**
     * `true` if we need to send follow-up request immediately
     * for commiting logs.
     */
    std::atomic<bool> pending_commit_flag_;

    /**
     * `true` if heartbeat is enabled.
     */
    bool hb_enabled_;

    /**
     * Heartbeat task.
     */
    ptr<delayed_task> hb_task_;

    /**
     * Snapshot context if snapshot transmission is in progress.
     */
    ptr<snapshot_sync_ctx> snp_sync_ctx_;

    /**
     * Lock for `snp_sync_ctx_`.
     */
    mutable std::mutex snp_sync_ctx_lock_;

    /**
     * Lock for this peer.
     */
    std::mutex lock_;

    // --- For tracking long pause ---
    /**
     * Timestamp when the last request was sent.
     */
    timer_helper last_sent_timer_;

    /**
     * Timestamp when the last (successful) response was received.
     */
    timer_helper last_resp_timer_;

    /**
     * Timestamp when the last active network activity was detected.
     */
    timer_helper last_active_timer_;

    /**
     * Rate limit of the "skipped sending" warnings.
     */
    long_pause_log long_pause_;

    /**
     * For tracking RPC error.
     */
    std::atomic<int32> rpc_errs_;

    /**
     * For tracking stale RPC responses from the old client.
     */
    std::atomic<int32> stale_rpc_responses_;

    /**
     * For tracking responses from a server of another ID at this endpoint.
     */
    std::atomic<int32> other_server_responses_;

    /**
     * Start log index of the last sent append entries request.
     */
    std::atomic<ulong> last_sent_idx_;

    /**
     * Number of count where start log index is the same as previous.
     */
    std::atomic<int32> cnt_not_applied_;

    /**
     * Number of consecutive rejected append responses that moved
     * `next_log_idx_` one step backward while probing for a matching log.
     */
    std::atomic<int32> cnt_backward_log_probe_;

    /**
     * `true` if this leadership is removing this peer: it sent the leave
     * request, or it took over a removal config of an earlier leader.
     */
    std::atomic<bool> leave_requested_;

    /**
     * Number of HB timeouts since the leave request. Once the removal config
     * of this peer is committed, since that commit or its last progress.
     */
    std::atomic<int32> hb_cnt_since_leave_;

    /**
     * Number of HB timeouts since the removal config of this peer was
     * committed.
     */
    std::atomic<int32> hb_cnt_since_removal_;

    /**
     * For re-connection.
     */
    std::atomic<bool> reconn_scheduled_;

    /**
     * Back-off timer to avoid superfluous reconnection.
     */
    timer_helper reconn_timer_;

    /**
     * For exp backoff of reconnection.
     */
    timer_helper reconn_backoff_;

    /**
     * If `true`, we will lower the log level of the RPC error
     * from this server.
     */
    std::atomic<bool> suppress_following_error_;

    /**
     * if `true`, this peer is removed and shut down.
     * All operations on this peer should be rejected.
     */
    std::atomic<bool> abandoned_;

    /**
     * If `true`, this peer is considered unresponsive
     * and treated as if it has been lost.
     */
    std::atomic<bool> lost_by_leader_;

    /**
     * Reserved message that should be sent next time.
     */
    ptr<req_msg> rsv_msg_;

    /**
     * Handler for reserved message.
     */
    rpc_handler rsv_msg_handler_;

    /**
     * Last log index sent in stream mode.
     */
    std::atomic<ulong> last_streamed_log_idx_;

    /**
     * Current bytes of in-flight append entry requests.
     */
    std::atomic<int64_t> bytes_in_flight_;

    /**
     * Set to `true` if this peer was in the middle of receiving snapshot,
     * but received a normal request. In such a case, even though
     * `next_log_idx_` is within the range, we should send a snapshot.
     */
    std::atomic<bool> snapshot_sync_is_needed_;

    /**
     * Set to `true` when the leader found that it can send this peer neither
     * the log entries it needs nor a snapshot, and warned it that it is out
     * of the leader's log range. Such a peer cannot be recovered by
     * replication at all, so anything that waits for peers to catch up has to
     * leave it out. Cleared as soon as the leader can serve it again.
     */
    std::atomic<bool> out_of_log_range_;

    /**
     * If `true`, this peer marks itself down.
     */
    std::atomic<bool> self_mark_down_;


    /**
     * Logger instance.
     */
    ptr<logger> l_;
};

}

#endif //_PEER_HXX_
