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

#ifndef _RAFT_SERVER_HXX_
#define _RAFT_SERVER_HXX_

#include "async.hxx"
#include "callback.hxx"
#include "internal_timer.hxx"
#include "log_store.hxx"
#include "snapshot_sync_req.hxx"
#include "rpc_cli.hxx"
#include "srv_config.hxx"
#include "srv_role.hxx"
#include "srv_state.hxx"
#include "timer_task.hxx"
#include "thread.hxx"

#include <list>
#include <deque>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <unordered_map>
#include <unordered_set>

namespace nuraft {

using CbReturnCode = cb_func::ReturnCode;

class client_req_stream;
class cluster_config;
class custom_notification_msg;
class delayed_task_scheduler;
class global_mgr;
class EventAwaiter;
class logger;
class peer;
class rpc_client;
class raft_server_handler;
class req_msg;
class resp_msg;
class rpc_exception;
class snapshot_sync_ctx;
class state_machine;
class state_mgr;
struct context;
struct raft_params;
class raft_server : public std::enable_shared_from_this<raft_server> {
    friend class nuraft_global_mgr;
    friend class raft_server_handler;
    friend class snapshot_io_mgr;
public:
    struct init_options {
        init_options()
            : skip_initial_election_timeout_(false)
            , start_server_in_constructor_(true)
            , test_mode_flag_(false)
            {}

        init_options(bool skip_initial_election_timeout,
                     bool start_server_in_constructor,
                     bool test_mode_flag)
            : skip_initial_election_timeout_(skip_initial_election_timeout)
            , start_server_in_constructor_(start_server_in_constructor)
            , test_mode_flag_(test_mode_flag)
            {}

        /**
         * If `true`, the election timer will not be initiated
         * automatically, so that this node will never trigger
         * leader election until it gets the first heartbeat
         * from any valid leader.
         *
         * Purpose: to avoid becoming leader when there is only one
         *          node in the cluster.
         */
        bool skip_initial_election_timeout_;

        /**
         * Callback function for hooking the operation.
         */
        cb_func::func_type raft_callback_;

        /**
         * Option for compatiblity. Starts background commit and append threads
         * in constructor. Initialize election timer.
         */
        bool start_server_in_constructor_;

        /**
          * If `true`, test mode is enabled.
         */
        bool test_mode_flag_;
    };

    struct limits {
        limits()
            : pre_vote_rejection_limit_(20)
            , warning_limit_(20)
            , warning_rearm_interval_ms_(60000)
            , response_limit_(20)
            , leadership_limit_(20)
            , reconnect_limit_(50)
            , leave_limit_(5)
            , vote_limit_(5)
            , busy_connection_limit_(20)
            , full_consensus_leader_limit_(4)
            , full_consensus_follower_limit_(2)
            , join_snapshot_attempt_limit_(5)
            {}

        limits(const limits& src) {
            *this = src;
        }

        limits& operator=(const limits& src) {
            pre_vote_rejection_limit_ = src.pre_vote_rejection_limit_.load();
            warning_limit_ = src.warning_limit_.load();
            warning_rearm_interval_ms_ = src.warning_rearm_interval_ms_.load();
            response_limit_ = src.response_limit_.load();
            leadership_limit_  = src.leadership_limit_.load();
            reconnect_limit_ = src.reconnect_limit_.load();
            leave_limit_ = src.leave_limit_.load();
            vote_limit_ = src.vote_limit_.load();
            busy_connection_limit_ = src.busy_connection_limit_.load();
            full_consensus_leader_limit_ = src.full_consensus_leader_limit_.load();
            full_consensus_follower_limit_ = src.full_consensus_follower_limit_.load();
            join_snapshot_attempt_limit_ = src.join_snapshot_attempt_limit_.load();
            return *this;
        }

        /**
         * If pre-vote rejection count is greater than this limit,
         * Raft will re-establish the network connection;
         */
        std::atomic<int32> pre_vote_rejection_limit_;

        /**
         * Max number of warnings before suppressing it.
         */
        std::atomic<int32> warning_limit_;

        /**
         * At most `warning_limit_` "skipped sending" warnings per peer per
         * this interval. 0: never refilled, one burst per leadership.
         */
        std::atomic<uint64_t> warning_rearm_interval_ms_;

        /**
         * If a node is not responding more than this limit,
         * we treat that node as dead.
         */
        std::atomic<int32> response_limit_;

        /**
         * Default value of leadership expiration
         * (multiplied by heartbeat interval).
         */
        std::atomic<int32> leadership_limit_;

        /**
         * If connection is silent longer than this limit
         * (multiplied by heartbeat interval), we re-establish
         * the connection.
         */
        std::atomic<int32> reconnect_limit_;

        /**
         * If removed node is not responding more than this limit,
         * just force remove it from server list.
         */
        std::atomic<int32> leave_limit_;

        /**
         * For 2-node cluster, if the other peer is not responding for
         * pre-vote more than this limit, adjust quorum size.
         * Active only when `auto_adjust_quorum_for_small_cluster_` is enabled.
         */
        std::atomic<int32> vote_limit_;

        /**
         * If a connection is stuck due to a network black hole or similar issues,
         * the sender may not receive either a response to the previous request or
         * an explicit error, preventing any progress through that connection.
         * Such situations are unlikely to resolve on their own, and sometimes
         * restarting the process is the only solution. If the connection remains
         * busy beyond this threshold, `system_exit` will be invoked with
         * `N22_unrecoverable_isolation`.
         *
         * If zero, this feature is disabled.
         */
        std::atomic<int32> busy_connection_limit_;

        /**
         * In full consensus mode, the leader will consider a follower as
         * not responding if it does not receive a response from the follower
         * within this limit (multiplied by heartbeat interval).
         */
        std::atomic<int32> full_consensus_leader_limit_;

        /**
         * In full consensus mode, the follower will consider that it is
         * isolated and not the part of the quorum if it does not receive
         * a response from the leader within this limit (multiplied by
         * heartbeat interval).
         */
        std::atomic<int32> full_consensus_follower_limit_;

        /**
         * A join is abandoned when the snapshot transfer to the joining
         * server starts over more than this many times without getting
         * past the most objects that an earlier attempt acknowledged.
         */
        std::atomic<int32> join_snapshot_attempt_limit_;
    };

    raft_server(context* ctx, const init_options& opt = init_options());

    virtual ~raft_server();

    __nocopy__(raft_server);

public:
    /**
     * Check if this server is ready to serve operation.
     *
     * @return `true` if it is ready.
     */
    bool is_initialized() const { return initialized_; }

    /**
     * Check if this server is catching up the current leader
     * to join the cluster.
     *
     * @return `true` if it is in catch-up mode.
     */
    bool is_catching_up() const { return state_->is_catching_up(); }

    /**
     * Check if this server is receiving snapshot from leader.
     *
     * @return `true` if it is receiving snapshot.
     */
    bool is_receiving_snapshot() const { return state_->is_receiving_snapshot(); }

    /**
     * Add a new server to the current cluster.
     * Only leader will accept this operation.
     * It is rejected while another membership change is pending, with
     * `CONFIG_CHANGING`, `SERVER_IS_LEAVING` or `SERVER_IS_JOINING`.
     * A join ends when the new server refuses it, when its RPCs fail or a
     * server of another ID answers them, when it has not advanced within its
     * sync timeout (`snapshot_sync_ctx_timeout_` while the new server needs a
     * snapshot, else `response_limit_` heartbeats), or when its snapshot
     * transfer starts over more than `join_snapshot_attempt_limit_` times
     * without getting further. While a snapshot object is in flight, the
     * join is not timed, so a new server that stops answering inside an
     * object keeps the join until the next membership change.
     * `ServerJoinFailed` is then invoked with the server lock held, on the
     * thread of the response or timer that ended the join, or inside this
     * call, on the caller's thread, when this call finds the join stalled.
     * Note that this is an asynchronous task so that needs more network
     * communications. Returning this function does not guarantee
     * adding the server.
     *
     * @param srv Configuration of server to add.
     * @return `get_accepted()` will be true on success.
     */
    ptr< cmd_result< ptr<buffer> > >
        add_srv(const srv_config& srv);

    /**
     * Remove a server from the current cluster.
     * Only leader will accept this operation.
     * It is rejected while another membership change is pending,
     * the same as `add_srv`.
     * The same as `add_srv`, this is also an asynchronous task.
     *
     * @param srv_id ID of server to remove.
     * @return `get_accepted()` will be true on success.
     */
    ptr< cmd_result< ptr<buffer> > >
        remove_srv(const int srv_id);

    /**
     * Append and replicate the given logs.
     * Only leader will accept this operation.
     *
     * @param logs Set of logs to replicate.
     * @return
     *     In blocking mode, it will be blocked during replication, and
     *     return `cmd_result` instance which contains the commit results from
     *     the state machine.
     *     In async mode, this function will return immediately, and the
     *     commit results will be set to returned `cmd_result` instance later.
     */
    ptr< cmd_result< ptr<buffer> > >
        append_entries(const std::vector< ptr<buffer> >& logs);

    /**
     * Flip learner flag of given server.
     * Learner will be excluded from the quorum.
     * Only leader will accept this operation.
     * It is rejected while another membership change is pending,
     * the same as `add_srv`.
     * This is also an asynchronous task.
     *
     * @param srv_id ID of the server to set as a learner.
     * @param to If `true`, set the server as a learner, otherwise, clear learner flag.
     * @return `ret->get_result_code()` is OK and `ret->get_accepted()` is `true`
     *         on success, also when the flag already has this value (then no
     *         entry is appended).
     */
    ptr<cmd_result<ptr<buffer>>> flip_learner_flag(int32 srv_id, bool to);

    /**
     * Parameters for `req_ext_cb` callback function.
     */
    struct req_ext_cb_params {
        req_ext_cb_params() : log_idx(0), log_term(0) {}

        /**
         * Raft log index number.
         */
        uint64_t log_idx;

        /**
         * Raft log term number.
         */
        uint64_t log_term;

        /**
         * Opaque cookie which was passed in the req_ext_params
         */
        void* context{nullptr};
    };

    /**
     * Callback function type to be called inside extended APIs.
     */
    using req_ext_cb = std::function< void(const req_ext_cb_params&) >;

    /**
     * Extended parameters for advanced features.
     */
    struct req_ext_params {
        req_ext_params() : expected_term_(0) {}

        /**
         * If given, this function will be invokced right after the pre-commit
         * call for each log.
         */
        req_ext_cb after_precommit_;

        /**
         * If given (non-zero), the operation will return failure if the current
         * server's term does not match the given term.
         */
        uint64_t expected_term_;

        /**
         * Opaque cookie which will be passed as is to the req_ext_cb
         */
        void* context_{nullptr};
    };

    /**
     * An extended version of `append_entries`.
     * Append and replicate the given logs.
     * Only leader will accept this operation.
     *
     * @param logs Set of logs to replicate.
     * @param ext_params Extended parameters.
     * @return
     *     In blocking mode, it will be blocked during replication, and
     *     return `cmd_result` instance which contains the commit results from
     *     the state machine.
     *     In async mode, this function will return immediately, and the
     *     commit results will be set to returned `cmd_result` instance later.
     */
    ptr< cmd_result< ptr<buffer> > >
        append_entries_ext(const std::vector< ptr<buffer> >& logs,
                           const req_ext_params& ext_params);

    /**
     * Open a pipelined forwarding stream to the current leader. See
     * `client_req_stream.hxx` for the full contract.
     *
     * Returns nullptr if no leader is known, the local term is 0,
     * or the `rpc_client` could not be created. Failure causes are
     * logged. Caller owns retry and backoff:
     *
     *     ptr<client_req_stream> stream;
     *     while (!(stream = server->open_client_req_stream(timeout_ms))) {
     *         if (my_shutdown_requested) return;
     *         std::this_thread::sleep_for(retry_backoff);
     *     }
     *
     * Lifetime: the returned stream must not outlive this raft_server.
     */
    ptr<client_req_stream>
        open_client_req_stream(uint64_t send_timeout_ms);

    enum class PrioritySetResult { SET, BROADCAST, IGNORED };

    /**
     * Update the priority of given server.
     *
     * @param srv_id ID of server to update priority.
     * @param new_priority
     *     Priority value, greater than or equal to 0.
     *     If priority is set to 0, this server will never be a leader.
     * @param broadcast_when_leader_exists
     *     If we're not a leader and a leader exists, broadcast priority change to other
     *     peers. If false, set_priority does nothing. Please note that setting this
     *     option to true may possibly cause cluster config to diverge.
     * @return SET If we're a leader and we have committed priority change.
     * @return BROADCAST
     *     If either there's no live leader now, or we're a leader and we want to set our
     *     priority to 0, or we're not a leader and broadcast_when_leader_exists = true.
     *     We have sent messages to other peers about priority change but haven't
     *     committed this change.
     * @return IGNORED If we're not a leader and broadcast_when_leader_exists = false,
     *     or we're a leader and `srv_id` is not in the latest config. We ignored
     *     the request.
     */
    PrioritySetResult set_priority(const int srv_id,
                                   const int new_priority,
                                   bool broadcast_when_leader_exists = false);


    /**
     * A simplified version of `set_priority` with more clear logic and limited use cases.
     * What are the differences from `set_priority`:
     * - If we're not a leader and a leader exists and auto_forwarding is on -- forward request to the leader.
     * - Doesn't allow to set leader priority to 0, if you want to do it you can do request_leadership first.
     * - Don't broadcast priority change in any case.
     * - On the leader, returns false and appends nothing if `srv_id` is not in the latest
     *   (possibly uncommitted) config. A follower forwards the request: in blocking mode it
     *   returns the leader's decision, in async mode it can return false before the leader answers.
     */
    bool set_priority_v2(const int srv_id,
                         const int new_priority);

    /**
     * Broadcast the priority change of given server to all peers.
     * This function should be used only when there is no live leader
     * and leader election is blocked by priorities of live followers.
     * In that case, we are not able to change priority by using
     * normal `set_priority` operation.
     *
     * @param srv_id ID of server to update priority.
     * @param new_priority New priority.
     */
    void broadcast_priority_change(const int srv_id,
                                   const int new_priority);

    /**
     * Yield current leadership and becomes a follower. Only a leader
     * will accept this operation.
     *
     * If given `immediate_yield` flag is `true`, it will become a
     * follower immediately. The subsequent leader election will be
     * totally random so that there is always a chance that this
     * server becomes the next leader again.
     *
     * Otherwise, this server will pause write operations first, wait
     * until the successor (except for this server) finishes the
     * catch-up of the latest log, and then resign. In such a case,
     * the next leader will be much more predictable.
     *
     * Users can designate the successor. If not given, this API will
     * automatically choose the highest priority server as a successor.
     *
     * @param immediate_yield If `true`, yield immediately.
     * @param successor_id The server ID of the successor.
     *                     If `-1`, the successor will be chosen
     *                     automatically.
     */
    void yield_leadership(bool immediate_yield = false,
                          int successor_id = -1);

    /**
     * Send a request to the current leader to yield its leadership,
     * and become the next leader.
     *
     * @param successor_id The server ID of the successor. If it's -1 server will ask for itself, otherwise
     *                     it will forward the request to the designated successor.
     *
     * @return `true` on success. But it does not guarantee to become
     *         the next leader due to various failures.
     */
    bool request_leadership(int successor_id = -1);

    /**
     * Ask the current leader to turn the slow member backpressure on or off
     * while the server is running. It makes the leader hold the commit index
     * back for a member that has fallen behind. Only the setting on the leader
     * has an effect.
     *
     * If this server is the leader, it applies the setting at once. A follower
     * sends the request to the leader and does not set it locally, so only the
     * leader ever holds it: read it with `get_current_params` on the leader.
     *
     * The setting lasts for one leadership. It is switched off both when a
     * server becomes the leader and when it stops being the leader, so it has
     * to be turned on again after a leader change.
     *
     * @param enable If `true`, turn the backpressure on.
     * @return `true` if the request was applied locally or sent to the leader,
     *         which does not guarantee that the leader applied it.
     */
    bool request_slow_member_backpressure(bool enable);

    /**
     * Start the election timer on this server, if this server is a follower.
     * It will allow the election timer permanently, if it was disabled
     * by state manager.
     */
    void restart_election_timer();

    /**
     * Set custom context to Raft cluster config.
     * It will create a new configuration log and replicate it.
     * On a server that is not the leader, or during a graceful leadership
     * handoff, the call is ignored and an error is logged. The caller cannot
     * see this, so call it on the leader.
     *
     * @param ctx Custom context.
     */
    void set_user_ctx(const std::string& ctx);

    /**
     * Get custom context from the current cluster config.
     *
     * @return Custom context.
     */
    std::string get_user_ctx() const;

    /**
    * Get timeout for snapshot_sync_ctx
    *
    * @return snapshot_sync_ctx_timeout.
    */
    int32 get_snapshot_sync_ctx_timeout() const;

    /**
     * Get ID of this server.
     *
     * @return Server ID.
     */
    int32 get_id() const
    { return id_; }

    /**
     * Get the current term of this server.
     *
     * @return Term.
     */
    ulong get_term() const
    { return state_->get_term(); }

    /**
     * Get the term of given log index number.
     *
     * @param log_idx Log index number
     * @return Term of given log.
     */
    ulong get_log_term(ulong log_idx) const
    { return log_store_->term_at(log_idx); }

    /**
     * Get the term of the last log.
     *
     * @return Term of the last log.
     */
    ulong get_last_log_term() const
    { return log_store_->term_at(get_last_log_idx()); }

    /**
     * Get the last log index number.
     *
     * @return Last log index number.
     */
    ulong get_last_log_idx() const
    { return log_store_->next_slot() - 1; }

    /**
     * Get the last committed log index number of state machine.
     *
     * @return Last committed log index number of state machine.
     */
    ulong get_committed_log_idx() const
    { return sm_commit_index_.load(); }

    /**
     * Get the target log index number we are required to commit.
     *
     * @return Target committed log index number.
     */
    ulong get_target_committed_log_idx() const
    { return quick_commit_index_.load(); }

    /**
     * Get the leader's last committed log index number.
     *
     * @return The leader's last committed log index number.
     */
    ulong get_leader_committed_log_idx() const
    { return is_leader() ? get_committed_log_idx() : leader_commit_index_.load(); }

    /**
     * Get the log index of the first config when this server became a leader.
     * This API can be used for checking if the state machine is fully caught up
     * with the latest log after a leader election, so that the new leader can
     * guarantee strong consistency.
     *
     * It will return 0 if this server is not a leader.
     *
     * @return The log index of the first config when this server became a leader.
     */
    uint64_t get_log_idx_at_becoming_leader() const {
        return index_at_becoming_leader_;
    }

    /**
     * Calculate the log index to be committed
     * from current peers' matched indexes.
     *
     * @return Expected committed log index.
     */
    ulong get_expected_committed_log_idx();

    /**
     * Get the current Raft cluster config.
     *
     * @return Cluster config.
     */
    ptr<cluster_config> get_config() const;

    /**
     * Get log store instance.
     *
     * @return Log store instance.
     */
    ptr<log_store> get_log_store() const { return log_store_; }

    /**
     * Get data center ID of the given server.
     *
     * @param srv_id Server ID.
     * @return -1 if given server ID does not exist.
     *          0 if data center ID was not assigned.
     */
    int32 get_dc_id(int32 srv_id) const;

    /**
     * Get auxiliary context stored in the server config.
     *
     * @param srv_id Server ID.
     * @return Auxiliary context.
     */
    std::string get_aux(int32 srv_id) const ;

    /**
     * Get the ID of current leader.
     *
     * @return Leader ID
     *         -1 if there is no live leader.
     */
    int32 get_leader() const {
        // We should handle the case when `role_` is already
        // updated, but `leader_` value is stale.
        if ( leader_ == id_ &&
             role_ != srv_role::leader ) return -1;
        return leader_;
    }

    /**
     * Check if this server is leader.
     *
     * @return `true` if it is leader.
     */
    bool is_leader() const {
        if ( leader_ == id_ &&
             role_ == srv_role::leader ) return true;
        return false;
    }

    /**
     * Check if there is live leader in the current cluster.
     *
     * @return `true` if live leader exists.
     */
    bool is_leader_alive() const {
        if ( leader_ == -1 || !hb_alive_ ) return false;
        return true;
    }

    /**
     * Get the configuration of given server.
     *
     * @param srv_id Server ID.
     * @return Server configuration.
     */
    ptr<srv_config> get_srv_config(int32 srv_id) const;

    /**
     * Get the configuration of all servers.
     *
     * @param[out] configs_out Set of server configurations.
     */
    void get_srv_config_all(std::vector< ptr<srv_config> >& configs_out) const;

    /**
     * Update the server configuration, only leader will accept this operation.
     * This function will update the current cluster config
     * and replicate it to all peers.
     *
     * We don't allow changing multiple server configurations at once,
     * due to safety reason.
     *
     * Change on endpoint will not be accepted (should be removed and then re-added).
     * If the server is in new joiner state, it will be rejected.
     * If the server ID does not exist, it will also be rejected.
     * It is also rejected during a graceful leadership handoff, and while
     * another membership change is pending, the same as `add_srv`.
     * A pending change from `set_user_ctx` does not count.
     *
     * @param new_config Server configuration to update.
     * @return `true` if the change is accepted for replication
     *         (not yet committed), `false` if rejected.
     */
    bool update_srv_config(const srv_config& new_config);

    /**
     * Peer info structure.
     */
    struct peer_info {
        peer_info()
            : id_(-1)
            , last_log_idx_(0)
            , last_succ_resp_us_(0)
            {}

        /**
         * Peer ID.
         */
        int32 id_;

        /**
         * The last log index that the peer has, from this server's point of view.
         */
        ulong last_log_idx_;

        /**
         * The elapsed time since the last successful response from this peer,
         * in microsecond.
         */
        ulong last_succ_resp_us_;
    };

    /**
     * Get the peer info of the given ID. Only leader will return peer info.
     *
     * @param srv_id Server ID.
     * @return Peer info.
     */
    peer_info get_peer_info(int32 srv_id) const;

    /**
     * Get the info of all peers. Only leader will return peer info.
     *
     * @return Vector of peer info.
     */
    std::vector<peer_info> get_peer_info_all() const;

    /**
     * Shut down server instance.
     */
    void shutdown();

    /**
     *  Start internal background threads, initialize election
     */
    void start_server(bool skip_initial_election_timeout);

    /**
     * Stop background commit thread.
     */
    void stop_server();

    /**
     * Send reconnect request to leader.
     * Leader will re-establish the connection to this server in a few seconds.
     * Only follower will accept this operation.
     */
    void send_reconnect_request();

    /**
     * Update Raft parameters.
     *
     * @param new_params Parameters to set.
     */
    void update_params(const raft_params& new_params);

    /**
     * Get the current Raft parameters.
     * Returned instance is the clone of the original one,
     * so that user can modify its contents.
     *
     * @return Clone of Raft parameters.
     */
    raft_params get_current_params() const;

    /**
     * Get the counter number of given stat name.
     *
     * @param name Stat name to retrieve.
     * @return Counter value.
     */
    static uint64_t get_stat_counter(const std::string& name);

    /**
     * Get the gauge number of given stat name.
     *
     * @param name Stat name to retrieve.
     * @return Gauge value.
     */
    static int64_t get_stat_gauge(const std::string& name);

    /**
     * Get the histogram of given stat name.
     *
     * @param name Stat name to retrieve.
     * @param[out] histogram_out
     *     Histogram as a map. Key is the upper bound of a bucket, and
     *     value is the counter of that bucket.
     * @return `true` on success.
     *         `false` if stat does not exist, or is not histogram type.
     */
    static bool get_stat_histogram(const std::string& name,
                                   std::map<double, uint64_t>& histogram_out);

    /**
     * Reset given stat to zero.
     *
     * @param name Stat name to reset.
     */
    static void reset_stat(const std::string& name);

    /**
     * Reset all existing stats to zero.
     */
    static void reset_all_stats();

    /**
     * Apply a log entry containing configuration change, while Raft
     * server is not running.
     * This API is only for recovery purpose, and user should
     * make sure that when Raft server starts, the last committed
     * index should be equal to or bigger than the index number of
     * the last configuration log entry applied.
     *
     * @param le Log entry containing configuration change.
     * @param s_mgr State manager instance.
     * @param err_msg Will contain a message if error happens.
     * @return `true` on success.
     */
    static bool apply_config_log_entry(ptr<log_entry>& le,
                                       ptr<state_mgr>& s_mgr,
                                       std::string& err_msg);

    /**
     * Get the current Raft limit values.
     *
     * @return Raft limit values.
     */
    static limits get_raft_limits();

    /**
     * Update the Raft limits with given values.
     *
     * @param new_limits New values to set.
     */
    static void set_raft_limits(const limits& new_limits);

    /**
     * Invoke internal callback function given by user,
     * with given type and parameters.
     *
     * @param type Callback event type.
     * @param param Parameters.
     * @return cb_func::ReturnCode.
     */
    CbReturnCode invoke_callback(cb_func::Type type,
                                 cb_func::Param* param);

    /**
     * Set a custom callback function for increasing term.
     */
    void set_inc_term_func(srv_state::inc_term_func func);

    /**
     * Pause the background execution of the state machine.
     * If an operation execution is currently happening, the state
     * machine may not be paused immediately.
     *
     * @param timeout_ms If non-zero, this function will be blocked until
     *                   either it completely pauses the state machine execution
     *                   or reaches the given time limit in milliseconds.
     *                   Otherwise, this function will return immediately, and
     *                   there is a possibility that the state machine execution
     *                   is still happening.
     *
     * While a committed config entry that changes the voters waits for the
     * paused state machine, this server does not start an election.
     */
    void pause_state_machine_execution(size_t timeout_ms = 0);

    /**
     * Resume the background execution of state machine.
     */
    void resume_state_machine_execution();

    /**
     * Check if the state machine execution is paused.
     *
     * @return `true` if paused.
     */
    bool is_state_machine_execution_paused() const;

    /**
     * Block the current thread and wake it up when the state machine
     * execution is paused.
     *
     * @param timeout_ms If non-zero, wake up after the given amount of time
     *                   even though the state machine is not paused yet.
     * @return `true` if the state machine is paused.
     */
    bool wait_for_state_machine_pause(size_t timeout_ms);

    /**
     * (Experimental)
     * This API is used when `raft_params::parallel_log_appending_` is set.
     * Everytime an asynchronous log appending job is done, users should call
     * this API to notify Raft server to handle the log.
     * Note that calling this API once for multiple logs is acceptable
     * and recommended.
     *
     * @param ok `true` if appending succeeded.
     */
    void notify_log_append_completion(bool ok);

    /**
     * Options for manual snapshot creation.
     */
    struct create_snapshot_options {
        create_snapshot_options()
            : serialize_commit_(false)
            {}
        /**
         * If `true`, the background commit will be blocked until `create_snapshot`
         * returns. However, it will not block the commit for the entire duration
         * of the snapshot creation process, as long as your state machine creates
         * the snapshot asynchronously.
         *
         * The purpose of this flag is to ensure that the log index used for
         * the snapshot creation is the most recent one.
         */
        bool serialize_commit_;
    };

    /**
     * Manually create a snapshot based on the latest committed
     * log index of the state machine.
     *
     * Note that snapshot creation will fail immediately if the previous
     * snapshot task is still running.
     *
     * @params options Options for snapshot creation.
     * @return Log index number of the created snapshot or`0` if failed.
     */
    ulong create_snapshot(const create_snapshot_options& options =
                              create_snapshot_options());

    /**
     * Manually and asynchronously create a snapshot on the next earliest
     * available commited log index.
     *
     * Unlike `create_snapshot`, if the previous snapshot task is running,
     * it will wait until the previous task is done. Once the snapshot
     * creation is finished, it will be notified via the returned
     * `cmd_result` with the log index number of the snapshot.
     *
     * @return `cmd_result` instance.
     *         `nullptr` if there is already a scheduled snapshot creation.
     */
    ptr< cmd_result<uint64_t> > schedule_snapshot_creation();

    /**
     * Get the log index number of the last snapshot.
     *
     * @return Log index number of the last snapshot.
     *         `0` if snapshot does not exist.
     */
    ulong get_last_snapshot_idx() const;

    /**
     * Set the self mark down flag of this server.
     *
     * @return The self mark down flag before the update.
     */
    bool set_self_mark_down(bool to);

    /**
     * Check if this server is the part of the quorum of full consensus.
     * What it means is that, as long as the return value is `true`, this server
     * has the latest committed log at the moment that `true` was returned.
     *
     * @return `true` if this server is the part of the full consensus.
     */
    bool is_part_of_full_consensus();

    /**
     * Check if this server is excluded from the quorum by the leader,
     * when it runs in full consensus mode.
     *
     * @return `true` if this server is excluded by the current leader and
     *         not the part of the full consensus.
     */
    bool is_excluded_by_leader();

    /**
     * Wait for the state machine to commit the log at the given index.
     * This function will return immediately, and the commit results will be
     * set to the returned `cmd_result` instance later.
     *
     * @return `cmd_result` instance. It will contain `true` if the commit
     *         has been invoked, and `false` if not.
     */
    ptr<cmd_result<bool>> wait_for_state_machine_commit(uint64_t target_idx);

protected:
    typedef std::unordered_map<int32, ptr<peer>>::const_iterator peer_itor;

    struct commit_ret_elem;
    struct sm_watcher_elem;

    struct pre_vote_status_t {
        pre_vote_status_t()
            : quorum_reject_count_(0)
            , no_response_failure_count_(0)
            , busy_connection_failure_count_(0)
            { reset(0); }
        void reset(ulong _term) {
            term_ = _term;
            done_ = false;
            live_ = dead_ = abandoned_ = connection_busy_ = 0;
        }
        ulong term_;
        std::atomic<bool> done_;
        std::atomic<int32> live_;
        std::atomic<int32> dead_;
        std::atomic<int32> abandoned_;
        std::atomic<int32> connection_busy_;

        /**
         * Number of pre-vote rejections by quorum.
         */
        std::atomic<int32> quorum_reject_count_;

        /**
         * Number of pre-vote failures due to non-responding peers.
         */
        std::atomic<int32> no_response_failure_count_;

        /**
         * Number of pre-vote failures due to busy connections.
         */
        std::atomic<int32> busy_connection_failure_count_;
    };

    /**
     * A set of components required for auto-forwarding.
     */
    struct auto_fwd_pkg;

    /**
     * A request waiting for an auto-forwarding client, and its result.
     */
    struct auto_fwd_req_resp;

protected:
    /**
     * Process Raft request.
     *
     * @param req Request.
     * @return Response.
     */
    virtual ptr<resp_msg> process_req(req_msg& req, const req_ext_params& ext_params);

    void apply_and_log_current_params();
    void cancel_schedulers();
    void schedule_task(ptr<delayed_task>& task, int32 milliseconds);
    void cancel_task(ptr<delayed_task>& task);
    bool check_leadership_validity();
    void check_leadership_transfer();
    void update_rand_timeout();
    void cancel_global_requests();

    bool is_regular_member(const ptr<peer>& p);
    int32 get_num_voting_members();
    int32 get_quorum_for_election();
    int32 get_quorum_for_commit();
    bool is_config_applied_by_voters();
    int32 get_leadership_expiry();
    std::list<ptr<peer>> get_not_responding_peers(int expiry = 0);
    size_t get_not_responding_peers_count(int expiry = 0, uint64_t required_log_idx = 0);
    size_t get_num_stale_peers();
    // Installs a copy of `params` with both custom quorums set to 1, unless
    // the `AutoAdjustQuorum` callback (which gets `peer_id`) declines.
    // `true` if it installed it.
    bool auto_adjust_quorum_to_one(const ptr<raft_params>& params, int32 peer_id);
    void restore_auto_adjusted_quorum(const char* reason);
    uint64_t apply_slow_member_backpressure(uint64_t expected_commit_index);

    /**
     * The limit of uncommitted log entries that is really in use. While
     * `slow_member_backpressure_enabled_` is on it is the tighter of
     * `max_uncommitted_log_entries_` and
     * `slow_member_backpressure_max_uncommitted_`, where `0` means no limit.
     */
    uint64_t get_max_uncommitted_log_entries() const;

    /**
     * Limits how often the slow member backpressure writes a log message, in
     * microsecond. The first message is always written: it is the one that
     * tells an operator the leader is throttling.
     */
    timer_helper slow_member_backpressure_log_timer_{5 * 1000 * 1000, true};

    static bool is_excluded_from_quorum(const peer& pp,
                                        int32_t resp_elapsed_ms,
                                        int32_t expiry,
                                        uint64_t required_log_idx,
                                        bool include_self_mark_down = true);

    void for_each_voting_members(
        const std::function<void(const ptr<peer>&, int32_t)>& callback);

    ptr<resp_msg> handle_append_entries(req_msg& req);
    bool is_from_rejected_leader(req_msg& req);
    // `true`, with a warning that names `what`, if `req` has a term older
    // than this server's: it cannot come from the current leader.
    bool is_from_stale_term(req_msg& req, const char* what);
    ptr<resp_msg> handle_prevote_req(req_msg& req);
    ptr<resp_msg> handle_vote_req(req_msg& req);
    ptr<resp_msg> handle_cli_req_prelock(req_msg& req, const req_ext_params& ext_params);
    ptr<resp_msg> handle_cli_req(req_msg& req,
                                 const req_ext_params& ext_params,
                                 uint64_t timestamp_us);
    ptr<resp_msg> handle_cli_req_callback(ptr<commit_ret_elem> elem,
                                          ptr<resp_msg> resp);
    ptr< cmd_result< ptr<buffer> > >
        handle_cli_req_callback_async(ptr< cmd_result< ptr<buffer> > > async_res);
    static ptr< cmd_result< ptr<buffer> > > cancelled_result();

    // Nobody waits for the blocking result `elem` from now on: erases it if
    // it is set, else leaves that to the commit or the scan.
    void release_commit_ret_elem(const ptr<commit_ret_elem>& elem);

    void drop_all_pending_commit_elems();
    void drop_all_sm_watcher_elems();

    ptr<resp_msg> handle_ext_msg(req_msg& req,
                                 std::unique_lock<std::recursive_mutex>& guard);
    ptr<resp_msg> handle_install_snapshot_req(
        req_msg& req,
        std::unique_lock<std::recursive_mutex>& guard);
    ptr<resp_msg> handle_rm_srv_req(req_msg& req);
    ptr<resp_msg> handle_add_srv_req(req_msg& req);
    ptr<resp_msg> handle_log_sync_req(req_msg& req);
    ptr<resp_msg> handle_join_cluster_req(req_msg& req);
    bool yield_own_join(req_msg& req);
    bool is_established_member();
    void replace_peers_for_join(const cluster_config& c_config);
    ptr<resp_msg> handle_leave_cluster_req(req_msg& req);
    ptr<resp_msg> handle_priority_change_req(req_msg& req);
    ptr<resp_msg> handle_priority_change_req_v2(req_msg& req);
    ptr<resp_msg> handle_reconnect_req(req_msg& req);
    ptr<resp_msg> handle_custom_notification_req(req_msg& req);
    ptr<resp_msg> handle_slow_member_backpressure_request
                  ( req_msg& req,
                    ptr<custom_notification_msg> msg,
                    ptr<resp_msg> resp );
    ptr<resp_msg> handle_leader_status_req(req_msg& req);

    ptr<req_msg> create_slow_member_backpressure_req(int dst, bool enable);
    void switch_slow_member_backpressure(bool enable);

    void handle_join_cluster_resp(resp_msg& resp);
    void handle_log_sync_resp(resp_msg& resp);
    void handle_leave_cluster_resp(resp_msg& resp);

    bool handle_snapshot_sync_req(snapshot_sync_req& req,
                                  std::unique_lock<std::recursive_mutex>& guard);
    // `system_exit` with `N13_snapshot_install_failed`.
    void exit_on_snapshot_install_failure();
    bool install_received_snapshot(snapshot_sync_req& req,
                                   std::unique_lock<std::recursive_mutex>& guard);
    bool prepare_log_for_snapshot(snapshot& snp, bool& discarded);
    bool apply_received_snapshot(snapshot& snp, bool discarded);

    // Sets `code` as the result of every append that waits for the log store.
    void fail_pending_follower_resps(cmd_result_code code);
    // Rolls back the entries from `last_idx` down to `first_idx` in the state
    // machine. Call it while the entries are still in the log store.
    void rollback_log_range(ulong first_idx, ulong last_idx);

    bool check_cond_for_zp_election();

    // Index of a committed config entry that is not applied yet and whose
    // voters differ from the ones an election counts now, or of a committed
    // unapplied entry that cannot be read, 0 if none.
    // Checked only when an election starts: the commit index does not move
    // while this server is a candidate (a same-term append, a higher term
    // and a snapshot install end the candidacy first).
    ulong get_unapplied_voter_change_idx();

    // IDs of the servers of `conf` that are neither learners nor new joiners.
    static std::set<int32> get_voter_ids(const ptr<cluster_config>& conf);

    // Start of the scan for configs that the state machine has not applied
    // yet and that are newer than the current config at `config_log_idx`:
    // after both, and not before the log start. The current config can be
    // ahead of the state machine: after a restart, on a server that has just
    // joined, or after force recovery.
    ulong unapplied_config_scan_start(ulong config_log_idx);

    // This server has no known leader now, so it does not deny pre-votes.
    void forget_leader();

    void request_prevote();
    void initiate_vote(bool force_vote = false);
    void request_vote(bool force_vote);
    void request_append_entries();
    bool request_append_entries(ptr<peer> p);
    bool send_request(ptr<peer>& p,
                      ptr<req_msg>& msg,
                      rpc_handler& m_handler,
                      bool streaming = false);
    // `true` if `p` is the object in `peers_` for its server.
    bool is_current_peer(const ptr<peer>& p) const;
    bool is_stale_rpc_result(ptr<resp_msg>& resp, ptr<rpc_exception>& err);
    bool is_resp_from_other_server(ptr<resp_msg>& resp);
    void handle_peer_resp(ptr<resp_msg>& resp, ptr<rpc_exception>& err);
    void handle_append_entries_resp(resp_msg& resp);
    void handle_install_snapshot_resp(resp_msg& resp);
    void handle_install_snapshot_resp_new_member(resp_msg& resp);
    // Credits `p` with the install of snapshot `acked_idx` that `resp`
    // acknowledges, without moving its progress back. Only an acknowledgement
    // of the current term for a valid, already-written index counts.
    // `what` names the acknowledgement in the log.
    bool credit_snapshot_ack(peer& p, resp_msg& resp, ulong acked_idx,
                             const char* what);
    // `p` has installed snapshot `snp_idx`: its log continues after it.
    void finish_snapshot_install(peer& p, ulong snp_idx);
    void handle_prevote_resp(resp_msg& resp);
    void handle_vote_resp(resp_msg& resp);
    void handle_priority_change_resp(resp_msg& resp);
    void handle_reconnect_resp(resp_msg& resp);
    void handle_custom_notification_resp(resp_msg& resp);
    ulong cap_peer_next_idx(ulong next_idx) const;

    bool try_update_precommit_index(ulong desired, const size_t MAX_ATTEMPTS = 10);

    void handle_ext_resp(ptr<resp_msg>& resp, ptr<rpc_exception>& err);
    void handle_ext_resp_err(rpc_exception& err);
    // The leaving server `p` does not answer. Removes it from `peers_` if
    // its removal config exists or it is the only peer, else appends its
    // removal config.
    void force_remove_leaving_srv(ptr<peer> p);
    // Both do nothing if there is no server to join or to leave.
    void reset_srv_to_join();
    void reset_srv_to_leave();
    // Starts the wait for `pp` to get config `config_idx`, which removes it.
    void set_srv_to_leave(const ptr<peer>& pp, ulong config_idx);
    // The server to leave has left, or the wait for it is over: removes it
    // from `peers_`, then resets `srv_to_leave_`.
    void finish_srv_to_leave();
    ptr<req_msg> create_append_entries_req(ptr<peer>& pp, ulong custom_last_log_idx = 0);
    ptr<req_msg> create_out_of_log_range_req(peer& p,
                                             ulong term,
                                             ulong last_log_idx,
                                             ulong commit_idx,
                                             ulong starting_idx);
    ptr<req_msg> create_sync_snapshot_req(ptr<peer>& pp,
                                          ulong last_log_idx,
                                          ulong term,
                                          ulong commit_idx,
                                          bool& succeeded_out);
    bool check_snapshot_timeout(ptr<peer> pp);
    void destroy_user_snp_ctx(ptr<snapshot_sync_ctx> sync_ctx);
    void clear_snapshot_sync_ctx(peer& pp);
    void commit(ulong target_idx);
    bool snapshot_and_compact(ulong committed_idx, bool forced_creation = false);
    bool update_term(ulong term);
    void drop_unfinished_snapshot_transfer();
    // The term has changed: no vote and no election round in it yet, and no
    // unfinished snapshot transfer of an earlier term.
    void reset_term_state();
    void reconfigure(const ptr<cluster_config>& new_config);
    void update_target_priority();
    void decay_target_priority();
    bool reconnect_client(peer& p);
    void become_leader();
    void become_follower();
    void check_srv_to_leave_timeout();
    // `OK` if a membership change can be appended now. Ends a stalled join
    // first. Caller holds `lock_`.
    cmd_result_code admit_membership_change();
    // The checks of `admit_membership_change`, without ending a join.
    cmd_result_code check_membership_change();
    bool is_leave_pending() const;
    // Records the progress of the join, `true` if it advanced.
    bool record_join_progress(ulong start_idx);
    // `true` if the join has not advanced within its sync timeout, or its
    // snapshot transfer started over too many times without getting further.
    bool is_join_stalled();
    // The time in ms that the join may go without advancing.
    ulong get_join_sync_timeout();
    // Sends a request of the join to the new server.
    void send_to_srv_to_join(ptr<req_msg>& req);
    // Replaces the RPC client of the new server: the result of
    // `peer::recreate_rpc`. Also after `true`, the client can be missing:
    // check `need_to_reconnect()`.
    bool reconnect_srv_to_join();
    // Resets `srv_to_join_`, then invokes `ServerJoinFailed`.
    void end_join();
    // The heartbeat task of a member peer.
    timer_task<int32>::executor member_hb_exec();
    // A new peer object for the member `conf`.
    ptr<peer> new_member_peer(ptr<srv_config>& conf);
    void enable_hb_for_peer(peer& p);
    void stop_election_timer();
    // The leader of the current term is alive: a follower restarts its
    // election timer and denies pre-votes.
    void mark_leader_alive();
    void handle_hb_timeout(int32 srv_id);
    void handle_join_hb_timeout(ulong join_seq, int32 srv_id);
    void reset_peer_info();
    void handle_election_timeout();
    // The steps of an election timeout that may start a vote: the voter change
    // check, the refused takeover, and the pre-vote or vote.
    void start_election_on_timeout();
    void sync_log_to_new_srv(ulong start_idx);
    void invite_srv_to_join_cluster();
    void rm_srv_from_cluster(int32 srv_id);
    int get_snapshot_sync_block_size() const;
    void on_snapshot_completed(ptr<snapshot> s,
                               ptr<cmd_result<uint64_t>> manual_creation_cb,
                               bool result,
                               ptr<std::exception>& err);
    void on_log_compacted(ulong log_idx,
                          bool result,
                          ptr<std::exception>& err);
    void on_retryable_req_err(ptr<peer>& p, ptr<req_msg>& req);
    ulong term_for_log(ulong log_idx);

    virtual void commit_in_bg();
    bool commit_in_bg_exec(size_t timeout_ms = 0, bool initial_commit_exec = false);
    bool is_sm_commit_paused() const;
    // `true` if the state machine is not paused and can commit more entries.
    bool has_sm_commit_work() const;
    // `true` if the sm commit notifier has results to notify.
    bool is_sm_commit_notify_pending() const;
    void wake_up_sm_commit();

    virtual void append_entries_in_bg();
    void append_entries_in_bg_exec();

    void commit_app_log(ulong idx_to_commit,
                        ptr<log_entry>& le,
                        bool need_to_handle_commit_elem);
    void commit_conf(ulong idx_to_commit, ptr<log_entry>& le);

    // Notifies the results up to the notify target, if it is above the
    // notified index. If another thread is scanning, leaves it to that
    // thread and returns.
    void scan_sm_commit_and_notify();

    void notify_sm_commit_up_to_target();

    uint64_t find_sm_commit_idx_to_notify();

    uint64_t update_sm_commit_notifier_target_idx(uint64_t to);

    // nullptr after `shutdown`, if the leader is not in the committed config,
    // or if the client cannot be created.
    ptr<rpc_client> create_leader_client(int32 leader_id);

    ptr< cmd_result< ptr<buffer> > >
        send_msg_to_leader(ptr<req_msg>& req,
                           const req_ext_params& ext_params = req_ext_params());

    void auto_fwd_release_rpc_cli(ptr<auto_fwd_pkg> cur_pkg,
                                  ptr<rpc_client> rpc_cli);


    void auto_fwd_resp_handler(ptr<cmd_result<ptr<buffer>>> presult,
                               ptr<auto_fwd_pkg> cur_pkg,
                               ptr<rpc_client> rpc_cli,
                               ptr<resp_msg>& resp,
                               ptr<rpc_exception>& err);
    void cleanup_auto_fwd_pkgs();

    // Sets `code` and `err` as the result of every request in `reqs` and
    // returns their number. Hold no lock: a result handler may forward again.
    size_t fail_auto_fwd_reqs(const std::list<auto_fwd_req_resp>& reqs,
                              cmd_result_code code,
                              const ptr<std::exception>& err);

    // Takes all requests out of the auto-forwarding queue.
    std::list<auto_fwd_req_resp> take_auto_fwd_reqs();

    // `fail_auto_fwd_reqs` with `CANCELLED`. Hold no lock.
    size_t cancel_auto_fwd_reqs(const std::list<auto_fwd_req_resp>& reqs);

    // The queue is shared by all packages, and a client in use pops it when
    // it is released. Fails the queued requests with `NOT_LEADER` only if no
    // client is in use, and returns their number. Hold no lock.
    size_t fail_auto_fwd_reqs_without_client();

    void set_config(const ptr<cluster_config>& new_config);
    ptr<snapshot> get_last_snapshot() const;
    void set_last_snapshot(const ptr<snapshot>& new_snapshot);

    // A copy of `uncommitted_config_` if set, else of the committed config.
    // Caller must hold `lock_`.
    ptr<cluster_config> clone_latest_config() const;

    // The newest config in the log: the current config, or a later entry that
    // the state machine has not applied yet. Caller must hold `lock_`.
    ptr<cluster_config> get_newest_log_config();

    // Appends a config entry with the new priority of `srv_id`. Returns false
    // and appends nothing if `srv_id` is not in the latest config.
    // Caller must hold `lock_`.
    bool append_priority_change(const int srv_id, const int new_priority);

    ulong store_log_entry(ptr<log_entry>& entry, ulong index = 0);
    // Stores `conf` at the next slot; its old log index becomes its previous one.
    // Then `conf` is the latest config (`uncommitted_config_`). If
    // `blocks_config_changes`, `config_changing_` is set too:
    // `admit_membership_change` refuses membership changes while it is set.
    // The caller holds `lock_` and is the leader. `cli_lock_` is held across the
    // append and the flush, and a stored index that differs from the one in
    // `conf` exits with `N24_config_log_idx_mismatch`.
    ulong store_config_entry(ptr<cluster_config>& conf,
                             bool blocks_config_changes = true);
    bool should_reject_client_request_by_uncommitted_log_entries(const std::vector<ptr<log_entry>>& entries,
                                                                 uint64_t configured_max_entries,
                                                                 uint64_t& current_entries,
                                                                 uint64_t& request_entries,
                                                                 uint64_t& max_entries) const;
    void log_uncommitted_log_entry_limit_rejection(uint64_t current_entries,
                                                   uint64_t request_entries,
                                                   uint64_t max_entries) const;

    ptr<resp_msg> handle_out_of_log_msg(req_msg& req,
                                        ptr<custom_notification_msg> msg,
                                        ptr<resp_msg> resp);

    ptr<resp_msg> handle_leadership_takeover(req_msg& req,
                                             ptr<custom_notification_msg> msg,
                                             ptr<resp_msg> resp);

    ptr<resp_msg> handle_resignation_request(req_msg& req,
                                             ptr<custom_notification_msg> msg,
                                             ptr<resp_msg> resp);

    ptr<resp_msg> handle_request_leadership_request(req_msg& req,
                                             ptr<custom_notification_msg> msg,
                                             ptr<resp_msg> resp);

    void remove_peer_from_peers(const ptr<peer>& pp);

    void check_overall_status();

    void request_append_entries_for_all();

    uint64_t get_current_leader_index();

    global_mgr* get_global_mgr() const;

protected:
    static const int default_snapshot_sync_block_size;

    /**
     * Current limit values.
     */
    static limits raft_limits_;

    /**
     * (Read-only)
     * Background thread for commit and snapshot.
     */
    nuraft_thread bg_commit_thread_;

    /**
     * (Read-only)
     * Background thread for sending quick append entry request.
     */
    nuraft_thread bg_append_thread_;

    /**
     * Condition variable to invoke append thread.
     */
    EventAwaiter* bg_append_ea_;

    /**
     * `true` if this server is ready to serve operation.
     */
    std::atomic<bool> initialized_;

    /**
     * Current leader ID.
     * If leader currently does not exist, it will be -1.
     */
    std::atomic<int32> leader_;

    /**
     * (Read-only)
     * ID of this server.
     */
    int32 id_;

    /**
     * Current priority of this server, protected by `lock_`.
     */
    int32 my_priority_;

    /**
     * Current target priority for vote, protected by `lock_`.
     */
    int32 target_priority_;

    /**
     * Timer that will be reset on `target_priority_` change.
     */
    timer_helper priority_change_timer_;

    /**
     * Number of servers responded my vote request, protected by `lock_`.
     */
    int32 votes_responded_;

    /**
     * Number of servers voted for me, protected by `lock_`.
     */
    int32 votes_granted_;

    /**
     * Last pre-committed index.
     */
    std::atomic<ulong> precommit_index_;

    /**
     * Leader commit index, seen by this node last time.
     * Only valid when the current role is `follower`.
     */
    std::atomic<ulong> leader_commit_index_;

    /**
     * Target commit index.
     * This value will be basically the same as `leader_commit_index_`.
     * However, if the current role is `follower` and this node's log
     * is far behind leader so that requires further catch-up, this
     * value can be adjusted to the last log index number of the current
     * node, which might be smaller than `leader_commit_index_` value.
     */
    std::atomic<ulong> quick_commit_index_;

    /**
     * Actual commit index of state machine.
     */
    std::atomic<ulong> sm_commit_index_;

    /**
     * Last rate-limited warning timestamp for uncommitted limit rejections.
     */
    mutable std::atomic<uint64_t> last_uncommitted_limit_log_us_;

    /**
     * If `grace_period_of_lagging_state_machine_` option is enabled,
     * the server will not initiate vote if its state machine's commit
     * index is less than this number.
     */
    std::atomic<ulong> lagging_sm_target_index_;

    /**
     * If this server is the current leader, this will indicate
     * the log index of the first config it appended as a leader.
     * Otherwise (if non-leader), the value will be 0.
     */
    std::atomic<uint64_t> index_at_becoming_leader_;

    /**
     * `true` if this server is seeing alive leader.
     */
    std::atomic<bool> hb_alive_;

    /**
     * Current status of pre-vote, protected by `lock_`.
     */
    pre_vote_status_t pre_vote_;

    /**
     * `false` if currently leader election is not in progress,
     * protected by `lock_`.
     */
    bool election_completed_;

    /**
     * `true` while a config change that rejects other config changes
     * is pending. `set_user_ctx` does not set it, so `uncommitted_config_`
     * can be set while this is `false`.
     * Protected by `lock_`.
     */
    bool config_changing_;

    /**
     * `true` if this server receives out of log range message
     * from leader. Once this flag is set, this server will not
     * initiate leader election.
     */
    std::atomic<bool> out_of_log_range_;

    /**
     * `true` if this is a follower and its committed log index is close enough
     * to the leader's committed log index, so the data is fresh enough.
     */
    std::atomic<bool> data_fresh_;

    /**
     * `true` if this server is terminating.
     * Will not accept any request.
     */
    std::atomic<bool> stopping_;

    /**
     * `true` if background commit thread has been terminated.
     */
    std::atomic<bool> commit_bg_stopped_;

    /**
     * `true` if background append thread has been terminated.
     */
    std::atomic<bool> append_bg_stopped_;

    /**
     * `true` if write operation is paused, as the first phase of
     * leader re-election.
     */
    std::atomic<bool> write_paused_;

    /**
     * `true` while the custom quorums in use are the ones written by
     * `auto_adjust_quorum_for_small_cluster_`.
     */
    std::atomic<bool> quorum_auto_adjusted_{false};

    /**
     * If `true`, state machine commit will be paused.
     */
    std::atomic<bool> sm_commit_paused_;

    /**
     * Number of snapshot installs that paused the state machine commit.
     * Commit is paused while it is non-zero or `sm_commit_paused_` is set.
     */
    std::atomic<size_t> snp_install_pauses_;

    /**
     * If `true`, the background thread is doing state machine execution.
     */
    std::atomic<bool> sm_commit_exec_in_progress_;

    /**
     * Event awaiter notified when `sm_commit_exec_in_progress_` becomes `false`.
     */
    EventAwaiter* ea_sm_commit_exec_in_progress_;

    /**
     * Server ID indicates the candidate for the next leader,
     * as a part of leadership takeover task.
     */
    std::atomic<int32> next_leader_candidate_;

    /**
     * Timer that will start at pausing write.
     */
    timer_helper reelection_timer_;

    /**
     * (Read-only)
     * `true` if this server is a learner. Will not participate
     * leader election.
     */
    bool im_learner_;

    /**
     * `true` if this server is in the middle of
     * `append_entries` handler.
     */
    std::atomic<bool> serving_req_;

    /**
     * Number of steps remaining to turn off this server.
     * Will be triggered once this server is removed from the cluster.
     * Protected by `lock_`.
     */
    int32 steps_to_down_;

    /**
     * `true` if this server is creating a snapshot.
     * Only one snapshot creation is allowed at a time.
     */
    std::atomic<bool> snp_in_progress_;

    /**
     * `true` if a manual snapshot creation is scheduled by the user.
     */
    std::atomic<bool> snp_creation_scheduled_;

    /**
     * Non-null if a manual snapshot creation is cheduled by the user.
     */
    ptr< cmd_result<uint64_t> > sched_snp_creation_result_;

    /**
     * (Read-only, but its contents will change)
     * Server context.
     */
    std::unique_ptr<context> ctx_;

    /**
     * Scheduler.
     */
    ptr<delayed_task_scheduler> scheduler_;

    /**
     * Election timeout handler.
     */
    timer_task<void>::executor election_exec_;

    /**
     * Election timer.
     */
    ptr<delayed_task> election_task_;

    /**
     * The time when the election timer was reset last time.
     */
    timer_helper last_election_timer_reset_;

    /**
     * Map of {Server ID, `peer` instance},
     * protected by `lock_`.
     */
    std::unordered_map<int32, ptr<peer>> peers_;

    /**
     * Map of {server ID, connection to corresponding server},
     * protected by `lock_`.
     */
    std::unordered_map<int32, ptr<rpc_client>> rpc_clients_;

    /**
     * Map of {server ID, auto-forwarding components}.
     */
    std::unordered_map<int32, ptr<auto_fwd_pkg>> auto_fwd_pkgs_;

    /**
     * Definition of request-response pairs.
     */
    struct auto_fwd_req_resp {
        /**
         * Request.
         */
        ptr<req_msg> req;

        /**
         * Corresponding (future) response.
         */
        ptr<cmd_result<ptr<buffer>>> resp;
    };

    /**
     * Queue of request-response pairs for auto-forwarding (async mode only).
     */
    std::list<auto_fwd_req_resp> auto_fwd_reqs_;

    /**
     * Lock for auto-forwarding queue.
     */
    std::mutex auto_fwd_reqs_lock_;

    /**
     * Current role of this server.
     */
    std::atomic<srv_role> role_;

    /**
     * (Read-only, but its contents will change)
     * Server status (term and vote).
     */
    ptr<srv_state> state_;

    /**
     * (Read-only)
     * Log store instance.
     */
    ptr<log_store> log_store_;

    /**
     * (Read-only)
     * State machine instance.
     */
    ptr<state_machine> state_machine_;

    /**
     * Election timeout count while receiving snapshot.
     * This happens when the sender (i.e., leader) is too slow
     * so that cannot send message before election timeout.
     */
    std::atomic<ulong> et_cnt_receiving_snapshot_;

    /**
     * Number of the last saved last snapshot object, protected by `lock_`.
     * An install whose number is not the current one when it takes `lock_`
     * again was superseded by a later last object.
     */
    ulong last_obj_save_seq_;

    /**
     * (Read-only)
     * The first snapshot distance.
     */
    uint32_t first_snapshot_distance_;

    /**
     * (Read-only)
     * Logger instance.
     */
    ptr<logger> l_;

    /**
     * (Read-only)
     * Random generator for timeout.
     */
    std::function<int32()> rand_timeout_;

    /**
     * Previous config for debugging purpose, protected by `config_lock_`.
     */
    ptr<cluster_config> stale_config_;

    /**
     * Current (committed) cluster config, protected by `config_lock_`.
     */
    ptr<cluster_config> config_;

    /**
     * Lock for cluster config.
     */
    mutable std::mutex config_lock_;

    /**
     * Latest uncommitted cluster config changed from `config_`,
     * protected by `lock_`. `nullptr` if `config_` is the latest one.
     */
    ptr<cluster_config> uncommitted_config_;

    /**
     * Server that is preparing to join,
     * protected by `lock_`.
     */
    ptr<peer> srv_to_join_;

    /**
     * The snapshot transfers of a join. An attempt starts with a new
     * transfer, and when the transfer goes back to an offset that the
     * attempt has acknowledged. An attempt fails when it acknowledged
     * objects but did not get past the most objects of an earlier attempt.
     */
    struct join_snapshot_attempts {
        join_snapshot_attempts() { reset(); }

        // Forgets all attempts.
        void reset();

        // Records the offset of the transfer `sync_ctx`. `true` if the
        // current attempt acknowledged one more object.
        bool record(const ptr<snapshot_sync_ctx>& sync_ctx);

        // Number of failed attempts.
        int32 failed() const { return failed_; }

        // The most objects that one attempt acknowledged.
        ulong best() const { return best_; }

    private:
        // Starts an attempt at `offset`.
        void start(ulong offset);

        // Transfer of the current attempt.
        std::weak_ptr<snapshot_sync_ctx> ctx_;

        // Last offset of the transfer.
        ulong offset_;

        // Object IDs of the current attempt: the one that it started from
        // and the ones that it acknowledged (not used for a raw snapshot).
        std::unordered_set<ulong> acked_;

        // Number of objects that the current attempt acknowledged.
        ulong acked_num_;

        ulong best_;

        // `true` if the current attempt got past `best_`.
        bool past_best_;

        int32 failed_;
    };

    /**
     * The join of `srv_to_join_`, protected by `lock_`, except
     * `snp_retry_required_`.
     */
    struct join_state {
        join_state() : seq_(0), log_idx_(0), snp_retry_required_(false) {}

        // Starts the join of the server `conf`. Returns its number.
        ulong start(ptr<srv_config> conf) {
            conf_ = std::move(conf);
            log_idx_ = 0;
            snp_.reset();
            progress_timer_.reset();
            return ++seq_;
        }

        // Config of the new server.
        ptr<srv_config> conf_;

        // Number of the join. Its heartbeat task carries it, so that the
        // task of an ended join does nothing for a later join of the same
        // server.
        ulong seq_;

        // The largest log index that the new server reported.
        ulong log_idx_;

        // Time since the join last advanced.
        timer_helper progress_timer_;

        join_snapshot_attempts snp_;

        // `true` if `sync_log_to_new_srv` needs to be called again upon
        // the next heartbeat of the current join. Cleared when the join ends.
        std::atomic<bool> snp_retry_required_;
    };

    join_state join_;

    /**
     * Server that is agreed to leave,
     * protected by `lock_`.
     */
    ptr<peer> srv_to_leave_;

    /**
     * Target log index number containing the config that
     * this server is actually removed.
     * Connection to `srv_to_leave_` should be kept until this log.
     */
    ulong srv_to_leave_target_idx_;

    /**
     * Lock of entire Raft operation.
     */
    mutable std::recursive_mutex lock_;

    /**
     * Lock of handling client request and role change.
     */
    std::recursive_mutex cli_lock_;

    /**
     * Condition variable to invoke BG commit thread.
     */
    std::condition_variable commit_cv_;

    /**
     * Lock for `commit_cv_`.
     */
    std::mutex commit_cv_lock_;

    /**
     * Lock to allow only one thread for commit.
     */
    std::mutex commit_lock_;

    /**
     * Lock for auto forwarding.
     */
    std::mutex rpc_clients_lock_;

    /**
     * Client requests waiting for replication.
     * Only used in blocking mode.
     */
    std::map<uint64_t, ptr<commit_ret_elem>> commit_ret_elems_;

    /**
     * Lock for `commit_ret_elems_`.
     */
    std::mutex commit_ret_elems_lock_;

    /**
     * Lock for `sm_commit_notifier_running_` and `sm_commit_notifier_rescan_`.
     */
    std::mutex sm_commit_notifier_lock_;

    /**
     * Set while a thread runs `scan_sm_commit_and_notify`, including the
     * handlers it calls. One scan runs at a time, so the scans deliver in
     * turn, and `shutdown` waits on `sm_commit_notifier_cv_` until it is
     * cleared. A thread that finds it set sets `sm_commit_notifier_rescan_`
     * and returns, and the running scan scans again.
     */
    bool sm_commit_notifier_running_{false};

    bool sm_commit_notifier_rescan_{false};

    std::condition_variable sm_commit_notifier_cv_;

    /**
     * Map of state machine watchers.
     */
    std::map<uint64_t, sm_watcher_elem> sm_watchers_;

    /**
     * Lock for `sm_watchers_`.
     */
    std::mutex sm_watchers_lock_;

    /**
     * Condition variable to invoke Raft server for
     * notifying the termination of BG commit thread.
     */
    std::condition_variable ready_to_stop_cv_;

    /**
     * Lock for `read_to_stop_cv_`.
     */
    std::mutex ready_to_stop_cv_lock_;

    /**
     * (Read-only)
     * Response handler.
     */
    rpc_handler resp_handler_;

    /**
     * (Read-only)
     * Extended response handler.
     */
    rpc_handler ex_resp_handler_;

    /**
     * Last snapshot instance.
     */
    ptr<snapshot> last_snapshot_;

    /**
     * Lock for `last_snapshot_`.
     */
    mutable std::mutex last_snapshot_lock_;

    /**
     * Timer that will be reset on becoming a leader.
     */
    timer_helper leadership_transfer_timer_;

    /**
     * Timer that will be used for status checking
     * for each heartbeat period.
     */
    timer_helper status_check_timer_;

    /**
     * Timer that will be used for tracking the time that
     * this server is blocked from leader election.
     */
    timer_helper vote_init_timer_;

    /**
     * The term when `vote_init_timer_` was reset.
     */
    std::atomic<ulong> vote_init_timer_term_;

    /**
     * Term of a leadership takeover refused because of
     * `get_unapplied_voter_change_idx`, 0 if none. Its force vote runs
     * at the first election timeout of that term that passes the check.
     */
    std::atomic<ulong> refused_takeover_term_{0};

    /**
     * This flag is true only for the first execution of commit. Useful when we
     * need to detect the case when we commiting log store to state-machine during
     * server startup.
     */
    std::atomic<bool> initial_commit_exec_{true};

    /**
     * (Experimental)
     * Used when `raft_params::parallel_log_appending_` is set.
     * Follower will wait for the asynchronous log appending using
     * this event awaiter.
     *
     * WARNING: We are assuming that only one thraed is using this
     *          awaiter at a time, by the help of `lock_`.
     */
    EventAwaiter* ea_follower_log_append_;

    /**
     * Used when `raft_params::parallel_log_appending_` and streaming mode
     * are both enabled. Instead of blocking in `handle_append_entries` waiting
     * for log durability, the follower defers the response and queues a promise
     * here. `notify_log_append_completion` fulfills promises once entries
     * become durable, which triggers the ASIO layer to send the response.
     */
    struct pending_follower_resp
    {
        ulong last_entry_idx;
        ulong last_entry_term;
        ptr<cmd_result<ptr<buffer>>> promise;
    };
    std::mutex pending_follower_resps_lock_; // may be locked while holding lock_
    std::deque<pending_follower_resp> pending_follower_resps_;

    /**
     * If `true`, test mode is enabled.
     */
    std::atomic<bool> test_mode_flag_;

    /**
     * If `true`, this server is marked down by itself.
     */
    std::atomic<bool> self_mark_down_;

    /**
     * If `true`, this server is marked down by the leader.
     */
    std::atomic<bool> excluded_from_the_quorum_;

    /**
     * Term whose leader is proven invalid, because it tried to roll back
     * committed logs. `is_from_rejected_leader` denies its `AppendEntries`,
     * `InstallSnapshot`, join and leave requests and out-of-log-range
     * warnings, except snapshots to a server that was already catching up
     * for a join when the marker was set. A step-down that a leave of this
     * term started is cancelled, unless a committed config has removed this
     * server. Set only by a refused append, so never while a snapshot is
     * received. Kept only in memory, so it is lost at a restart.
     * 0 if there is none.
     */
    std::atomic<ulong> rejected_leader_term_;

    /**
     * Term of the leave request that started the `steps_to_down_` countdown,
     * 0 if none. Accessed only under `lock_`.
     */
    ulong accepted_leave_term_;

    /**
     * Timer that will be reset on receiving
     * a valid `AppendEntries` request.
     */
    timer_helper last_rcvd_valid_append_entries_req_;

    /**
     * Timer that will be reset on receiving
     * a `AppendEntries` request including invalid one too.
     */
    timer_helper last_rcvd_append_entries_req_;

    /**
     * When tracking peers' SM index mode is on, this is the target
     * log index to invoke the client request's callback.
     * It is set to `min(healthy peers' SM commit index)`.
     *
     * Protected by `lock_`.
     */
    std::atomic<uint64_t> sm_commit_notifier_target_idx_;

    /**
     * When tracking peers' SM index mode is on, this is set to
     * the last log index that client requests are notified.
     *
     * Protected by `lock_`.
     */
    std::atomic<uint64_t> sm_commit_notifier_notified_idx_;
};

} // namespace nuraft;

#endif //_RAFT_SERVER_HXX_
