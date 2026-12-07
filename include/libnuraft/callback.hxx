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

#ifndef _CALLBACK_H_
#define _CALLBACK_H_

#include "req_msg.hxx"
#include "resp_msg.hxx"

#include <cstdint>
#include <functional>
#include <string>

namespace nuraft {

class cb_func {
public:
    enum Type {
        /**
         * Got request from peer or client.
         * ctx: pointer to request.
         */
        ProcessReq = 1,

        /**
         * Got append entry response from peer.
         * ctx: pointer to new matched index number.
         */
        GotAppendEntryRespFromPeer = 2,

        /**
         * Appended logs and executed pre-commit locally.
         * Happens on leader only.
         * ctx: pointer to last log number.
         */
        AppendLogs = 3,

        /**
         * Heartbeat timer wakes up.
         * Happens on leader only.
         * ctx: pointer to last log number.
         */
        HeartBeat = 4,

        /**
         * Joined a cluster.
         * Happens on follower only.
         * ctx: pointer to cluster config.
         */
        JoinedCluster = 5,

        /**
         * Became a leader.
         * ctx: pointer to term number.
         */
        BecomeLeader = 6,

        /**
         * Request append entries to followers.
         * Happens on leader only.
         */
        RequestAppendEntries = 7,

        /**
         * Save snapshot chunk or object, in receiver's side.
         * ctx: snapshot_sync_req.
         */
        SaveSnapshot = 8,

        /**
         * Committed a new config.
         * ctx: pointer to log index of new config.
         */
        NewConfig = 9,

        /**
         * Removed from a cluster.
         * Happens on follower only.
         * ctx: null.
         */
        RemovedFromCluster = 10,

        /**
         * Became a follower.
         * ctx: pointer to term number.
         *
         * Can be invoked by the thread that commits (the commit thread or a
         * global worker) while it holds `commit_lock_`, when a candidate
         * applies a config that takes away a voter: `create_snapshot()` with
         * `serialize_commit_` or `shutdown()` hangs there.
         */
        BecomeFollower = 11,

        /**
         * The difference of committed log index between the follower and the
         * master became smaller than a user-specified threshold.
         * Happens on follower only.
         * ctx: null.
         */
        BecomeFresh = 12,

        /**
         * The difference of committed log index between the follower and the
         * master became larger than a user-specified threshold.
         * Happens on follwer only.
         * ctx: null
         */
        BecomeStale = 13,

        /**
         * Got append entry request from leader.
         * It will be invoked only for acceptable logs.
         * ctx: pointer to request.
         */
        GotAppendEntryReqFromLeader = 14,

        /**
         * This node is out of log range, which means that
         * leader has no valid log or snapshot to send for this node.
         * ctx: pointer to `OutOfLogRangeWarningArgs`.
         */
        OutOfLogRangeWarning = 15,

        /**
         * New connection is established.
         * Mostly this event happens in below cases:
         *   1) Leader sends message to follower, then follower will fire
         *      this event.
         *   2) Candidate sends vote request to peer, then the peer (receiver)
         *      will fire this event.
         * ctx: pointer to `ConnectionArgs`.
         */
        ConnectionOpened = 16,

        /**
         * Connection is closed.
         * ctx: pointer to `ConnectionArgs`.
         */
        ConnectionClosed = 17,

        /**
         * Invoked when a session receives a message from the valid leader
         * first time. This callback is preceded by `ConnectionOpened`
         * event.
         * ctx: pointer to `ConnectionArgs`.
         */
        NewSessionFromLeader = 18,

        /**
         * Executed a log in the state machine.
         * ctx: pointer to the log index.
         */
        StateMachineExecution = 19,

        /**
         * Just sent an append entries request.
         * ctx: pointer to `req_msg` instance.
         */
        SentAppendEntriesReq = 20,

        /**
         * Just received an append entries request.
         * ctx: pointer to `req_msg` instance.
         */
        ReceivedAppendEntriesReq = 21,

        /**
         * Just sent an append entries response.
         * ctx: pointer to `resp_msg` instance.
         */
        SentAppendEntriesResp = 22,

        /**
         * Just received an append entries response.
         * ctx: pointer to `resp_msg` instance.
         */
        ReceivedAppendEntriesResp = 23,

        /**
         * When cluster size is 2 and `auto_adjust_quorum_for_small_cluster_` is on,
         * this server attempts to adjust the quorum size to 1.
         * ctx: null
         */
        AutoAdjustQuorum = 24,

        /**
         * Adding a server failed: the new server refused to join or to
         * sync its log, its RPCs failed or a server of another ID answered
         * them, or the join stopped advancing (see `raft_server::add_srv`).
         * If the new server refused a request with a higher term, this
         * server steps down, and the server can be added again once this
         * server is the leader again.
         * Invoked with the server lock held, on the thread of a response,
         * a timer, or a membership change call such as `add_srv`.
         * ctx: null
         */
        ServerJoinFailed = 25,

        /**
         * Snapshot creation begins.
         * ctx: pointer to `uint64_t` (committed_idx).
         */
        SnapshotCreationBegin = 26,

        /**
         * Got a resgination request either automatically or manually.
         * ctx: null.
         */
        ResignationFromLeader = 27,

        /**
         * Initial batch of entries commited.
         * Useful on server init when server startup from
         * huge log storage.
         * ctx: null
         */
        InitialBatchCommited = 28,

        /**
         * Called before log is appended to the entries on leader node.
         * ctx: pointer to the ptr<log_entry>
         */
        PreAppendLogLeader = 29,

        /**
         * Called when appending a log fails.
         * Happens on leader only.
         * ctx: pointer to the ptr<log_entry>
         */
        AppendLogFailed = 30,

        /**
         * Called before log is appended to the entries on follower node.
         * ctx: pointer to the ptr<log_entry>
         */
        PreAppendLogFollower = 31,

        /**
         * When a peer RPC errors count exceeds raft_server::limits.warning_limit_, or
         * a peer doesn't respond for a long time (raft_params::leadership_expiry_),
         * the peer is considered lost.
         * ctx: null.
         */
        FollowerLost = 32,

        /**
         * When the server receives a misbehaving message from a peer,
         * the callback has the ability to either ignore the message
         * or respond normally by adjusting ReqResp.resp as indicated by ctx.
         *
         * Furthermore, the callback can opt to terminate
         * if the situation is deemed critical.
         *
         * ctx: pointer to `ReqResp` instance.
         */
        ReceivedMisbehavingMessage = 33,

        /**
         * A peer claiming to be leader sent an `append_entries` request
         * whose rollback point is at or before this node's committed index,
         * so applying it would roll back committed log entries. Refused
         * instead: this usually means the peer is misbehaving or
         * misconfigured, e.g. started with a stale data directory.
         *
         * ctx: pointer to `RejectedCommittedLogRollbackArgs`.
         */
        RejectedCommittedLogRollback = 34,
    };

    struct Param {
        Param(int32_t my_id = -1,
              int32_t leader_id = -1,
              int32_t peer_id = -1,
              void* _ctx = nullptr)
            : myId(my_id)
            , leaderId(leader_id)
            , peerId(peer_id)
            , ctx(_ctx)
            {}
        int32_t myId;
        int32_t leaderId;
        int32_t peerId;
        void* ctx;
    };

    struct ReqResp {
        ReqResp() : req(nullptr), resp(nullptr) {}
        req_msg* req;
        ptr<resp_msg> resp;
    };

    enum ReturnCode {
        Ok = 0,
        ReturnNull = -1,
    };

    struct OutOfLogRangeWarningArgs {
        OutOfLogRangeWarningArgs(uint64_t x = 0) : startIdxOfLeader(x) {}
        uint64_t startIdxOfLeader;
    };

    struct RejectedCommittedLogRollbackArgs {
        RejectedCommittedLogRollbackArgs(uint64_t log_idx = 0,
                                          uint64_t my_last_log_idx = 0,
                                          uint64_t quick_commit_index = 0,
                                          uint64_t sm_commit_index = 0,
                                          uint64_t log_store_start_index = 0,
                                          int32_t req_src = -1,
                                          uint64_t req_term = 0)
            : logIdx(log_idx)
            , myLastLogIdx(my_last_log_idx)
            , quickCommitIndex(quick_commit_index)
            , smCommitIndex(sm_commit_index)
            , logStoreStartIndex(log_store_start_index)
            , reqSrc(req_src)
            , reqTerm(req_term)
            {}

        /**
         * Log index where the leader wanted to start rolling back entries.
         */
        uint64_t logIdx;

        /**
         * This node's own last log index.
         */
        uint64_t myLastLogIdx;

        /**
         * This node's `quick_commit_index_`.
         */
        uint64_t quickCommitIndex;

        /**
         * This node's `sm_commit_index_`.
         */
        uint64_t smCommitIndex;

        /**
         * This node's log store start index.
         */
        uint64_t logStoreStartIndex;

        /**
         * Server ID the offending request claims to be from.
         */
        int32_t reqSrc;

        /**
         * Term of the offending request.
         */
        uint64_t reqTerm;
    };

    struct ConnectionArgs {
        ConnectionArgs(uint64_t id = 0,
                       const std::string& addr = std::string(),
                       uint32_t p = 0,
                       int32_t srv_id = -1,
                       bool is_leader = false)
            : sessionId(id), address(addr), port(p)
            , srvId(srv_id), isLeader(is_leader) {}
        /**
         * ID of session.
         */
        uint64_t sessionId;

        /**
         * Endpoint address.
         */
        std::string address;

        /**
         * Endpoint port.
         */
        uint32_t port;

        /**
         * Endpoint server ID if given.
         */
        int32_t srvId;

        /**
         * `true` if the endpoint server is leader.
         */
        bool isLeader;
    };

    using func_type = std::function<ReturnCode(Type, Param*)>;

    cb_func() : func(nullptr) {}

    cb_func(func_type _func) : func(_func) {}

    ReturnCode call(Type type, Param* param) {
        if (func) {
            return func(type, param);
        }
        return Ok;
    }

private:
    func_type func;
};

}

#endif //_CALLBACK_H_
