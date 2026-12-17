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

#include "raft_server.hxx"

#include "client_req_stream.hxx"
#include "cluster_config.hxx"
#include "context.hxx"
#include "event_awaiter.hxx"
#include "rpc_cli_factory.hxx"
#include "tracer.hxx"

#include <atomic>
#include <cassert>
#include <sstream>
#include <string>
#include <vector>

namespace nuraft {

struct raft_server::auto_fwd_pkg {
    explicit auto_fwd_pkg(int32 leader_id) : leader_id_(leader_id) {}

    /**
     * ID of the leader that the clients connect to.
     */
    const int32 leader_id_;

    /**
     * Available RPC clients.
     */
    std::list<ptr<rpc_client>> rpc_client_idle_;

    /**
     * RPC clients in use.
     */
    std::unordered_set<ptr<rpc_client>> rpc_client_in_use_;

    /**
     * Mutex.
     */
    std::mutex lock_;

    /**
     * Event awaiter.
     */
    EventAwaiter ea_;
};

ptr< cmd_result< ptr<buffer> > > raft_server::add_srv(const srv_config& srv)
{
    ptr<buffer> buf(srv.serialize());
    ptr<log_entry> log( cs_new<log_entry>
                        ( 0, buf, log_val_type::cluster_server ) );
    ptr<req_msg> req = cs_new<req_msg>
                       ( (ulong)0, msg_type::add_server_request, 0, 0,
                         (ulong)0, (ulong)0, (ulong)0 );
    req->log_entries().push_back(log);
    return send_msg_to_leader(req);
}

ptr< cmd_result< ptr<buffer> > > raft_server::remove_srv(const int srv_id)
{
    ptr<buffer> buf(buffer::alloc(sz_int));
    buf->put(srv_id);
    buf->pos(0);
    ptr<log_entry> log(cs_new<log_entry>(0, buf, log_val_type::cluster_server));
    ptr<req_msg> req = cs_new<req_msg>
                       ( (ulong)0, msg_type::remove_server_request, 0, 0,
                         (ulong)0, (ulong)0, (ulong)0 );
    req->log_entries().push_back(log);
    return send_msg_to_leader(req);
}

ptr< cmd_result< ptr<buffer> > > raft_server::append_entries
                                 ( const std::vector< ptr<buffer> >& logs )
{
    return append_entries_ext(logs, req_ext_params());
}

ptr< cmd_result< ptr<buffer> > > raft_server::append_entries_ext
                                 ( const std::vector< ptr<buffer> >& logs,
                                   const req_ext_params& ext_params )
{
    if (logs.size() == 0) {
        ptr<buffer> result(nullptr);
        p_in("return null as log size is zero\n");
        return cs_new< cmd_result< ptr<buffer> > >(result);
    }

    ptr<req_msg> req = cs_new<req_msg>
                       ( ext_params.expected_term_, msg_type::client_request, 0, 0,
                         (ulong)0, (ulong)0, (ulong)0 ) ;
    for (auto it = logs.begin(); it != logs.end(); ++it) {
        ptr<buffer> buf = *it;
        // Just in case when user forgot to reset the position.
        buf->pos(0);
        ptr<log_entry> log( cs_new<log_entry>
                            ( 0, *it, log_val_type::app_log ) );
        req->log_entries().push_back(log);
    }

    return send_msg_to_leader(req, ext_params);
}


ptr< cmd_result< ptr<buffer> > > raft_server::flip_learner_flag(int32 srv_id, bool to)
{
    recur_lock(lock_);
    ptr<cmd_result<ptr<buffer>>> ret = cs_new<cmd_result<ptr<buffer>>>(nullptr);
    cmd_result_code admission = admit_membership_change();
    if (admission != cmd_result_code::OK) {
        ret->set_result_code(admission);
        return ret;
    }

    ptr<cluster_config> new_conf = clone_latest_config();

    bool found = false;
    for (auto& ss: new_conf->get_servers()) {
        if (ss->get_id() != srv_id) {
            continue;
        }
        found = true;
        if (ss->is_learner() == to) {
            p_in("server %d already has learner flag set to %s\n",
                 srv_id,
                 to ? "true" : "false");
            ret->accept();
            ret->set_result_code(cmd_result_code::OK);
            return ret;
        }
        p_in("set learner flag to %s for server %d",
             to ? "true" : "false", srv_id);
        ss->set_learner(to);
        break;
    }
    if (!found) {
        p_er("server %d not found", srv_id);
        ret->set_result_code(SERVER_NOT_FOUND);
        return ret;
    }
    p_in("copy new conf buf");
    store_config_entry(new_conf);
    p_in("request append entries");
    request_append_entries();
    ret->accept();
    ret->set_result_code(OK);
    return ret;
}

namespace {

// A server of another ID can answer at the leader's endpoint. Its reply fails
// the request as an RPC error does, and the client then fails every request.
class leader_rpc_client : public rpc_client {
public:
    leader_rpc_client(ptr<rpc_client> rpc,
                      int32 leader_id,
                      const std::string& endpoint,
                      ptr<logger> l)
        : rpc_(rpc)
        , leader_id_(leader_id)
        , endpoint_(endpoint)
        , abandoned_(cs_new<std::atomic<bool>>(false))
        , logger_(l)
        {}

    void send(ptr<req_msg>& req,
              rpc_handler& when_done,
              uint64_t send_timeout_ms) __override__
    {
        if (abandoned_->load()) {
            ptr<resp_msg> no_resp;
            ptr<rpc_exception> err( cs_new<rpc_exception>(
                "abandoned client to leader " + std::to_string(leader_id_), req) );
            when_done(no_resp, err);
            return;
        }
        int32 leader_id = leader_id_;
        std::string endpoint = endpoint_;
        ptr<std::atomic<bool>> abandoned = abandoned_;
        wptr<rpc_client> rpc = rpc_;
        ptr<logger> l_ = logger_;
        rpc_handler handler =
            [req, when_done, leader_id, endpoint, abandoned, rpc, l_]
            (ptr<resp_msg>& resp, ptr<rpc_exception>& err) {
                if (err || !resp || resp->get_src() == leader_id) {
                    when_done(resp, err);
                    return;
                }
                abandoned->store(true);
                ptr<rpc_client> rpc_cli = rpc.lock();
                if (rpc_cli) rpc_cli->abandon();
                std::string msg = "reply from server " +
                                  std::to_string(resp->get_src()) +
                                  " at endpoint " + endpoint +
                                  " of leader " + std::to_string(leader_id);
                static timer_helper log_timer(1000 * 1000, true);
                int log_lv = log_timer.timeout_and_reset() ? L_WARN : L_TRACE;
                p_lv(log_lv, "%s, fail the request", msg.c_str());
                ptr<resp_msg> no_resp;
                ptr<rpc_exception> other_server( cs_new<rpc_exception>(msg, req) );
                when_done(no_resp, other_server);
            };
        rpc_->send(req, handler, send_timeout_ms);
    }

    uint64_t get_id() const __override__ { return rpc_->get_id(); }

    bool is_abandoned() const __override__ {
        return abandoned_->load() || rpc_->is_abandoned();
    }

    bool supports_pipelining() const __override__ {
        return rpc_->supports_pipelining();
    }

    void abandon() __override__ {
        abandoned_->store(true);
        rpc_->abandon();
    }

private:
    ptr<rpc_client> rpc_;
    const int32 leader_id_;
    const std::string endpoint_;
    ptr<std::atomic<bool>> abandoned_;
    ptr<logger> logger_;
};

} // namespace

ptr<rpc_client> raft_server::create_leader_client(int32 leader_id) {
    static timer_helper log_timer(1000 * 1000, true);

    ptr<rpc_client_factory> factory;
    {   std::lock_guard<std::mutex> l(ctx_->ctx_lock_);
        factory = ctx_->rpc_cli_factory_;
    }
    if (!factory) {
        p_tr("client factory is empty");
        return nullptr;
    }

    ptr<srv_config> srv_conf = get_config()->get_server(leader_id);
    if (!srv_conf) {
        int log_lv = log_timer.timeout_and_reset() ? L_WARN : L_TRACE;
        p_lv(log_lv, "leader %d not in cluster config", leader_id);
        return nullptr;
    }

    ptr<rpc_client> rpc_cli =
        factory->create_client(srv_conf->get_endpoint());
    if (!rpc_cli) {
        int log_lv = log_timer.timeout_and_reset() ? L_WARN : L_TRACE;
        p_lv(log_lv, "rpc_client creation failed for %s",
             srv_conf->get_endpoint().c_str());
        return nullptr;
    }
    return cs_new<leader_rpc_client>
           (rpc_cli, leader_id, srv_conf->get_endpoint(), l_);
}

static ptr<std::exception> cancelled_error() {
    return cs_new<std::runtime_error>("Request cancelled.");
}

// No handler is set yet, so `set_result` runs none, even under a lock.
ptr< cmd_result< ptr<buffer> > > raft_server::cancelled_result() {
    ptr< cmd_result< ptr<buffer> > > ret = cs_new< cmd_result< ptr<buffer> > >();
    ptr<buffer> no_ctx;
    ptr<std::exception> err = cancelled_error();
    ret->set_result(no_ctx, err, cmd_result_code::CANCELLED);
    return ret;
}

ptr< cmd_result< ptr<buffer> > > raft_server::send_msg_to_leader
                                 ( ptr<req_msg>& req,
                                   const req_ext_params& ext_params )
{
    int32 leader_id = leader_;
    ptr<buffer> result = nullptr;
    if (leader_id == -1) {
        p_in("return null as leader does not exist in the current group");
        ptr< cmd_result< ptr<buffer> > > ret =
            cs_new< cmd_result< ptr<buffer> > >(result, cmd_result_code::NOT_LEADER);
        return ret;
    }

    if (leader_id == id_) {
        ptr<resp_msg> resp = process_req(*req, ext_params);
        if (!resp) {
            p_in("server returns null");
            ptr< cmd_result< ptr<buffer> > > ret =
                cs_new< cmd_result< ptr<buffer> > >(result, cmd_result_code::BAD_REQUEST);
            return ret;
        }

        ptr< cmd_result< ptr<buffer> > > ret = nullptr;
        if (resp->has_cb()) {
            // Blocking mode:
            //   If callback function exists, get new response message
            //   from the callback function.
            resp = resp->call_cb(resp);
        }

        if (resp->get_accepted()) {
            result = resp->get_ctx();

            if (resp->has_async_cb()) {
                // Async handler mode (only when accepted):
                //   Get handler (async_result) from the callback.
                ret = resp->call_async_cb();
            }
        }
        if (result) {
            result->pos(0);
        }

        if (!ret) {
            // In blocking mode,
            // we already have result when we reach here.
            ret = cs_new< cmd_result< ptr<buffer> > >
                  ( result, resp->get_accepted(), resp->get_result_code() );
        }
        return ret;
    }
    if (!ctx_->get_params()->auto_forwarding_) {
        // Auto-forwarding is disabled, return error.
        ptr< cmd_result< ptr<buffer> > > ret =
            cs_new< cmd_result< ptr<buffer> > >(result, cmd_result_code::NOT_LEADER);
        return ret;
    }

    // Otherwise: re-direct request to the current leader
    //            (not recommended).
    ptr<raft_params> params = ctx_->get_params();
    size_t max_conns =
        std::max(1, params->auto_forwarding_max_connections_);
    bool is_blocking_mode = (params->return_method_ == raft_params::blocking);

    ptr<rpc_client> rpc_cli;
    ptr<auto_fwd_pkg> cur_pkg = nullptr;
    {
        auto_lock(rpc_clients_lock_);
        auto entry = auto_fwd_pkgs_.find(leader_id);
        if (entry == auto_fwd_pkgs_.end()) {
            cur_pkg = cs_new<auto_fwd_pkg>(leader_id);
            auto_fwd_pkgs_[leader_id] = cur_pkg;
            p_tr("auto forwarding pkg for leader %d not found, created", leader_id);
        } else {
            cur_pkg = entry->second;
            p_ts("auto forwarding pkg for leader %d exists", leader_id);
        }
    }

    // Find available `rpc_cli`.
    do {
        std::unique_lock<std::mutex> l(cur_pkg->lock_);
        // Nothing is forwarded once the server is stopping.
        if (stopping_) return cancelled_result();
        cur_pkg->rpc_client_idle_.remove_if(
            [](const ptr<rpc_client>& cli) { return cli->is_abandoned(); } );
        // Get an idle connection.
        auto e_rpc = cur_pkg->rpc_client_idle_.begin();
        if (e_rpc == cur_pkg->rpc_client_idle_.end()) {
            // Idle connection doesn't exist,
            // check the total number of connections.
            p_tr( "no connection available, idle %zu, in-use %zu, max %zu",
                   cur_pkg->rpc_client_idle_.size(),
                   cur_pkg->rpc_client_in_use_.size(),
                   max_conns );
            if ( cur_pkg->rpc_client_idle_.size() +
                 cur_pkg->rpc_client_in_use_.size() < max_conns ) {
                // We can create more connections.
                rpc_cli = create_leader_client(leader_id);
                if (!rpc_cli) break;
                cur_pkg->rpc_client_in_use_.insert(rpc_cli);
                p_tr("created a new connection %" PRIu64, rpc_cli->get_id());

            } else {
                // Already reached the max, wait for idle connection.
                if (is_blocking_mode) {
                    // Blocking mode, sleep here.
                    l.unlock();
                    p_tr("reached max connection, wait");
                    cur_pkg->ea_.wait_ms(params->client_req_timeout_);
                    cur_pkg->ea_.reset();
                    p_tr("wake up, find an available connection");
                    continue;

                } else {
                    // Async mode, put it into the queue, and return immediately.
                    auto_lock(auto_fwd_reqs_lock_);
                    // The cancellations swap the queue under this lock, so check again.
                    if (stopping_) return cancelled_result();

                    auto_fwd_req_resp req_resp_pair;
                    req_resp_pair.req = req;
                    req_resp_pair.resp = cs_new< cmd_result< ptr<buffer> > >();

                    auto_fwd_reqs_.push_back(req_resp_pair);
                    p_tr("reached max connection, put into the queue, %zu elems",
                         auto_fwd_reqs_.size());
                    return req_resp_pair.resp;
                }
            }
        } else {
            // Put the idle connection to in-use list.
            rpc_cli = *e_rpc;
            cur_pkg->rpc_client_idle_.pop_front();
            cur_pkg->rpc_client_in_use_.insert(rpc_cli);
            p_ts("idle connection %" PRIu64, rpc_cli->get_id());
        }
        break;
    } while(true);

    if (!rpc_cli) {
        return cs_new< cmd_result< ptr<buffer> > >(result, cmd_result_code::NOT_LEADER);
    }

    ptr< cmd_result< ptr<buffer> > >
        presult( cs_new< cmd_result< ptr<buffer> > >() );

    rpc_handler handler = std::bind( &raft_server::auto_fwd_resp_handler,
                                     this,
                                     presult,
                                     cur_pkg,
                                     rpc_cli,
                                     std::placeholders::_1,
                                     std::placeholders::_2 );
    rpc_cli->send(req, handler, params->auto_forwarding_req_timeout_);

    if (params->return_method_ == raft_params::blocking) {
        presult->get();
    }

    return presult;
}

namespace {

// The new client whose first `send` in `auto_fwd_release_rpc_cli` runs on this thread.
thread_local const rpc_client* replacement_in_send = nullptr;

// Sets `replacement_in_send` to `cli` for its scope.
struct replacement_send_scope {
    explicit replacement_send_scope(const rpc_client* cli)
        : prev_(replacement_in_send) { replacement_in_send = cli; }
    ~replacement_send_scope() { replacement_in_send = prev_; }
    const rpc_client* prev_;
};

} // namespace

void raft_server::auto_fwd_release_rpc_cli( ptr<auto_fwd_pkg> cur_pkg,
                                            ptr<rpc_client> rpc_cli )
{
    ptr<raft_params> params = ctx_->get_params();
    size_t max_conns =
        std::max(1, params->auto_forwarding_max_connections_);
    bool is_blocking_mode = (params->return_method_ == raft_params::blocking);

    auto put_back_to_idle_list = [&cur_pkg, &rpc_cli, max_conns, this]() {
        cur_pkg->rpc_client_in_use_.erase(rpc_cli);
        cur_pkg->rpc_client_idle_.push_front(rpc_cli);
        p_ts( "release connection %" PRIu64 ", idle %zu, in-use %zu, max %zu",
              rpc_cli->get_id(),
              cur_pkg->rpc_client_idle_.size(),
              cur_pkg->rpc_client_in_use_.size(),
              max_conns );
    };

    std::unique_lock<std::mutex> l(cur_pkg->lock_);
    if (is_blocking_mode) {
        // Blocking mode, put the connection back to idle list,
        // and wake up the sleeping thread.
        put_back_to_idle_list();
        cur_pkg->ea_.invoke();

    } else {
        // Async mode, send the request in the queue.
        if (stopping_) {
            // Nothing is sent once the server is stopping: cancel the waiting requests.
            std::list<auto_fwd_req_resp> reqs = take_auto_fwd_reqs();
            put_back_to_idle_list();
            l.unlock();
            size_t num_cancelled = cancel_auto_fwd_reqs(reqs);
            if (num_cancelled) {
                p_in("server is stopping, cancelled %zu waiting requests",
                     num_cancelled);
            }
            return;
        }

        bool failed_in_send = (rpc_cli.get() == replacement_in_send);
        bool replaced = false;
        if (failed_in_send || rpc_cli->is_abandoned()) {
            // An abandoned client fails a request without sending it: replace it.
            cur_pkg->rpc_client_in_use_.erase(rpc_cli);
            rpc_cli.reset();
            {   auto_lock(auto_fwd_reqs_lock_);
                if (auto_fwd_reqs_.empty()) return;
            }
            // Replacing a replacement that failed inline would recurse once per
            // waiting request.
            if (!failed_in_send && leader_ == cur_pkg->leader_id_) {
                rpc_cli = create_leader_client(cur_pkg->leader_id_);
            }
            if (!rpc_cli) {
                l.unlock();
                size_t num_failed = fail_auto_fwd_reqs_without_client();
                if (num_failed) {
                    p_wn( "no client to leader %d (current leader %d), "
                          "%zu waiting requests failed",
                          cur_pkg->leader_id_, leader_.load(), num_failed );
                }
                return;
            }
            cur_pkg->rpc_client_in_use_.insert(rpc_cli);
            replaced = true;
        }

        std::unique_lock<std::mutex> ll(auto_fwd_reqs_lock_);
        if (!auto_fwd_reqs_.empty()) {
            auto_fwd_req_resp entry = *auto_fwd_reqs_.begin();
            auto_fwd_reqs_.pop_front();
            p_tr( "found waiting request in the queue, remaining elems %zu",
                  auto_fwd_reqs_.size() );
            ll.unlock();

            rpc_handler handler = std::bind( &raft_server::auto_fwd_resp_handler,
                                             this,
                                             entry.resp,
                                             cur_pkg,
                                             rpc_cli,
                                             std::placeholders::_1,
                                             std::placeholders::_2 );

            // Should be unlocked before calling `send`, as resp handler can be
            // invoked in the same thread in case of error.
            l.unlock();
            replacement_send_scope marker
                ( replaced ? rpc_cli.get() : replacement_in_send );
            rpc_cli->send(entry.req, handler, params->auto_forwarding_req_timeout_);

        } else {
            // If no request is waiting, put the connection back to idle list.
            ll.unlock();
            put_back_to_idle_list();
        }
    }
}

void raft_server::auto_fwd_resp_handler( ptr<cmd_result<ptr<buffer>>> presult,
                                         ptr<auto_fwd_pkg> cur_pkg,
                                         ptr<rpc_client> rpc_cli,
                                         ptr<resp_msg>& resp,
                                         ptr<rpc_exception>& err )
{
    ptr<buffer> resp_ctx(nullptr);
    ptr<std::exception> perr;
    cmd_result_code code = cmd_result_code::OK;

    if (err) {
        perr = err;
        code = cmd_result_code::FAILED;
    } else {
        if (resp->get_accepted()) {
            resp_ctx = resp->get_ctx();
            presult->accept();
        }
        code = resp->get_result_code();
    }

    presult->set_result(resp_ctx, perr, code);
    auto_fwd_release_rpc_cli(cur_pkg, rpc_cli);
}

size_t raft_server::fail_auto_fwd_reqs(const std::list<auto_fwd_req_resp>& reqs,
                                       cmd_result_code code,
                                       const ptr<std::exception>& err) {
    for (auto& ee: reqs) {
        ptr<buffer> no_ctx;
        ptr<std::exception> ee_err = err;
        ee.resp->set_result(no_ctx, ee_err, code);
    }
    return reqs.size();
}

size_t raft_server::fail_auto_fwd_reqs_without_client() {
    std::list<auto_fwd_req_resp> failed_reqs;
    {   auto_lock(rpc_clients_lock_);
        std::vector<std::unique_lock<std::mutex>> pkg_locks;
        bool client_in_use = false;
        for (auto& entry: auto_fwd_pkgs_) {
            pkg_locks.emplace_back(entry.second->lock_);
            if (!entry.second->rpc_client_in_use_.empty()) {
                client_in_use = true;
                break;
            }
        }
        if (!client_in_use) {
            failed_reqs = take_auto_fwd_reqs();
        }
    }
    // These requests were never sent.
    return fail_auto_fwd_reqs(failed_reqs, cmd_result_code::NOT_LEADER, nullptr);
}

std::list<raft_server::auto_fwd_req_resp> raft_server::take_auto_fwd_reqs() {
    std::list<auto_fwd_req_resp> reqs;
    auto_lock(auto_fwd_reqs_lock_);
    reqs.swap(auto_fwd_reqs_);
    return reqs;
}

size_t raft_server::cancel_auto_fwd_reqs(const std::list<auto_fwd_req_resp>& reqs) {
    return fail_auto_fwd_reqs(reqs, cmd_result_code::CANCELLED, cancelled_error());
}

void raft_server::cleanup_auto_fwd_pkgs() {
    auto_lock(rpc_clients_lock_);
    for (auto& entry: auto_fwd_pkgs_) {
        ptr<auto_fwd_pkg> pkg = entry.second;
        pkg->ea_.invoke();
        auto_lock(pkg->lock_);
        p_in("srv %d, in-use %zu, idle %zu",
             entry.first,
             pkg->rpc_client_in_use_.size(),
             pkg->rpc_client_idle_.size());
        for (auto& ee: pkg->rpc_client_in_use_) {
            p_tr("use count %zu", ee.use_count());
        }
        for (auto& ee: pkg->rpc_client_idle_) {
            p_tr("use count %zu", ee.use_count());
        }
        pkg->rpc_client_idle_.clear();
        pkg->rpc_client_in_use_.clear();
    }
    auto_fwd_pkgs_.clear();
}

ptr<client_req_stream> raft_server::open_client_req_stream(
    uint64_t send_timeout_ms)
{
    // Term first: `update_term` clears `leader_` and demotes `role_` before it
    // stores the new term, so the leader read below is not one of an earlier
    // term.
    ulong term = state_->get_term();
    if (term == 0) {
        p_tr("open_client_req_stream: term is 0; cluster not yet "
             "initialized");
        return nullptr;
    }

    int32 leader = get_leader();
    if (leader == -1) {
        p_tr("open_client_req_stream: no current leader");
        return nullptr;
    }

    // The leader of a term in which it tried to roll back committed logs is
    // refused for the whole term.
    if (term == rejected_leader_term_) {
        p_tr("open_client_req_stream: leader %d of term %" PRIu64 " is refused",
             leader, term);
        return nullptr;
    }

    if (leader == id_) {
        return cs_new<client_req_stream>(*this, term,
                                         /*rpc=*/ ptr<rpc_client>(),
                                         send_timeout_ms);
    }

    ptr<rpc_client> rpc = create_leader_client(leader);
    if (!rpc) {
        return nullptr;
    }

    return cs_new<client_req_stream>(*this, term, rpc, send_timeout_ms);
}

} // namespace nuraft;

