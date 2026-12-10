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

#include "fake_network.hxx"
#include "strfmt.hxx"

#include "logger.h"

#include <cassert>

namespace nuraft {

uint64_t raft_server_handler::mark_peer_deferred_free(ptr<peer>& pp) {
    std::lock_guard<std::mutex> l(pp->rpc_protector_);
    pp->deferred_free_rpc_id_ = pp->rpc_ ? pp->rpc_->get_id() : 0;
    return pp->deferred_free_rpc_id_;
}

bool raft_server_handler::force_recreate_peer_rpc(raft_server* srv,
                                                   ptr<peer>& pp) {
    ptr<srv_config> config = srv->get_config()->get_server(pp->get_id());
    return config && pp->recreate_rpc(config, *srv->ctx_, true);
}

void raft_server_handler::age_join_progress(raft_server* srv, int64_t ms) {
    srv->srv_to_join_progress_timer_.reset(-ms);
}

void raft_server_handler::age_peer_response(ptr<peer>& pp, int64_t ms) {
    pp->last_resp_timer_.reset(-ms);
}

// === FakeNetworkBase

FakeNetworkBase::FakeNetworkBase() {
    myLog = new SimpleLogger("./base.log", 1024, 32*1024*1024, 10);
    myLog->setLogLevel(6);
    myLog->setDispLevel(-1);
    myLog->setCrashDumpPath("./", true);
    myLog->start();
}

void FakeNetworkBase::destroy() {
    if (myLog) {
        myLog->flushAll();
        myLog->stop();
        delete myLog;
        myLog = nullptr;
    }
    nets.clear();
    SimpleLogger::shutdown();
}

void FakeNetworkBase::addNetwork(ptr<FakeNetwork>& net) {
    nets[net->getEndpoint()] = net;
}

void FakeNetworkBase::removeNetwork(const std::string& endpoint) {
    auto entry = nets.find(endpoint);
    if (entry == nets.end()) return;
    nets.erase(entry);
}

FakeNetwork* FakeNetworkBase::findNetwork(const std::string& endpoint) {
    auto entry = nets.find(endpoint);
    if (entry == nets.end()) return nullptr;
    return (entry->second).get();
}


// === FakeNetwork

FakeNetwork::FakeNetwork(const std::string& _endpoint,
                         ptr<FakeNetworkBase>& _base)
    : myEndpoint(_endpoint)
    , base(_base)
    , handler(nullptr)
    , online(true)
    , failSendsInline(false)
{}

ptr<rpc_client> FakeNetwork::create_client(const std::string& endpoint) {
    FakeNetwork* dst_net = base->findNetwork(endpoint);
    if (!dst_net) return nullptr;

    std::lock_guard<std::mutex> ll(clientsLock);
    auto entry = clients.find(endpoint);
    if (entry != clients.end()) {
        // Already exists, move it to garbage list as it will be
        // replaced below.
        staleClients.push_back(entry->second);
        clients.erase(entry);
    }

    ptr<FakeClient> ret = cs_new<FakeClient>(this, dst_net);
    clients[endpoint] = ret;
    return ret;
}

void FakeNetwork::listen(ptr<msg_handler>& _handler) {
    handler = _handler;
}

ptr<resp_msg> FakeNetwork::gotMsg(ptr<req_msg>& msg) {
    ptr<resp_msg> resp = raft_server_handler::process_req(handler.get(), *msg);
    return resp;
}

bool FakeNetwork::execReqResp(const std::string& endpoint) {
    if (endpoint.empty()) {
        // Do the same thing to all.

        std::map< std::string, ptr<FakeClient> > clients_clone;

        // WARNING:
        //   As a result of processing req or resp, client re-connection
        //   may happen and previous connection will be removed. To avoid
        //   `FakeClient` is being removed in the middle of processing,
        //   we should maintain the copy of the list to keep their
        //   reference counter greater than 0.
        {   std::lock_guard<std::mutex> ll(clientsLock);
            clients_clone = clients;
        }
        for (auto& entry: clients_clone) {
            const std::string& cur_endpoint = entry.first;
            bool ret = delieverReqTo(cur_endpoint);
            if (!ret) continue;
        }

        // Same as above.
        {   std::lock_guard<std::mutex> ll(clientsLock);
            clients_clone = clients;
        }
        for (auto& entry: clients_clone) {
            const std::string& cur_endpoint = entry.first;
            bool ret = handleRespFrom(cur_endpoint);
            if (!ret) continue;
        }
        return true;
    }

    bool ret = delieverReqTo(endpoint);
    if (!ret) return ret;

    ret = handleRespFrom(endpoint);
    return ret;
}

ptr<FakeClient> FakeNetwork::findClient(const std::string& endpoint) {
    std::lock_guard<std::mutex> ll(clientsLock);
    auto entry = clients.find(endpoint);
    if (entry == clients.end()) return nullptr;
    return entry->second;
}

bool FakeNetwork::delieverReqTo(const std::string& endpoint,
                                bool random_order)
{
    SimpleLogger* ll = base->getLogger();

    // this:                    source (sending request)
    // conn->dstNet (endpoint): destination (sending response)
    ptr<FakeClient> conn = findClient(endpoint);

    // If destination is offline, make failure.
    if (!conn->isDstOnline()) {
        _log_info(ll, "destination %s is offline", endpoint.c_str());
        return makeReqFail(endpoint, random_order);
    }

    auto pkg_entry = conn->pendingReqs.begin();
    if (pkg_entry == conn->pendingReqs.end()) return false;

    ReqPkg& pkg = *pkg_entry;

    _log_info(ll, "[BEGIN] send/process %s -> %s, %s",
              myEndpoint.c_str(), endpoint.c_str(),
              msg_type_to_string( pkg.req->get_type() ).c_str() );

    ptr<resp_msg> resp = conn->dstNet->gotMsg( pkg.req );
    _log_info(ll, "[END] send/process %s -> %s, %s",
              myEndpoint.c_str(), endpoint.c_str(),
              msg_type_to_string( pkg.req->get_type() ).c_str() );

    conn->pendingResps.push_back( FakeNetwork::RespPkg(resp, pkg.whenDone) );
    conn->pendingReqs.erase(pkg_entry);
    return true;
}

bool FakeNetwork::delieverStaleReqTo(const std::string& endpoint, bool keep_resp)
{
    SimpleLogger* ll = base->getLogger();

    // this:                    source (sending request)
    // conn->dstNet (endpoint): destination (sending response)

    ptr<FakeClient> conn = nullptr;
    for (auto& entry: staleClients) {
        if (entry->dstNet->getEndpoint() == endpoint && entry->isDstOnline() &&
            !entry->pendingReqs.empty()) {
            conn = entry;
            break;
        }
    }
    if (!conn) {
        _log_info(ll, "no stale connection to %s is available", endpoint.c_str());
        return false;
    }
    auto pkg_entry = conn->pendingReqs.begin();
    if (pkg_entry == conn->pendingReqs.end()) return false;

    ReqPkg& pkg = *pkg_entry;

    _log_info(ll, "[STALE BEGIN] send/process %s -> %s, %s",
              myEndpoint.c_str(), endpoint.c_str(),
              msg_type_to_string( pkg.req->get_type() ).c_str() );

    ptr<resp_msg> resp = conn->dstNet->gotMsg( pkg.req );
    _log_info(ll, "[STALE END] send/process %s -> %s, %s",
              myEndpoint.c_str(), endpoint.c_str(),
              msg_type_to_string( pkg.req->get_type() ).c_str() );

    // Unless asked to keep it for `handleStaleRespFrom`, ignore the response.
    if (keep_resp) {
        conn->pendingResps.push_back( FakeNetwork::RespPkg(resp, pkg.whenDone) );
    }
    conn->pendingReqs.erase(pkg_entry);
    return true;
}

void FakeNetwork::delieverAllTo(const std::string& endpoint) {
    while (delieverReqTo(endpoint));
}

bool FakeNetwork::makeReqFail(const std::string& endpoint,
                              bool random_order)
{
    // this:                    source (sending request)
    // conn->dstNet (endpoint): destination (sending response)
    ptr<FakeClient> conn = findClient(endpoint);

    auto pkg_entry = conn->pendingReqs.begin();
    if (pkg_entry == conn->pendingReqs.end()) return false;

    ReqPkg& pkg = *pkg_entry;

    SimpleLogger* ll = base->getLogger();
    _log_info(ll, "[BEGIN] make request %s -> %s failed, %s",
              myEndpoint.c_str(), endpoint.c_str(),
              msg_type_to_string( pkg.req->get_type() ).c_str() );

    ptr<resp_msg> rsp; // empty.
    ptr<rpc_exception> exp
        ( cs_new<rpc_exception>
          ( sstrfmt( "failed to send request to peer %d" )
                   .fmt( pkg.req->get_dst() ),
            pkg.req ) );
    pkg.whenDone( rsp, exp );

    _log_info(ll, "[END] make request %s -> %s failed, %s",
              myEndpoint.c_str(), endpoint.c_str(),
              msg_type_to_string( pkg.req->get_type() ).c_str() );

    conn->pendingReqs.erase(pkg_entry);
    return true;
}

void FakeNetwork::makeReqFailAll(const std::string& endpoint) {
    while (makeReqFail(endpoint));
}

bool FakeNetwork::handleRespFrom(const std::string& endpoint,
                                 bool random_order)
{
    // this:        source (sending request)
    // endpoint:    destination (sending response)
    ptr<FakeClient> conn = findClient(endpoint);

    auto pkg_entry = conn->pendingResps.begin();
    if (pkg_entry == conn->pendingResps.end()) return false;

    SimpleLogger* ll = base->getLogger();

    // Copy shared pointer for the case of reconnection,
    // as it drops all resps.
    RespPkg pkg = *pkg_entry;
    if (!pkg.resp) {
        _log_info(ll, "empty response from %s", endpoint.c_str());
        return false;
    }

    _log_info(ll, "[BEGIN] deliver response %s -> %s, %s",
              endpoint.c_str(), myEndpoint.c_str(),
              msg_type_to_string( pkg.resp->get_type() ).c_str() );

    ptr<rpc_exception> exp;
    pkg.whenDone( pkg.resp, exp );

    _log_info(ll, "[END] deliver response %s -> %s, %s",
              endpoint.c_str(), myEndpoint.c_str(),
              msg_type_to_string( pkg.resp->get_type() ).c_str() );

    conn->pendingResps.erase(pkg_entry);

    for (auto& entry: staleClients) {
        // If client re-connection happened, there will be
        // stale clients. Drop all packets of them.
        ptr<FakeClient>& cc = entry;
        cc->dropPackets();
    }
    staleClients.clear();

    return true;
}

bool FakeNetwork::handleStaleRespFrom(const std::string& endpoint)
{
    ptr<FakeClient> conn;
    for (auto& entry: staleClients)
    {
        if (entry->dstNet->getEndpoint() == endpoint &&
            !entry->pendingResps.empty())
        {
            conn = entry;
            break;
        }
    }
    if (!conn)
    {
        return false;
    }

    auto pkg_entry = conn->pendingResps.begin();
    RespPkg pkg = *pkg_entry;
    ptr<rpc_exception> exp;
    pkg.whenDone(pkg.resp, exp);
    conn->pendingResps.erase(pkg_entry);
    return true;
}

void FakeNetwork::handleAllFrom(const std::string& endpoint) {
    while (handleRespFrom(endpoint));
}

bool FakeNetwork::replaceLastPendingResp(const std::string& endpoint,
                                         ptr<resp_msg> new_resp) {
    ptr<FakeClient> conn = findClient(endpoint);
    if (!conn || conn->pendingResps.empty()) return false;
    auto& last = conn->pendingResps.back();
    last.resp = new_resp;
    return true;
}

size_t FakeNetwork::getNumPendingReqs(const std::string& endpoint) {
    ptr<FakeClient> conn = findClient(endpoint);
    if (!conn) return 0;
    return conn->pendingReqs.size();
}

size_t FakeNetwork::getNumPendingResps(const std::string& endpoint) {
    ptr<FakeClient> conn = findClient(endpoint);
    if (!conn) return 0;
    return conn->pendingResps.size();
}

ptr<req_msg> FakeNetwork::getFirstPendingReq(const std::string& endpoint) {
    ptr<FakeClient> conn = findClient(endpoint);
    if (!conn || conn->pendingReqs.empty()) return nullptr;
    return conn->pendingReqs.begin()->req;
}

uint64_t FakeNetwork::getFirstPendingReqTimeout(const std::string& endpoint) {
    ptr<FakeClient> conn = findClient(endpoint);
    if (!conn || conn->pendingReqs.empty()) return 0;
    return conn->pendingReqs.begin()->timeoutMs;
}

ptr<resp_msg> FakeNetwork::getFirstPendingResp(const std::string& endpoint) {
    ptr<FakeClient> conn = findClient(endpoint);
    if (!conn || conn->pendingResps.empty()) return nullptr;
    return conn->pendingResps.begin()->resp;
}

void FakeNetwork::stop() {
    handler = nullptr;
}

void FakeNetwork::shutdown() {
    goesOffline();

    std::lock_guard<std::mutex> ll(clientsLock);
    for (auto& entry: clients) {
        ptr<FakeClient>& cc = entry.second;
        cc->dropPackets();
    }
    clients.clear();
}


// === FakeClient
static std::atomic<uint64_t> fake_client_id_counter(1);

FakeClient::FakeClient(FakeNetwork* mother,
                       FakeNetwork* dst)
    : myId(fake_client_id_counter.fetch_add(1))
    , motherNet(mother)
    , dstNet(dst)
    , abandoned(false)
{}

FakeClient::~FakeClient() {}

void FakeClient::send(ptr<req_msg>& req,
                      rpc_handler& when_done,
                      uint64_t send_timeout_ms)
{
    SimpleLogger* ll = motherNet->getBase()->getLogger();
    _log_info(ll, "got request %s -> %s, %s",
              motherNet->getEndpoint().c_str(),
              dstNet->getEndpoint().c_str(),
              msg_type_to_string( req->get_type() ).c_str() );
    if (abandoned || motherNet->failsSendsInline()) {
        // Like `asio_rpc_client`: abandoned on failure, fails the request at once.
        abandoned = true;
        ptr<resp_msg> rsp;
        ptr<rpc_exception> exp( cs_new<rpc_exception>("abandoned client", req) );
        when_done(rsp, exp);
        return;
    }
    pendingReqs.push_back( FakeNetwork::ReqPkg(req, when_done, send_timeout_ms) );
    std::function<void(ptr<req_msg>&)> hook = motherNet->getSendHook();
    if (hook) hook(req);
}

void FakeClient::dropPackets() {
    pendingReqs.clear();
    pendingResps.clear();
}

void FakeClient::abandon() {
    // Like `asio_rpc_client`: the requests not sent yet fail. Unlike it, the
    // pending replies are kept.
    abandoned = true;
    std::list<FakeNetwork::ReqPkg> reqs;
    reqs.swap(pendingReqs);
    for (auto& pkg: reqs) {
        ptr<resp_msg> rsp;
        ptr<rpc_exception> exp( cs_new<rpc_exception>("abandoned client", pkg.req) );
        pkg.whenDone(rsp, exp);
    }
}

bool FakeClient::isDstOnline() {
    if (!dstNet) return false;
    return dstNet->isOnline();
}

uint64_t FakeClient::get_id() const {
    return myId;
}

bool FakeClient::is_abandoned() const {
    return abandoned;
}


// === FakeTimer

FakeTimer::FakeTimer(const std::string& endpoint,
                     SimpleLogger* logger)
    : myEndpoint(endpoint)
    , myLog(logger)
    {}

void FakeTimer::schedule(ptr<delayed_task>& task, int32 milliseconds) {
    {   std::lock_guard<std::mutex> l(tasksLock);
        _log_info( myLog, " --- schedule timer for %s %d %p ---",
                   myEndpoint.c_str(), task->get_type(), task.get() );
        task->reset();
        lastScheduleDelay = milliseconds;
        if (task->get_type() != invokeOnScheduleType) {
            tasks.push_back(task);
            return;
        }
        invokeOnScheduleType = -1;
    }
    task->execute();
}

void FakeTimer::cancel(ptr<delayed_task>& task) {
    cancel_impl(task);
}

void FakeTimer::invoke(int type) {
    _log_info( myLog, " --- invoke timer tasks for %s %d ---",
               myEndpoint.c_str(), type);

    std::list< ptr<delayed_task> > tasks_to_invoke;
    {   std::lock_guard<std::mutex> l(tasksLock);
        auto entry = tasks.begin();
        while (entry != tasks.end()) {
            ptr<delayed_task> cur_task = *entry;
            if (cur_task->get_type() == type) {
                entry = tasks.erase(entry);
                tasks_to_invoke.push_back(cur_task);
            } else {
                entry++;
            }
        }
    }

    for (auto& entry: tasks_to_invoke) {
        ptr<delayed_task>& cur_task = entry;
        cur_task->execute();
    }
}

size_t FakeTimer::getNumPendingTasks(int type) {
    std::lock_guard<std::mutex> l(tasksLock);

    if (type < 0) {
        // Count all.
        return tasks.size();
    }

    size_t count = 0;
    for (auto& entry: tasks) {
        ptr<delayed_task>& cur_task = entry;
        if (cur_task->get_type() == type) count++;
    }
    return count;
}

void FakeTimer::cancel_impl(ptr<delayed_task>& task) {
    std::lock_guard<std::mutex> l(tasksLock);
    auto entry = tasks.begin();
    while (entry != tasks.end()) {
        ptr<delayed_task> cur_task = *entry;
        if (cur_task.get() == task.get()) {
            entry = tasks.erase(entry);
            cur_task->cancel();
            _log_info( myLog, " --- cancel timer for %s %d %p ---",
                       myEndpoint.c_str(),
                       cur_task->get_type(),
                       cur_task.get() );

        } else {
            entry++;
        }
    }
}

}  // namespace nuraft;
