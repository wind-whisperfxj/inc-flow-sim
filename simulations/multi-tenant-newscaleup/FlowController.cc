#include <omnetpp.h>
#include <vector>
#include <limits>
#include <algorithm>
#include <cmath>
#include "FlowMsg.h"
using namespace omnetpp;
using std::vector;


struct FlowEntry {//all reduce
    int        flowId;
    int        groupId;
    int        srcHost;
    double     remBits;
    double     rate;
    vector<int> edges;
    vector<int> nodes;
    cMessage*  endEvt;       // scheduled end event
};

class FlowController : public cSimpleModule {
  private:
    int Mode;
    int job_cnt;
    vector<bool> server_used;
    vector<int> traceIdxs;
    int next_job;
    //Mode=1:EDT
    //Mode=2:Spatial Multiplexing
    //Mode=3:Temporal Multiplexing

    double linkCapacity;
    simtime_t      lastTime;
    vector<FlowEntry> flows;
    int cnt=0;//for debug
    int switch_limit;

    int gpusPerServer;
    double scaleupCapacity;
    
    vector<FlowEntry> scaleup_flows;
    

    int leaf_server_degree;
    int spine_leaf_degree;
    int spine_core_degree;
    int pod_cnt;
    

    int server_cnt;
    int leaf_cnt;
    int spine_cnt;
    int core_cnt;


    int edge_server_leaf_cnt; // server-leaf
    int edge_leaf_spine_cnt; // leaf-spine
    int edge_spine_core_cnt; // spine-core
    int edge_cnt;


    vector<int> switch_used;
    vector<bool> edge_used;
    vector<int> useINC;
    int DP[5] = {512,128,32,8,2};
    int maxp=0;

    void gen_traces(){
        int cnt[5];
        cnt[0] = int(job_cnt * 0.07365104); // 8 GPUs
        cnt[1] = int(job_cnt * 0.07443876); // 16 GPUs
        cnt[2] = int(job_cnt * 0.32217408); // 32 GPUs
        cnt[3] = int(job_cnt * 0.45647893); // 32 GPUs
        cnt[4] = int(job_cnt * 0.07325719); // 128 GPUs


        int assigned = cnt[0] + cnt[1] + cnt[2] + cnt[3] + cnt[4];
        cnt[0] += (job_cnt - assigned);


        int idx = 0;
        for (int t = 0; t < 5; t++) {
            for (int k = 0; k < cnt[t]; k++) {
                traceIdxs[idx++] = t;
            }
        }


        for (int i = job_cnt - 1; i > 0; i--) {
            int j = intuniform(0, i);
            std::swap(traceIdxs[i], traceIdxs[j]);
        }
    }








    bool try_placement(std::vector<int> &out_servers) {
        int K = DP[traceIdxs[next_job]];
        out_servers.clear();
        if (K <= 0) error("Invalid K in try_placement");
        if (K > server_cnt) error("K exceeds server count in try_placement");

        auto is_free = [&](int sid) -> bool {
            return sid >= 0 && sid < server_cnt && !server_used[sid];
        };

        auto occupy = [&](const std::vector<int> &picked) {
            for (int sid : picked) server_used[sid] = true;
        };




        if (K <= leaf_server_degree) {
            for (int pod = 0; pod < pod_cnt; pod++) {
                for (int leaf = 0; leaf < spine_leaf_degree; leaf++) {
                    int leaf_base = pod * servers_per_pod() + leaf * leaf_server_degree;
                    int leaf_end  = leaf_base + leaf_server_degree;
                    for (int s = leaf_base; s + K <= leaf_end; s++) {
                        bool ok = true;
                        for (int x = 0; x < K; x++) {
                            if (!is_free(s + x)) { ok = false; break; }
                        }
                        if (ok) {
                            out_servers.reserve(K);
                            for (int x = 0; x < K; x++) out_servers.push_back(s + x);
                            occupy(out_servers);
                            return true;
                        }
                    }
                }
            }
        }


        if (K <= leaf_server_degree) {
            for (int pod = 0; pod < pod_cnt; pod++) {
                for (int leaf = 0; leaf < spine_leaf_degree; leaf++) {
                    int leaf_base = pod * servers_per_pod() + leaf * leaf_server_degree;
                    int leaf_end  = leaf_base + leaf_server_degree;
                    std::vector<int> picked;
                    picked.reserve(K);
                    for (int sid = leaf_base; sid < leaf_end && (int)picked.size() < K; sid++) {
                        if (is_free(sid)) picked.push_back(sid);
                    }
                    if ((int)picked.size() == K) {
                        out_servers = picked;
                        occupy(out_servers);
                        return true;
                    }
                }
            }
        }



        {
            int spp = servers_per_pod();
            for (int pod = 0; pod < pod_cnt; pod++) {
                int pod_base = pod * spp;
                int pod_end  = pod_base + spp;
                for (int s = pod_base; s + K <= pod_end; s++) {
                    bool ok = true;
                    for (int x = 0; x < K; x++) {
                        if (!is_free(s + x)) { ok = false; break; }
                    }
                    if (ok) {
                        out_servers.reserve(K);
                        for (int x = 0; x < K; x++) out_servers.push_back(s + x);
                        occupy(out_servers);
                        return true;
                    }
                }
            }
        }


        {
            int spp = servers_per_pod();
            for (int pod = 0; pod < pod_cnt; pod++) {
                int pod_base = pod * spp;
                int pod_end  = pod_base + spp;
                std::vector<int> picked;
                picked.reserve(K);
                for (int sid = pod_base; sid < pod_end && (int)picked.size() < K; sid++) {
                    if (is_free(sid)) picked.push_back(sid);
                }
                if ((int)picked.size() == K) {
                    out_servers = picked;
                    occupy(out_servers);
                    return true;
                }
            }
        }


        {
            for (int s = 0; s + K <= server_cnt; s++) {
                bool ok = true;
                for (int x = 0; x < K; x++) {
                    if (!is_free(s + x)) { ok = false; break; }
                }
                if (ok) {
                    out_servers.reserve(K);
                    for (int x = 0; x < K; x++) out_servers.push_back(s + x);
                    occupy(out_servers);
                    return true;
                }
            }
        }


        {
            std::vector<int> picked;
            picked.reserve(K);
            for (int sid = 0; sid < server_cnt && (int)picked.size() < K; sid++) {
                if (is_free(sid)) picked.push_back(sid);
            }
            if ((int)picked.size() == K) {
                out_servers = picked;
                occupy(out_servers);
                return true;
            }
        }

        return false;
    }

    void try_extend(){
        EV << "FlowController try to extend jobs\n";
        while(next_job < job_cnt){
            std::vector<int> servers;
            if(try_placement(servers)){
                /*EV << "Placing job " << next_job << " with DP=" << DP[traceIdxs[next_job]] << "\n";
                EV << "  servers:";
                for(auto s:servers){
                    EV << " " << s;
                }
                EV << "\n";*/
                auto *ss = new SigStart();
                ss->traceIdx = traceIdxs[next_job];
                ss->serverIds = servers;
                sendDirect(ss,
                        getParentModule()->getSubmodule(
                         "h", next_job),
                        "in");
                next_job++;
            }
            else{
                break;
            }
        }
    }

    void init() {
        lastTime = simTime();
        Mode = getParentModule()->par("Mode").intValue();
        if(Mode!=0 && Mode!=1 && Mode!=2 && Mode!=3) error("Invalid Mode");
        job_cnt = getParentModule()->par("job_cnt").intValue();
        leaf_server_degree = getParentModule()->par("leaf_server_degree").intValue();
        spine_leaf_degree = getParentModule()->par("spine_leaf_degree").intValue();
        spine_core_degree = getParentModule()->par("spine_core_degree").intValue();
        pod_cnt = getParentModule()->par("pod_cnt").intValue();
        switch_limit = getParentModule()->par("switch_limit").intValue();
        linkCapacity = getParentModule()->par("linkCapacity").doubleValue();
        gpusPerServer = getParentModule()->par("gpusPerServer").intValue();
        scaleupCapacity = getParentModule()->par("scaleupCapacity").doubleValue();

        leaf_cnt  = pod_cnt * spine_leaf_degree;
        spine_cnt = pod_cnt * spine_leaf_degree;
        server_cnt = leaf_cnt * leaf_server_degree;
        core_cnt = spine_leaf_degree * spine_core_degree;

        edge_server_leaf_cnt = server_cnt;
        edge_leaf_spine_cnt = pod_cnt * spine_leaf_degree * spine_leaf_degree;
        edge_spine_core_cnt = pod_cnt * spine_leaf_degree * spine_core_degree; // == pod_cnt * core_cnt

        edge_cnt = edge_server_leaf_cnt + edge_leaf_spine_cnt + edge_spine_core_cnt;

        useINC.resize(job_cnt,-1);
        if(Mode==0);
        else if(Mode==1){
            edge_used.resize(edge_cnt,false);
            
        }
        else if(Mode==2){

            switch_used.resize(leaf_cnt + spine_cnt + core_cnt, 0);
        }
        else if(Mode==3){

            switch_used.resize(leaf_cnt + spine_cnt + core_cnt, 0);
        }
        else error("Invalid Mode");

        server_used.resize(server_cnt,false);
        traceIdxs.resize(job_cnt,-1);
        next_job=0;
        gen_traces();
        try_extend();
        return;
    }



    int servers_per_pod() const {
        return spine_leaf_degree * leaf_server_degree;
    }

    // decode server → (pod, leaf_idx, slot)
    void decode_server(int server_id, int &pod, int &leaf_idx, int &slot) const {
        int spp = servers_per_pod();
        pod = server_id / spp;
        int off = server_id % spp;
        leaf_idx = off / leaf_server_degree;
        slot = off % leaf_server_degree;
    }

    //server node id needn't convert

    int leaf_node(int pod, int leaf_idx) const {
        return server_cnt + pod * spine_leaf_degree + leaf_idx;
    }

    int spine_node(int pod, int spine_idx) const {
        return server_cnt + leaf_cnt + pod * spine_leaf_degree + spine_idx;
    }

    int core_node(int core_idx) const {
        return server_cnt + leaf_cnt + spine_cnt + core_idx;
    }



    int edge_id_server_leaf(int server_id) const {

        return server_id; // 0..server_cnt-1
    }

    int edge_id_leaf_spine(int pod, int leaf_idx, int spine_idx) const {
        int E_sl = edge_server_leaf_cnt;
        int per_pod = spine_leaf_degree * spine_leaf_degree;
        return E_sl + pod * per_pod + leaf_idx * spine_leaf_degree + spine_idx;
    }

    int edge_id_spine_core(int pod, int spine_idx, int core_idx) const {
        int E_sl = edge_server_leaf_cnt;
        int E_ls = edge_leaf_spine_cnt;
        int j = core_idx % spine_core_degree;
        return E_sl + E_ls + (pod * spine_leaf_degree + spine_idx) * spine_core_degree + j;
    }

    int get_root_core_idx(int groupId) const {
        int spine_idx = groupId % spine_leaf_degree;
        int core_idx = (groupId / spine_leaf_degree) % spine_core_degree;
        int root_core_idx = spine_idx * spine_core_degree + core_idx; 
        return root_core_idx;
    }

    







    void route(int server_u, int server_v,int root_core_idx,
               std::vector<int> &nodes,
               std::vector<int> &edges) const
    {
        nodes.clear();
        edges.clear();

        if (server_u == server_v) {
            error("route: server_u and server_v are the same");
        }

        int pu, lu, su_slot;
        int pv, lv, sv_slot;
        decode_server(server_u, pu, lu, su_slot);
        decode_server(server_v, pv, lv, sv_slot);

        int leaf_u = leaf_node(pu, lu);
        int leaf_v = leaf_node(pv, lv);


        if (pu == pv && lu == lv) {
            nodes = { leaf_u };

            edges.push_back(edge_id_server_leaf(server_u));
            edges.push_back(edge_id_server_leaf(server_v));
            return;
        }


        if (pu == pv) {
            int pod = pu;

            int spine_idx = root_core_idx / spine_core_degree; // 0..spine_leaf_degree-1
            int spine = spine_node(pod, spine_idx);

            nodes = {
                leaf_u,
                spine,
                leaf_v
            };

            // S_u - L_u
            edges.push_back(edge_id_server_leaf(server_u));
            // L_u - Spine
            edges.push_back(edge_id_leaf_spine(pod, lu, spine_idx));
            // Spine - L_v
            edges.push_back(edge_id_leaf_spine(pod, lv, spine_idx));
            // L_v - S_v
            edges.push_back(edge_id_server_leaf(server_v));

            return;
        }


        
        int core_idx = root_core_idx;

        int spine_idx = core_idx / spine_core_degree; // 0..spine_leaf_degree-1

        int spine_u = spine_node(pu, spine_idx);
        int spine_v = spine_node(pv, spine_idx);
        int core    = core_node(core_idx);

        nodes = {
            leaf_u,
            spine_u,
            core,
            spine_v,
            leaf_v
        };

        // S_u - L_u
        edges.push_back(edge_id_server_leaf(server_u));
        // L_u - Spine_u
        edges.push_back(edge_id_leaf_spine(pu, lu, spine_idx));
        // Spine_u - Core
        edges.push_back(edge_id_spine_core(pu, spine_idx, core_idx));
        // Core - Spine_v
        edges.push_back(edge_id_spine_core(pv, spine_idx, core_idx));
        // Spine_v - L_v
        edges.push_back(edge_id_leaf_spine(pv, lv, spine_idx));
        // L_v - S_v
        edges.push_back(edge_id_server_leaf(server_v));

        return;
    }


    void All_reduce_route(std::vector<int> servers,std::vector<int> &nodes,
               std::vector<int> &edges,int root_core_idx=-1) const
    {
        nodes.clear();
        edges.clear();
        sort(servers.begin(),servers.end());
        if(root_core_idx==-1){
            root_core_idx = 0;
            for(auto n:servers){
                root_core_idx += n;
            }
            root_core_idx = root_core_idx % core_cnt;
            error("All_reduce_route: root_core_idx not specified");
        }
        
        for(int i=1;i<(int)servers.size();i++){
            std::vector<int> tmp_nodes;
            std::vector<int> tmp_edges;
            route(servers[0],servers[i],root_core_idx,tmp_nodes,tmp_edges);
            
            for(auto n:tmp_nodes){
                nodes.push_back(n);
            }
            for(auto e:tmp_edges){
                edges.push_back(e);
            }
        }
        sort(edges.begin(),edges.end());
        edges.erase(unique(edges.begin(),edges.end()),edges.end());
        sort(nodes.begin(),nodes.end());
        nodes.erase(unique(nodes.begin(),nodes.end()),nodes.end());
        return;
    }

    bool isscaleup(std::vector<int> servers){
        bool scaleupflag = true;
        for(auto s:servers){
            if(s/gpusPerServer != servers[0]/gpusPerServer){
                scaleupflag = false;
                break;
            }
        }
        return scaleupflag;
    }

  protected:
    virtual void initialize() override {
        //EV << "FlowController initialized\n";
        init();
    }


    void allocateRates() {
        //EV << "\n=== Allocating rates, event #" << cnt << " ===\n";
        
        simtime_t now = simTime();
        double dt = (now - lastTime).dbl();
        lastTime = now;
        int M = edge_cnt;
        
        

        for (auto &e : flows) {
            e.remBits = std::max(0.0, e.remBits - e.rate*dt);
            if (e.endEvt->isScheduled())
                cancelEvent(e.endEvt);
        }

        // 2) water‐filling
        vector<double> cap(M, linkCapacity); 
        vector<int> U; U.reserve(flows.size());
        for (int i=0; i<(int)flows.size(); i++) U.push_back(i);
        
        //int iteration = 0;
        while (!U.empty()) {
            vector<int> p(M,0);
            for (int idx:U)
                for (int l:flows[idx].edges)
                    p[l]++;
            double alpha = std::numeric_limits<double>::infinity();
            int b=-1;
            for (int l=0; l<M; l++) if (p[l]>0) {
                double a = cap[l]/p[l];
                if(p[l]>maxp) maxp=p[l];
                if (a<alpha) { alpha=a; b=l; }
            }
            vector<int> assigned;
            for (int idx:U) {
                if (std::find(flows[idx].edges.begin(),
                              flows[idx].edges.end(), b)
                    != flows[idx].edges.end())
                {
                    flows[idx].rate = alpha;
                    for (int l:flows[idx].edges)
                        cap[l] -= alpha;
                    assigned.push_back(idx);
                }
            }
            // remove from U
            vector<int> U2;
            for (int idx:U)
                if (std::find(assigned.begin(),assigned.end(),idx)
                    ==assigned.end())
                    U2.push_back(idx);
            U.swap(U2);
            /*EV << "alpha=" << alpha << ", link " << b
               << " assigned " << assigned.size() << " flows\n";
            for(auto idx:assigned){
                EV << "  Assigned flow " << flows[idx].flowId << " rate=" << flows[idx].rate << "\n";
            }
            for(auto f:U){
                EV << "  Remaining flow " << flows[f].flowId << "\n";
                for(auto e:flows[f].edges){
                    EV << "    edge " << e << "\n";
                }
                for(auto n:flows[f].nodes){
                    EV << "    node " << n << "\n";
                }
            }*/
        }
        
        // 3) schedule new end events
        for (auto &e:flows) {
            simtime_t dtfin = (e.rate>0 ? e.remBits/e.rate : 0);
            if(e.rate*2000<linkCapacity){
                error("Flow rate too small, possible numerical error");
            }
            /*if(e.srcHost==646){
                recordScalar("flow_rate_host_646", e.rate);
                recordScalar("time_now_host_646", simTime().dbl());
                recordScalar("remBits_host_646", e.remBits);
                recordScalar("dtfin_host_646", dtfin.dbl());
                recordScalar("-------------------------",000);//separator    
            }*/
            
            scheduleAt(now + dtfin, e.endEvt);
        }
        //recordScalar("max_congested_flow_count", maxp);
        
        /*
        EV << "After allocation at time " << now << ":\n";
        for (auto &e:flows) {
            EV << "  Flow " << e.flowId << " from host " << e.srcHost
               << ": rate=" << e.rate << " bps, remBits=" << e.remBits 
               << " bits, useINC=" << useINC[e.groupId] << "\n";
            for(auto ed:e.edges){
                EV << "    edge " << ed << "\n";
            }
            EV << "\n";
        }
        EV << "-------\n";
        */
        //EV << "=== Rate allocation complete ===\n";
    }


    virtual void handleMessage(cMessage *msg) override {
        ++cnt;//for debug
        //EV << "FC receive masssage cnt= " << cnt << "\n";
        if (auto *fs = dynamic_cast<FlowStart*>(msg)) {
            // new flow
            for(int server:fs->servers){
                if(server<0 || server>=server_cnt) error("Invalid server id in FlowStart");
            }
            FlowEntry e;
            e.flowId   = fs->flowId;
            e.groupId  = fs->groupId;
            e.srcHost  = fs->srcHost;
            e.remBits  = fs->bits;
            e.rate     = 0;

            bool scaleupflag = isscaleup(fs->servers);
            if(scaleupflag){
                if(fs->bits<0){

                    delete fs;
                    return;
                }
                simtime_t tim = e.remBits / scaleupCapacity;
                e.endEvt   = new cMessage("FlowEndEvt");
                scaleup_flows.push_back(e);
                scheduleAt(simTime() + tim, e.endEvt);
                delete fs;
                return;
            }
            
            //EV << "receive flow from " << fs->srcHost << "\n";
            if(Mode==0){
                int gid = fs->groupId;
                int root_core_idx = get_root_core_idx(gid);
                if(e.remBits<0){
                    error("Invalid bits<0 in FlowStart in Mode 0");
                }
                e.remBits = e.remBits * 2;
                All_reduce_route(fs->servers,e.nodes,e.edges,root_core_idx);
            }
            else if(Mode==1){
                int gid = fs->groupId;
                int root_core_idx = get_root_core_idx(gid);
                if(fs->bits<0){
                    if(useINC[gid]!=-1){
                        error("Duplicate groupId in FlowStart with bits<0");
                    }
                    All_reduce_route(fs->servers,e.nodes,e.edges,root_core_idx);
                    bool flag=1;
                    for(auto e:e.edges){
                        if(edge_used[e]){
                            flag=0;
                            break;
                        }
                    }
                    if(flag){
                        for(auto e:e.edges){
                            edge_used[e]=true;
                        }
                        useINC[gid]=1;
                    }
                    else{
                        useINC[gid]=0;
                    }
                    std::string scalarName = "useINC_gid_" + std::to_string(gid);
                    recordScalar(scalarName.c_str(), useINC[gid] == 1 ? 1 : 0);
                    delete fs;
                    return;
                }
                if(useINC[gid]==-1){
                    error("Unknown groupId in FlowStart with bits>0");
                }
                else if(useINC[gid]==0){
                    e.remBits = e.remBits * 2;
                }
                All_reduce_route(fs->servers,e.nodes,e.edges,root_core_idx);
                /*EV << "FlowStart Mode 1 assigned edges:\n";
                for(auto s:fs->servers){
                    EV << "  server " << s << "\n";
                }
                for(auto ed:e.edges){
                    EV << "  edge " << ed << "\n";
                }*/
            }
            else if(Mode==2){
                int gid = fs->groupId;
                int root_core_idx = get_root_core_idx(gid);
                if(fs->bits<0){
                    if(useINC[gid]!=-1){
                        error("Duplicate groupId in FlowStart with bits<0");
                    }
                    All_reduce_route(fs->servers,e.nodes,e.edges,root_core_idx);
                    bool flag=1;
                    for(auto n:e.nodes){
                        if(n>=server_cnt){
                            int offset = n - server_cnt;
                            if(switch_used[offset] > switch_limit){
                                error("Switch node in flow entry exceeds limit in Mode 2");
                            }
                            if(switch_used[offset] == switch_limit){
                                flag=0;
                                break;
                            }
                        }
                        else error("Server node in flow entry in Mode 2");
                    }
                    if(flag){
                        for(auto n:e.nodes){
                            int offset = n - server_cnt;
                            switch_used[offset]++;
                        }
                        useINC[gid]=1;
                    }
                    else{
                        useINC[gid]=0;
                    }
                    std::string scalarName = "useINC_gid_" + std::to_string(gid);
                    recordScalar(scalarName.c_str(), useINC[gid] == 1 ? 1 : 0);
                    delete fs;
                    return;
                }
                if(useINC[gid]==-1){
                    error("Unknown groupId in FlowStart with bits>0");
                }
                else if(useINC[gid]==0){
                    e.remBits = e.remBits * 2;
                }
                All_reduce_route(fs->servers,e.nodes,e.edges,root_core_idx);
            }
            else if(Mode==3){
                if(fs->bits<0){
                    error("Invalid bits<0 in FlowStart in Mode 3");
                }
                int gid = fs->groupId;
                int root_core_idx = get_root_core_idx(gid);
                All_reduce_route(fs->servers,e.nodes,e.edges,root_core_idx);
                bool flag=1;
                for(auto n:e.nodes){
                    if(n>=server_cnt){
                        int offset = n - server_cnt;
                        if(switch_used[offset] > switch_limit){
                            error("Switch node in flow entry exceeds limit in Mode 3");
                        }
                        if(switch_used[offset] == switch_limit){
                            flag=0;
                            break;
                        }
                    }
                    else error("Server node in flow entry in Mode 3");
                }
                if(flag){
                    for(auto n:e.nodes){
                        int offset = n - server_cnt;
                        switch_used[offset]++;
                    }
                    useINC[gid]=1;
                }
                else{
                    useINC[gid]=0;
                    e.remBits = e.remBits * 2;
                }
            }
            else error("Invalid Mode in FlowStart");

            
            e.endEvt   = new cMessage("FlowEndEvt");
            flows.push_back(e);
            delete fs;
            allocateRates();
        }
        else if (msg->isName("FlowEndEvt")) {
            // find which flow
            int idx=-1;
            for(int i=0;i<(int)scaleup_flows.size();i++)
                if (scaleup_flows[i].endEvt == msg) { idx=i; break; }
            if(idx>=0){
                FlowEntry endingFlow = scaleup_flows[idx];

                scaleup_flows.erase(scaleup_flows.begin()+idx);
                
                // send FlowEnd to dstHost
                FlowEnd *fe = new FlowEnd();
                fe->flowId = endingFlow.flowId;
                sendDirect(fe,
                           getParentModule()->getSubmodule(
                             "h", endingFlow.srcHost),
                           "in");
                // cleanup
                delete msg;
                return;
            }
            for (int i=0; i<(int)flows.size(); i++)
                if (flows[i].endEvt == msg) { idx=i; break; }
            if (idx<0) error("Unknown end evt");
            
            FlowEntry endingFlow = flows[idx];

            
            //EV << "end flow from " << endingFlow.srcHost << "\n";
            
            if(Mode==3 && useINC[endingFlow.groupId]){
                if(useINC[endingFlow.groupId]==-1){
                    error("not dup useINC");
                }
                for(auto n:endingFlow.nodes){
                    if(n>=server_cnt){
                        int offset = n - server_cnt;
                        if(switch_used[offset]<=0) error("switch_used underflow in Mode 3");
                        switch_used[offset]--;
                    }
                    else error("Server node in flow entry in Mode 3 FlowEnd");
                }
            }
            
            //remove first
            //delete flows[idx].endEvt;
            flows.erase(flows.begin()+idx);
            
            allocateRates();//allocate after removal

            // send FlowEnd to dstHost
            FlowEnd *fe = new FlowEnd();
            fe->flowId = endingFlow.flowId;
            sendDirect(fe,
                       getParentModule()->getSubmodule(
                         "h", endingFlow.srcHost),
                       "in");
            // cleanup
            delete msg;
        }
        else if(auto *se = dynamic_cast<SigEnd*>(msg)){
            //EV << "receive SigEnd from host " << se->hostId << "\n";
            recordScalar("maxp_in_FC", maxp);
            maxp=0;
            int gid = se->srcHost;
            int K = DP[traceIdxs[se->srcHost]];
            if ((int)se->serverIds.size() != K) error("SigEnd serverIds size mismatch");
            if(Mode==1||Mode==2){
                if(useINC[gid]==1){
                    if(Mode==1){
                        std::vector<int> servers;
                        servers.reserve(K);
                        for(int i=0;i<K;i++){
                            servers.push_back(se->serverIds[i]);
                        }
                        std::vector<int> nodes;
                        std::vector<int> edges;
                        int root_core_idx = get_root_core_idx(gid);
                        All_reduce_route(servers,nodes,edges,root_core_idx);
                        for(auto e:edges){
                            if(!edge_used[e]){
                                error("edge_used underflow in SigEnd");
                            }
                            edge_used[e]=false;
                        }
                    }
                    else if(Mode==2){
                        std::vector<int> servers;
                        servers.reserve(K);
                        for(int i=0;i<K;i++){
                            servers.push_back(se->serverIds[i]);
                        }
                        std::vector<int> nodes;
                        std::vector<int> edges;
                        int root_core_idx = get_root_core_idx(gid);
                        All_reduce_route(servers,nodes,edges,root_core_idx);
                        for(auto n:nodes){
                            if(n>=server_cnt){
                                int offset = n - server_cnt;
                                if(switch_used[offset]<=0) error("switch_used underflow in SigEnd");
                                switch_used[offset]--;
                            }
                            else error("Server node in flow entry in Mode 2 SigEnd");
                        }
                    }
                }
            }
            for(int i=0;i<K;i++){
                int server_id = se->serverIds[i];
                if(server_id<0 || server_id>=server_cnt) error("Invalid server id in SigEnd");
                if(!server_used[server_id]) error("server_used underflow in SigEnd");
                server_used[server_id]=false;
            }
            delete se;
            useINC[gid]=-1;
            try_extend();
        }
        else {
            delete msg;
        }
    }
};

Define_Module(FlowController);