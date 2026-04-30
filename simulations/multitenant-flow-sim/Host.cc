#include <omnetpp.h>
#include <vector>
#include <cassert>
#include "FlowMsg.h"
using namespace omnetpp;

class Host : public cSimpleModule {
  private:
    int Mode;
    //Mode=1:EDT
    //Mode=2:Spatial Multiplexing
    //Mode=3:Temporal Multiplexing

    int hostId;


    int traceIdx;
    int DP;
    double DP_bits;
    simtime_t calculation_time;
    simtime_t start_time;

    struct ModelTrace {
        const char* name;
        double compute_ms;
        double comm_gb;
        int DP;
    };

    static constexpr ModelTrace kTraces[5] = {
        {"XL", 24000.000, 60.0000, 512},
        {"L", 3000.000, 20.0000, 128},
        {"M", 540.000, 6.0000, 32},
        {"S", 40.000, 0.2000, 8},
        {"XS", 10.000, 0.0200, 2},
    };


    cMessage *sendEvent = nullptr;
    int op;
    int left_iteration;
    int nextFlowId = 0;
    int left_group;
    std::vector<int> serverIds;
    
    int serverID(int DPidx,int /*PPidx*/,int /*TPidx*/){
        return serverIds[DPidx];
    }


    void sendDP(int flag=0){
        FlowStart *fs = new FlowStart();
        fs->flowId   = nextFlowId++;
        fs->srcHost  = hostId;
        fs->servers = serverIds;
        fs->groupId = hostId;
        if(flag) fs->bits = -1;
        else fs->bits     = DP_bits;
        send(fs, "out");
    }

  protected:
    virtual void initialize() override {
        hostId = getIndex();
        Mode = getParentModule()->par("Mode").intValue();
        left_iteration = getParentModule()->par("iterations").intValue();


        sendEvent = new cMessage("sendEvent");
        
        
    }
    virtual void handleMessage(cMessage *msg) override {
        
        if(auto *ss = dynamic_cast<SigStart*>(msg)){

            traceIdx = ss->traceIdx;
            serverIds = ss->serverIds;
            const auto &tr = kTraces[traceIdx];
            DP = tr.DP;
            calculation_time = tr.compute_ms / 1000.0;
            DP_bits = tr.comm_gb * 1e9 * 8.0;
            delete msg;

            op=0;
            

            if(Mode!=1 && Mode!=2 && Mode!=3 && Mode!=0) error("Invalid Mode");
            if(Mode==1||Mode==2){
                sendDP(1);
            }
            
            start_time = simTime();
            //recordScalar("phase_start_compute", simTime());
            scheduleAt(simTime()+calculation_time, sendEvent);

            
            
            EV << "Host " << hostId
            << " initialized. trace=" << tr.name
            << " traceIdx=" << traceIdx
            << " iterations=" << left_iteration
            << " DP=" << DP
            << " DP_bits=" << DP_bits
            << " calculation_time=" << calculation_time << "\n";
        }
        else if(msg == sendEvent) {
            if (op != 0) error("Invalid state in sendEvent");

            op = 2;
            //recordScalar("phase_finish_compute", simTime()-start_time);

            sendDP(/*flag=*/0);
            left_group = 1;
            return;
            
            
        }
        else if (auto *fe = dynamic_cast<FlowEnd*>(msg)) {
            left_group--;
            if(left_group == 0){
                if (op != 2) error("Invalid state in FlowEnd");
                

                left_iteration--;
                //recordScalar("finish_DP_trans", simTime()-start_time);
                if(left_iteration == 0){
                    cancelAndDelete(sendEvent);
                    delete msg;
                    simtime_t JCT = simTime()-start_time;
                    if(traceIdx==0){
                        recordScalar("JCT0", JCT);
                    }
                    else if(traceIdx==1){
                        recordScalar("JCT1", JCT);
                    }
                    else if(traceIdx==2){
                        recordScalar("JCT2", JCT);
                    }
                    else if(traceIdx==3){
                        recordScalar("JCT3", JCT);
                    }
                    else if(traceIdx==4){
                        recordScalar("JCT4", JCT);
                    }
                    else error("Invalid traceIdx in JCT recording");
                    recordScalar("traceIdx", traceIdx);
                    recordScalar("DPbits", DP_bits);
                    recordScalar("calc_time", calculation_time);
                    recordScalar("iterations", left_iteration);
                    recordScalar("DP", DP);
                    auto *se = new SigEnd();
                    se->srcHost = hostId;
                    se->serverIds = serverIds;
                    send(se, "out");
                    return;
                }
                op=0;
                scheduleAt(simTime()+calculation_time, sendEvent);
                //std::string phase_name = "phase_start_compute "+std::to_string(hostId);
                //recordScalar(phase_name.c_str(), simTime());
            }
            delete msg;
        }
        else {
            delete msg;
        }
        
    }
};

Define_Module(Host);
