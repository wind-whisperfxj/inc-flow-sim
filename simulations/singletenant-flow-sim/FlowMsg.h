#ifndef __FLOWMSG_H__
#define __FLOWMSG_H__
#include <omnetpp.h>
#include <vector>
using namespace omnetpp;

// Communication group start message sent from Host to FlowController
class FlowStart : public cMessage {
  public:
    int flowId;
    int groupId;           // Global ID of the communication group
    int srcHost;           // From which task
    std::vector<int> servers;//List of participating nodes in allreduce
    double bits;               // Total size of the flow (bits)
    FlowStart() : cMessage("FlowStart") {}
};

// End message sent back from FlowController to the host
class FlowEnd : public cMessage {
  public:
    int flowId;
    FlowEnd() : cMessage("FlowEnd") {}
};

#endif
