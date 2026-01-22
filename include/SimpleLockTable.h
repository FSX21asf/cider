#if !defined(_SIMPLELOCKTABLE_H_)
#define _SIMPLELOCKTABLE_

#include "Common.h"
#include "DSM.h"
#include "QueueLock.h"

#include <city.h>
#include <algorithm>
#include <atomic>
#include <functional>
#include <iostream>
#include <map>
#include <queue>
#include <set>
#include "ShermanLocalLockNode.h"

struct TXLOCK_INFO {
    uint64_t id;
    uint64_t type;  //  1: shared lock, 2: exclusive lock
    bool operator<(const TXLOCK_INFO& other) const { return id < other.id; }
};

class SimpleLockTable {
   public:
    SimpleLockTable(DSM* dsm, double think_time);
    void getLock(uint64_t x, CoroPull* sink = nullptr, int sleepTime = 0);
    void getTxLock(const std::vector<TXLOCK_INFO>& lockList,
                   CoroPull* sink = nullptr);

   private:
    void before_operation(CoroPull* sink = nullptr);
    void clear_debug_info();
    DSM* dsm;
    double think_time;
};
#endif
