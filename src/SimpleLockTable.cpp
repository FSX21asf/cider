#include "SimpleLockTable.h"
#include <city.h>
#include <algorithm>
#include <atomic>
#include <functional>
#include <iostream>
#include <map>
#include <queue>
#include <set>
#include "BusyWait.h"
#include "Common.h"
#include "DSM.h"
#include "Key.h"
#include "QueueLock.h"
GlobalAddress FindMNLockByID(uint64_t lockId) {
    GlobalAddress ret;
    ret.nodeID = 0;                              // support only 1 MN
    ret.offset = define::kTpccLockTableOffest +  // share space with hash tbale
                 lockId * 2 * sizeof(uint64_t);
    return ret;
}
GlobalAddress FindAPPByID(uint64_t lockId) {
    GlobalAddress ret;
    ret.nodeID = 0;
    ret.offset = define::kTpccAppOffest + lockId * sizeof(uint64_t);
    return ret;
}
extern uint64_t cas_lock_fail[MAX_APP_THREAD];
uint64_t slt_try_write_op[MAX_APP_THREAD];
uint64_t slt_latency[MAX_APP_THREAD][MAX_CORO_NUM][LATENCY_WINDOWS];
volatile bool slt_need_stop = false;
volatile bool slt_need_clear[MAX_APP_THREAD];
void SimpleLockTable::clear_debug_info() {
    memset(cas_lock_fail, 0, sizeof(uint64_t) * MAX_APP_THREAD);
    memset(slt_try_write_op, 0, sizeof(uint64_t) * MAX_APP_THREAD);
}
void SimpleLockTable::before_operation(CoroPull* sink) {
    auto tid = dsm->getMyThreadID();
    if (slt_need_clear[tid]) {
        cas_lock_fail[tid] = 0;
        slt_try_write_op[tid] = 0;
        slt_need_clear[tid] = false;
    }
}
SimpleLockTable::SimpleLockTable(DSM* x, double tm) : dsm(x), think_time(tm) {}
void SimpleLockTable::getLock(uint64_t x, CoroPull* sink, int sleepTime) {
    before_operation(sink);
    slt_try_write_op[dsm->getMyThreadID()]++;
    GlobalAddress addr = FindMNLockByID(x);
#ifdef USE_CAS
    CAS_LOCK lock(addr);
    lock.lock(sink);
#endif
#ifdef USE_PERFECT_CAS
    PERFECT_CAS_LOCK lock(addr);
    lock.lock(sink);
#endif
#ifdef USE_CAS_BF
    CAS_BF_LOCK lock(addr);
    lock.lock(sink);
#endif
#ifdef USE_MCS
    MCS_LOCK lock(addr);
    lock.lock(sink);
#endif
    if (sleepTime) {
        long long cnt = 0;
        int i = 0;
        while (i < sleepTime * 1000)
            i++, cnt += i;
        if (!(cnt % 3 == 0 || cnt % 3 == 1 || cnt % 3 == 2))
            return;
    }
#ifdef USE_CAS
    lock.unlock(sink);
#endif
#ifdef USE_PERFECT_CAS
    lock.unlock(sink);
#endif
#ifdef USE_CAS_BF
    lock.unlock(sink);
#endif
#ifdef USE_MCS
    lock.unlock(sink);
#endif
}

void SimpleLockTable::getTxLock(const std::vector<TXLOCK_INFO>& lockList,
                                CoroPull* sink) {
    before_operation(sink);
    slt_try_write_op[dsm->getMyThreadID()]++;
    int n = lockList.size();
    std::vector<GlobalAddress> lockAddrs(n), appAddrs(n);

    for (int i = 0; i < n; i++) {
        if (i > 0) {
            assert(lockList[i].id != lockList[i - 1].id);
        }
        lockAddrs[i] = (FindMNLockByID(lockList[i].id));
        appAddrs[i] = (FindAPPByID(lockList[i].id));
    }
#if defined(USE_CAS_BF)
    std::vector<CAS_BF_LOCK*> locks(n);
    for (int i = 0; i < n; i++) {
        locks[i] = new CAS_BF_LOCK(lockAddrs[i]);
    }
#elif defined(USE_SFL)
    std::vector<SHIFTLOCK*> locks(n);
    for (int i = 0; i < n; i++) {
        locks[i] = new SHIFTLOCK(lockAddrs[i]);
    }
#elif defined(USE_CAS)
    std::vector<CAS_LOCK*> locks(n);
    for (int i = 0; i < n; i++) {
        locks[i] = new CAS_LOCK(lockAddrs[i]);
    }
#elif defined(USE_PERFECT_CAS)
    std::vector<PERFECT_CAS_LOCK*> locks(n);
    for (int i = 0; i < n; i++) {
        locks[i] = new PERFECT_CAS_LOCK(lockAddrs[i]);
    }
#else
    // default USE_MCS
    std::vector<MCS_LOCK*> locks(n);
    for (int i = 0; i < n; i++) {
        locks[i] = new MCS_LOCK(lockAddrs[i]);
    }
#endif

    for (int i = 0; i < n; i++) {
#if defined(USE_CAS_BF)
        locks[i]->lock(sink);
#elif defined(USE_SFL)
        locks[i]->lock((lockList[i].type != 1), sink);
        //  locks[i]->lock(1, sink);
#elif defined(USE_CAS)
        locks[i]->lock(sink);
#elif defined(USE_PERFECT_CAS)
        locks[i]->lock(sink);
#else
        // default USE_MCS
        locks[i]->lock(sink);
#endif
    }
    // application begin
    // uint64_t* tmp = (dsm->get_rbuf(sink)).get_cas_buffer();
    // for (int i = 0; i < n; i++) {
    //     dsm->read_sync((char*)tmp, appAddrs[i], sizeof(uint64_t), sink);
    // }
    RdmaOpRegion ops[32];
    for (int i = 0; i < n; i++) {
        ops[i].source = (uint64_t)(dsm->get_rbuf(sink)).get_cas_buffer();
        ops[i].dest = appAddrs[i].to_uint64();
        ops[i].size = sizeof(uint64_t);
        ops[i].is_on_chip = false;
    }
    dsm->read_batch_sync(ops, n, sink);
    busy_wait_us_clock(think_time);  // the same as shiftlock
    int p = 0;
    for (int i = 0; i < n; i++) {
        if (lockList[i].type == 2) {  //(write) exclusive lock
            ops[p].source = (uint64_t)(dsm->get_rbuf(sink)).get_cas_buffer();
            ops[p].dest = appAddrs[i].to_uint64();
            ops[p].size = sizeof(uint64_t);
            ops[p].is_on_chip = false;
            p++;
        }
    }
    if (p) {
        dsm->write_batch_sync(ops, p, sink);
    }
    // application end
    for (auto& lock : locks) {
        lock->unlock(sink);
        delete lock;
    }
}
