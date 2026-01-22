#include <endian.h>
#include <algorithm>
#include <unordered_map>
#include "BusyWait.h"
#include "Common.h"
#include "DSM.h"
#include "GlobalAddress.h"
#include "QueueLock.h"

uint64_t cas_lock_fail[MAX_APP_THREAD];

DSM* CAS_LOCK::dsm;
DSM* PERFECT_CAS_LOCK::dsm;
DSM* CAS_BF_LOCK::dsm;

void CAS_LOCK::LOCK_INIT_DSM(DSM* x) {
    dsm = x;
}
void PERFECT_CAS_LOCK::LOCK_INIT_DSM(DSM* x) {
    dsm = x;
}
void CAS_BF_LOCK::LOCK_INIT_DSM(DSM* x) {
    dsm = x;
}

// CAS_LOCK
CAS_LOCK::CAS_LOCK(GlobalAddress addr) {
    assert(dsm && dsm->is_register());
    MNlock = addr;
}
void CAS_LOCK::lock(CoroPull* sink) {
    uint64_t* tmp = (dsm->get_rbuf(sink)).get_cas_buffer();
    uint64_t val = 1;
    while (!dsm->cas_sync(MNlock, 0, val, tmp, sink)) {
        cas_lock_fail[dsm->getMyThreadID()]++;
    }
}
void CAS_LOCK::unlock(CoroPull* sink) {
    uint64_t* tmp = (dsm->get_rbuf(sink)).get_cas_buffer();
    *tmp = 0;
    dsm->write_sync((char*)tmp, MNlock, sizeof(uint64_t), sink);
#ifdef USE_FT
    GlobalAddress MNlock_high = MNlock;
    MNlock_high.offset += 8;
    tmp = (dsm->get_rbuf(sink)).get_cas_buffer();
    dsm->faa_boundary_sync(MNlock_high, 1, tmp, 63, sink);
#endif
}
// PERFECT_CAS_LOCK
PERFECT_CAS_LOCK::PERFECT_CAS_LOCK(GlobalAddress addr) {
    assert(dsm && dsm->is_register());
    MNlock = addr;
}
void PERFECT_CAS_LOCK::lock(CoroPull* sink) {
    uint64_t* tmp = (dsm->get_rbuf(sink)).get_cas_buffer();
    uint64_t val = 1;
    dsm->cas_sync(MNlock, 0, val, tmp, sink);
}
void PERFECT_CAS_LOCK::unlock(CoroPull* sink) {
    uint64_t* tmp = (dsm->get_rbuf(sink)).get_cas_buffer();
    *tmp = 0;
    dsm->write_sync((char*)tmp, MNlock, sizeof(uint64_t), sink);
}
// CAS_BF_LOCK

thread_local std::unordered_map<uint64_t, BACKOFFDATA> backoffmap;

CAS_BF_LOCK::CAS_BF_LOCK(GlobalAddress addr) {
    assert(dsm && dsm->is_register());
    MNlock = addr;
}
void CAS_BF_LOCK::lock(CoroPull* sink) {
    uint64_t* tmp = (dsm->get_rbuf(sink)).get_cas_buffer();
    uint64_t val = 1;
    int cur = T0;
    BACKOFFDATA bd = backoffmap[MNlock.to_uint64()];
    int Tmax = bd.Tmax;
    while (!dsm->cas_sync(MNlock, 0, val, tmp, sink)) {
        cas_lock_fail[dsm->getMyThreadID()]++;
        bd.retrycnt++;
        busy_wait_us_clock(std::min(cur, Tmax) + rand() % cur);
        cur = std::min(cur * 2, Tmax);
    }
    bd.okcnt++;
    if (bd.okcnt + bd.retrycnt > 50) {
        double r = (double)bd.retrycnt / (double)(bd.okcnt + bd.retrycnt);
        if (r > 0.5) {
            bd.Tmax = std::min(bd.Tmax * 2, (uint32_t)1024);
        } else if (r < 0.1) {
            bd.Tmax = std::max(bd.Tmax / 2, (uint32_t)2);
        }
        bd.okcnt = 0;
        bd.retrycnt = 0;
    }
    backoffmap[MNlock.to_uint64()] = bd;
}
void CAS_BF_LOCK::unlock(CoroPull* sink) {
    uint64_t* tmp = (dsm->get_rbuf(sink)).get_cas_buffer();
    *tmp = 0;
    dsm->write_sync((char*)tmp, MNlock, sizeof(uint64_t), sink);
#ifdef USE_FT
    GlobalAddress MNlock_high = MNlock;
    MNlock_high.offset += 8;
    tmp = (dsm->get_rbuf(sink)).get_cas_buffer();
    dsm->faa_boundary_sync(MNlock_high, 1, tmp, 63, sink);
#endif
}