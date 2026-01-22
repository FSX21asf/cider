#include <endian.h>
#include <cassert>
#include "Common.h"
#include "DSM.h"
#include "GlobalAddress.h"
#include "QueueLock.h"
void MCS_LOCK_ALLOCATOR::INIT_DSM(DSM* x) {
    if (dsm && dsm->is_register())
        return;
    dsm = x;
    assert(dsm && dsm->is_register());
    flFront =
        (uint64_t*)(dsm->getRDMADirOffset() + define::kQueueLockBufferOffset +
                    dsm->getMyThreadID() *
                        define::kQueueLockBufferSizePerThread);
    uint64_t* p = flFront;
    assert(!((uint64_t)p & 0x1f));  // 32byte align
    for (int i = 0; i < (int)(define::kQueueLockBufferCnt)-1; i++) {
        *p = (uint64_t)(p + 4);
        p += 4;
    }
    flEnd = p;
    memset(p, 0, 32);
}
uint64_t* MCS_LOCK_ALLOCATOR::allocLockBuffer() {
    uint64_t* ret = (uint64_t*)*flFront;
    assert(ret);
    *flFront = *ret;
    memset(ret, 0, 32);
    return ret;
}
void MCS_LOCK_ALLOCATOR::deAllocLockBuffer(uint64_t* addr) {
    *flEnd = (uint64_t)addr;
    flEnd = addr;
    memset(addr, 0, 32);
}
