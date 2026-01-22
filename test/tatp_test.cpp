#include "SimpleLockTable.h"
#include "Timer.h"
#include "Tree.h"
#include "zipf.h"

#include <city.h>
#include <stdlib.h>
#include <time.h>
#include <unistd.h>
#include <algorithm>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <random>
#include <sstream>
#include <thread>
#include <vector>

#define TEST_EPOCH 24
// #define NO_WRITE_CONFLICT
// #define TEST_INSERT

extern double cache_miss[MAX_APP_THREAD];
extern double cache_hit[MAX_APP_THREAD];
extern uint64_t cas_lock_fail[MAX_APP_THREAD];
extern uint64_t write_handover_num[MAX_APP_THREAD];
extern uint64_t slt_try_write_op[MAX_APP_THREAD];
extern uint64_t retry_cnt[MAX_APP_THREAD][MAX_FLAG_NUM];

int kThreadCount;
int kNodeCount;

uint64_t kKeySpace = define::kSimpleLockTableSize;
double kWarmRatio = 0.2;
double zipfan = 0.99;
int kCoroCnt = 2;
#ifdef TEST_INSERT
bool test_insert = true;  // micro-benchmark
#else
bool test_insert = false;
#endif

std::thread th[MAX_APP_THREAD];
uint64_t tp[MAX_APP_THREAD][MAX_CORO_NUM];

extern volatile bool slt_need_stop;
extern volatile bool slt_need_clear[MAX_APP_THREAD];
extern uint64_t slt_latency[MAX_APP_THREAD][MAX_CORO_NUM][LATENCY_WINDOWS];
uint64_t latency_th_all[LATENCY_WINDOWS];

SimpleLockTable* ltb;
std::vector<std::vector<TXLOCK_INFO>> tx_list;
DSM* dsm;
void loadTpccTrace(int x) {
    std::ifstream csvfile("../traces/h" + std::to_string(x) + "-tatp.csv");
    if (!csvfile.is_open()) {
        std::cout << "Error opening file" << std::endl;
        assert(0);
    }
    std::string line;
    std::vector<TXLOCK_INFO> tx;
    int cur_tx_id = 0;
    while (std::getline(csvfile, line)) {
        std::vector<int> row;
        std::string num;
        for (char c : line) {
            if (c == ',') {
                row.push_back(stoi(num));
                num.clear();
            } else {
                num += c;
            }
        }
        if (!num.empty()) {
            row.push_back(stoi(num));
        }
        int tx_id = row[0], lockid = row[3], locktype = row[4];
        if (tx_id != cur_tx_id) {
            if (cur_tx_id != 0) {
                std::sort(tx.begin(), tx.end());
                tx_list.push_back(tx);
            }
            tx.clear();
        }
        TXLOCK_INFO lock_info{(uint64_t)lockid, (uint64_t)locktype};
        tx.push_back(lock_info);
        cur_tx_id = tx_id;
    }
    if (!tx.empty()) {
        std::sort(tx.begin(), tx.end());
        tx_list.push_back(tx);
    }
    csvfile.close();
    printf("load ok, total %d txn\n", tx_list.size());
}

void work_func(SimpleLockTable* lt,
               const std::vector<TXLOCK_INFO>& r,
               CoroPull* sink) {
    lt->getTxLock(r, sink);
}

Timer bench_timer;
std::atomic<int64_t> warmup_cnt{0};
std::atomic_bool ready{false};

void thread_run(int id) {
    bindCore(id * 2 + 1);

    dsm->registerThread();
    CAS_LOCK::LOCK_INIT_DSM(dsm);
    CAS_BF_LOCK::LOCK_INIT_DSM(dsm);
    PERFECT_CAS_LOCK::LOCK_INIT_DSM(dsm);
    MCS_LOCK::LOCK_INIT_DSM(dsm);
    MCS_LOCK::LOCK_INIT_ALLOC();
    SHIFTLOCK::LOCK_INIT_DSM(dsm);
    SHIFTLOCK::LOCK_INIT_ALLOC();

    uint64_t my_id = kThreadCount * dsm->getMyNodeID() + id;

    printf("I am %lu\n", my_id);

    warmup_cnt.fetch_add(1);
    if (id == 0) {
        if (dsm->getMyNodeID() > 0)  // node0 memory node,node 1-5 client
            loadTpccTrace(dsm->getMyNodeID());
        while (warmup_cnt.load() != kThreadCount)
            ;
        printf("node %d finish\n", dsm->getMyNodeID());
        dsm->barrier("warm_finish");
        ready = true;
        warmup_cnt.store(-1);
    }
    while (warmup_cnt.load() != -1)
        ;

    Timer timer;
    uint32_t totTx = tx_list.size();
    if (totTx == 0)
        totTx = 1;  // for debug
    auto thread_id = dsm->getMyThreadID();
    int cur_tx = thread_id % totTx;
    int flag = 0;
    while (!slt_need_stop) {
        if (dsm->getMyNodeID() == 0) {
            if (flag == 0) {
                slt_latency[thread_id][0][0]++;
                tp[thread_id][0]++;
                flag = 1;
            }
            continue;
        }
        timer.begin();
        work_func(ltb, tx_list[cur_tx], nullptr);
        auto us_100 = timer.end() / 1000;

        if (us_100 >= LATENCY_WINDOWS) {
            us_100 = LATENCY_WINDOWS - 1;
        }
        slt_latency[thread_id][0][us_100]++;
        tp[thread_id][0] += 1;
        cur_tx = (kThreadCount + cur_tx) % totTx;
    }
}

void parse_args(int argc, char* argv[]) {
    if (argc != 3) {
        printf("Usage: ./tpcc_test kNodeCount kThreadCount\n");
        exit(-1);
    }

    kNodeCount = atoi(argv[1]);
    kThreadCount = atoi(argv[2]);

    printf("kNodeCount %d,  kThreadCount %d\n", kNodeCount, kThreadCount);
}

void save_latency(int epoch_id) {
    // sum up local latency cnt
    for (int i = 0; i < LATENCY_WINDOWS; ++i) {
        latency_th_all[i] = 0;
        for (int k = 0; k < MAX_APP_THREAD; ++k)
            for (int j = 0; j < MAX_CORO_NUM; ++j) {
                latency_th_all[i] += slt_latency[k][j][i];
            }
    }
    // store in file
    std::ofstream f_out("../us_lat/epoch_" + std::to_string(epoch_id) + ".lat");
    f_out << std::setiosflags(std::ios::fixed) << std::setprecision(1);
    if (f_out.is_open()) {
        for (int i = 0; i < LATENCY_WINDOWS; ++i) {
            f_out << i << "\t" << latency_th_all[i] << std::endl;
        }
        f_out.close();
    } else {
        printf("Fail to write file!\n");
        assert(false);
    }
    memset(slt_latency, 0,
           sizeof(uint64_t) * MAX_APP_THREAD * MAX_CORO_NUM * LATENCY_WINDOWS);
}

int main(int argc, char* argv[]) {
    parse_args(argc, argv);

    DSMConfig config;
    assert(kNodeCount >= MEMORY_NODE_NUM);
    config.machineNR = kNodeCount;
    config.threadNR = kThreadCount;
    dsm = DSM::getInstance(config);

    dsm->registerThread();
    bindCore(kThreadCount * 2 + 1);
    ltb = new SimpleLockTable(dsm, 2.8);

    dsm->barrier("benchmark");

    for (int i = 0; i < kThreadCount; i++) {
        th[i] = std::thread(thread_run, i);
    }

    while (!ready.load())
        ;

    timespec s, e;
    uint64_t pre_tp = 0;
    int count = 0;

    clock_gettime(CLOCK_REALTIME, &s);
    while (!slt_need_stop) {
        sleep(0.5);
        clock_gettime(CLOCK_REALTIME, &e);
        int microseconds = (e.tv_sec - s.tv_sec) * 1000000 +
                           (double)(e.tv_nsec - s.tv_nsec) / 1000;
        uint64_t all_tp = 0;
        for (int i = 0; i < MAX_APP_THREAD; ++i) {
            for (int j = 0; j < kCoroCnt; ++j)
                all_tp += tp[i][j];
        }
        clock_gettime(CLOCK_REALTIME, &s);

        uint64_t cap = all_tp - pre_tp;
        pre_tp = all_tp;

        double all = 0, hit = 0;
        for (int i = 0; i < MAX_APP_THREAD; ++i) {
            all += (cache_hit[i] + cache_miss[i]);
            hit += cache_hit[i];
        }

        uint64_t lock_fail_cnt = 0;
        for (int i = 0; i < MAX_APP_THREAD; ++i) {
            lock_fail_cnt += cas_lock_fail[i];
        }

        uint64_t try_write_op_cnt = 0, write_handover_cnt = 0;
        for (int i = 0; i < MAX_APP_THREAD; ++i) {
            write_handover_cnt += write_handover_num[i];
            try_write_op_cnt += slt_try_write_op[i];
        }

        uint64_t all_retry_cnt[MAX_FLAG_NUM];
        memset(all_retry_cnt, 0, sizeof(uint64_t) * MAX_FLAG_NUM);
        for (int i = 0; i < MAX_FLAG_NUM; ++i) {
            for (int j = 0; j < MAX_APP_THREAD; ++j) {
                all_retry_cnt[i] += retry_cnt[j][i];
            }
        }
        std::fill(slt_need_clear, slt_need_clear + MAX_APP_THREAD, true);

        save_latency(++count);
        if (count >= TEST_EPOCH) {
            slt_need_stop = true;
        }

        if (dsm->getMyNodeID() == 1) {
            printf("total %lu", all_retry_cnt[0]);
            for (int i = 1; i < MAX_FLAG_NUM; ++i) {
                printf(",  retry%d %lu", i, all_retry_cnt[i]);
            }
            printf("\n");
        }

        double per_node_tp = cap * 1.0 / microseconds;
        uint64_t cluster_tp = dsm->sum((uint64_t)(per_node_tp * 1000));

        printf("%d, throughput %.4f\n", dsm->getMyNodeID(), per_node_tp);

        if (dsm->getMyNodeID() == 0) {
            printf("epoch %d passed!\n", count);
            printf("cluster throughput %.3f\n", cluster_tp / 1000.0);
            printf("\n");
        }
    }
    printf("[END]\n");
    for (int i = 0; i < kThreadCount; i++) {
        th[i].join();
        printf("Thread %d joined.\n", i);
    }
    // tree->statistics();
    dsm->barrier("fin");

    return 0;
}
