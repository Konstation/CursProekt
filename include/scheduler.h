#pragma once

#include "config.h"

#include <chrono>
#include <csignal>
#include <map>
#include <mutex>
#include <string>
#include <sys/types.h>
#include <vector>

namespace dag {

enum class JobState {
    Pending,
    Running,
    Succeeded,
    Failed,
    Skipped,
};

class Scheduler {
public:
    explicit Scheduler(Config config);
    int run();

private:
    struct RuntimeJob {
        JobConfig config;
        JobState state = JobState::Pending;
        pid_t pid = -1;
        std::chrono::steady_clock::time_point started_at;
        std::vector<int> dependents;
    };

    bool dependenciesFinished(const RuntimeJob& job) const;
    bool tryLockMutexes(const RuntimeJob& job, std::vector<std::string>& locked);
    void unlockMutexes(const std::vector<std::string>& locked);
    bool startJob(RuntimeJob& job);
    std::size_t startReadyJobs();
    bool reapFinished(bool report_completion);
    RuntimeJob* findByPid(pid_t pid);
    void finishJob(RuntimeJob& job, int status, bool report_completion);
    void abortRunning(pid_t failed_pid);
    void signalProcessGroup(pid_t pid, int signal) const;
    static long long elapsedMilliseconds(const RuntimeJob& job);

    Config config_;
    std::map<int, RuntimeJob> jobs_;
    std::map<int, std::vector<std::string>> locked_mutexes_;
    std::map<std::string, std::mutex> mutexes_;
    std::size_t running_ = 0;
    std::size_t completed_ = 0;
};

}  // namespace dag
