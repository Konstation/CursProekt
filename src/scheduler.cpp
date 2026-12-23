#include "scheduler.h"

#include <cerrno>
#include <chrono>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <utility>

namespace dag {

extern volatile std::sig_atomic_t received_signal;

Scheduler::Scheduler(Config config) : config_(std::move(config)) {
    for (const auto& name : config_.mutexes) {
        mutexes_.try_emplace(name);
    }
    for (const auto& job : config_.jobs) {
        RuntimeJob runtime;
        runtime.config = job;
        jobs_.emplace(job.id, std::move(runtime));
    }
    for (const auto& job : config_.jobs) {
        for (const int dependency : job.dependencies) {
            jobs_.at(dependency).dependents.push_back(job.id);
        }
    }
}

bool Scheduler::dependenciesFinished(const RuntimeJob& job) const {
    for (const int dependency : job.config.dependencies) {
        if (jobs_.at(dependency).state != JobState::Succeeded) {
            return false;
        }
    }
    return true;
}

bool Scheduler::tryLockMutexes(const RuntimeJob& job, std::vector<std::string>& locked) {
    for (const auto& name : job.config.mutexes) {
        if (!mutexes_.at(name).try_lock()) {
            unlockMutexes(locked);
            return false;
        }
        locked.push_back(name);
    }
    return true;
}

void Scheduler::unlockMutexes(const std::vector<std::string>& locked) {
    for (auto it = locked.rbegin(); it != locked.rend(); ++it) {
        mutexes_.at(*it).unlock();
    }
}

bool Scheduler::startJob(RuntimeJob& job) {
    std::vector<std::string> locked;
    if (!tryLockMutexes(job, locked)) {
        return false;
    }

    const pid_t pid = fork();
    if (pid < 0) {
        unlockMutexes(locked);
        throw std::runtime_error(std::string("fork failed: ") + std::strerror(errno));
    }
    if (pid == 0) {
        if (setpgid(0, 0) < 0) {
            std::cerr << "setpgid failed: " << std::strerror(errno) << '\n';
            _exit(126);
        }
        execl("/bin/sh", "sh", "-c", job.config.command.c_str(), static_cast<char*>(nullptr));
        std::cerr << "exec failed: " << std::strerror(errno) << '\n';
        _exit(127);
    }

    if (setpgid(pid, pid) < 0 && errno != EACCES && errno != ESRCH) {
        std::cerr << "Warning: setpgid for job " << job.config.id << ": "
                  << std::strerror(errno) << '\n';
    }

    job.pid = pid;
    job.state = JobState::Running;
    job.started_at = std::chrono::steady_clock::now();
    locked_mutexes_.emplace(job.config.id, std::move(locked));
    ++running_;
    std::cout << "[scheduler] START job=" << job.config.id << " pid=" << pid << std::endl;
    return true;
}

std::size_t Scheduler::startReadyJobs() {
    std::size_t started = 0;
    for (auto& [id, job] : jobs_) {
        if (running_ >= config_.max_parallel) {
            break;
        }
        if (job.state == JobState::Pending && dependenciesFinished(job) && startJob(job)) {
            ++started;
        }
    }
    return started;
}

Scheduler::RuntimeJob* Scheduler::findByPid(pid_t pid) {
    for (auto& [id, job] : jobs_) {
        if (job.state == JobState::Running && job.pid == pid) {
            return &job;
        }
    }
    return nullptr;
}

long long Scheduler::elapsedMilliseconds(const RuntimeJob& job) {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::now() - job.started_at)
        .count();
}

void Scheduler::finishJob(RuntimeJob& job, int status, bool report_completion) {
    const auto locks = locked_mutexes_.find(job.config.id);
    if (locks != locked_mutexes_.end()) {
        unlockMutexes(locks->second);
        locked_mutexes_.erase(locks);
    }

    --running_;
    if (WIFEXITED(status) && WEXITSTATUS(status) == 0) {
        job.state = JobState::Succeeded;
        ++completed_;
        if (report_completion) {
            std::cout << "[scheduler] DONE job=" << job.config.id << " time_ms="
                      << elapsedMilliseconds(job) << std::endl;
        }
        return;
    }

    job.state = JobState::Failed;
    if (report_completion) {
        if (WIFEXITED(status)) {
            std::cerr << "[scheduler] FAIL job=" << job.config.id << " exit_code="
                      << WEXITSTATUS(status) << " time_ms=" << elapsedMilliseconds(job) << std::endl;
        } else if (WIFSIGNALED(status)) {
            std::cerr << "[scheduler] FAIL job=" << job.config.id << " signal="
                      << WTERMSIG(status) << " time_ms=" << elapsedMilliseconds(job) << std::endl;
        } else {
            std::cerr << "[scheduler] FAIL job=" << job.config.id << std::endl;
        }
    }
}

bool Scheduler::reapFinished(bool report_completion) {
    bool changed = false;
    while (true) {
        int status = 0;
        const pid_t pid = waitpid(-1, &status, WNOHANG);
        if (pid > 0) {
            if (auto* job = findByPid(pid)) {
                finishJob(*job, status, report_completion);
                changed = true;
            }
            continue;
        }
        if (pid == 0 || errno == ECHILD) {
            break;
        }
        if (errno == EINTR) {
            continue;
        }
        throw std::runtime_error(std::string("waitpid failed: ") + std::strerror(errno));
    }
    return changed;
}

void Scheduler::signalProcessGroup(pid_t pid, int signal) const {
    if (pid > 0 && kill(-pid, signal) < 0 && errno != ESRCH) {
        std::cerr << "Warning: failed to signal process group " << pid << ": "
                  << std::strerror(errno) << '\n';
    }
}

void Scheduler::abortRunning(pid_t failed_pid) {
    signalProcessGroup(failed_pid, SIGTERM);
    for (const auto& [id, job] : jobs_) {
        if (job.state == JobState::Running) {
            signalProcessGroup(job.pid, SIGTERM);
        }
    }

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (running_ > 0 && std::chrono::steady_clock::now() < deadline) {
        reapFinished(false);
        if (running_ > 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
    }

    if (running_ > 0) {
        signalProcessGroup(failed_pid, SIGKILL);
        for (const auto& [id, job] : jobs_) {
            if (job.state == JobState::Running) {
                signalProcessGroup(job.pid, SIGKILL);
            }
        }
    }
    while (running_ > 0) {
        reapFinished(false);
        if (running_ > 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    }

    for (auto& [id, job] : jobs_) {
        if (job.state == JobState::Pending) {
            job.state = JobState::Skipped;
            std::cout << "[scheduler] SKIP job=" << id << std::endl;
        }
    }
}

int Scheduler::run() {
    std::cout << "[scheduler] DAG valid: jobs=" << jobs_.size()
              << " max_parallel=" << config_.max_parallel << std::endl;

    try {
        while (completed_ < jobs_.size()) {
            reapFinished(true);

            if (received_signal != 0) {
                const int signal = received_signal;
                std::cerr << "[scheduler] Interrupted by signal " << signal << std::endl;
                abortRunning(-1);
                return 128 + signal;
            }

            const RuntimeJob* failed = nullptr;
            for (const auto& [id, job] : jobs_) {
                if (job.state == JobState::Failed) {
                    failed = &job;
                    break;
                }
            }
            if (failed != nullptr) {
                const pid_t failed_pid = failed->pid;
                std::cerr << "[scheduler] Aborting DAG because job " << failed->config.id
                          << " failed" << std::endl;
                abortRunning(failed_pid);
                return 1;
            }

            startReadyJobs();
            if (completed_ == jobs_.size()) {
                break;
            }
            if (running_ == 0) {
                throw std::runtime_error("no runnable jobs; DAG execution cannot progress");
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }

        std::cout << "[scheduler] DAG completed successfully" << std::endl;
        return 0;
    } catch (...) {
        abortRunning(-1);
        throw;
    }
}

}
