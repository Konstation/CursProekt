#include "config.h"

#include <yaml-cpp/yaml.h>

#include <algorithm>
#include <cctype>
#include <functional>
#include <queue>
#include <sstream>
#include <stdexcept>
#include <unordered_map>
#include <unordered_set>
#include <utility>

namespace dag {
namespace {

void requireKeys(const YAML::Node& node, const std::set<std::string>& allowed,
                 const std::string& context) {
    for (const auto& entry : node) {
        const auto key = entry.first.as<std::string>();
        if (allowed.count(key) == 0) {
            throw std::runtime_error(context + ": unknown key '" + key + "'");
        }
    }
}

std::string readName(const YAML::Node& node, const std::string& context) {
    if (!node || !node.IsScalar()) {
        throw std::runtime_error(context + ": expected a non-empty name");
    }
    const auto name = node.as<std::string>();
    if (name.empty() ||
        std::any_of(name.begin(), name.end(), [](unsigned char c) { return std::isspace(c) != 0; })) {
        throw std::runtime_error(context + ": name must be non-empty and contain no whitespace");
    }
    return name;
}

void validateGraph(Config& config) {
    if (config.jobs.empty()) {
        throw std::runtime_error("jobs: at least one job is required");
    }

    std::unordered_map<int, std::size_t> by_id;
    for (std::size_t i = 0; i < config.jobs.size(); ++i) {
        auto& job = config.jobs[i];
        if (job.id <= 0) {
            throw std::runtime_error("job id must be a positive integer");
        }
        if (!by_id.emplace(job.id, i).second) {
            throw std::runtime_error("duplicate job id " + std::to_string(job.id));
        }
        std::sort(job.mutexes.begin(), job.mutexes.end());
        if (std::adjacent_find(job.mutexes.begin(), job.mutexes.end()) != job.mutexes.end()) {
            throw std::runtime_error("job " + std::to_string(job.id) + ": duplicate mutex");
        }
        for (const auto& name : job.mutexes) {
            if (config.mutexes.count(name) == 0) {
                throw std::runtime_error("job " + std::to_string(job.id) +
                                         ": undeclared mutex '" + name + "'");
            }
        }
    }

    std::vector<std::vector<int>> outgoing(config.jobs.size());
    std::vector<std::vector<int>> undirected(config.jobs.size());
    std::vector<std::size_t> indegree(config.jobs.size(), 0);

    for (std::size_t i = 0; i < config.jobs.size(); ++i) {
        auto& job = config.jobs[i];
        std::sort(job.dependencies.begin(), job.dependencies.end());
        if (std::adjacent_find(job.dependencies.begin(), job.dependencies.end()) !=
            job.dependencies.end()) {
            throw std::runtime_error("job " + std::to_string(job.id) + ": duplicate dependency");
        }
        for (const int dependency : job.dependencies) {
            const auto found = by_id.find(dependency);
            if (found == by_id.end()) {
                throw std::runtime_error("job " + std::to_string(job.id) +
                                         ": unknown dependency " + std::to_string(dependency));
            }
            if (dependency == job.id) {
                throw std::runtime_error("job " + std::to_string(job.id) + " depends on itself");
            }
            const auto parent = found->second;
            outgoing[parent].push_back(i);
            undirected[parent].push_back(i);
            undirected[i].push_back(parent);
            ++indegree[i];
        }
    }

    std::queue<std::size_t> ready;
    for (std::size_t i = 0; i < indegree.size(); ++i) {
        if (indegree[i] == 0) {
            ready.push(i);
        }
    }
    if (ready.empty()) {
        throw std::runtime_error("DAG has no start jobs");
    }

    std::size_t visited = 0;
    while (!ready.empty()) {
        const auto current = ready.front();
        ready.pop();
        ++visited;
        for (const auto next : outgoing[current]) {
            if (--indegree[next] == 0) {
                ready.push(next);
            }
        }
    }
    if (visited != config.jobs.size()) {
        throw std::runtime_error("DAG contains a cycle");
    }

    std::size_t terminal_count = 0;
    for (const auto& edges : outgoing) {
        if (edges.empty()) {
            ++terminal_count;
        }
    }
    if (terminal_count == 0) {
        throw std::runtime_error("DAG has no terminal jobs");
    }

    std::vector<bool> seen(config.jobs.size(), false);
    std::queue<std::size_t> pending;
    pending.push(0);
    seen[0] = true;
    std::size_t component_size = 0;
    while (!pending.empty()) {
        const auto current = pending.front();
        pending.pop();
        ++component_size;
        for (const auto next : undirected[current]) {
            if (!seen[next]) {
                seen[next] = true;
                pending.push(next);
            }
        }
    }
    if (component_size != config.jobs.size()) {
        throw std::runtime_error("DAG must contain exactly one connected component");
    }
}

}  // namespace

Config loadConfig(const std::string& path) {
    try {
        const YAML::Node root = YAML::LoadFile(path);
        if (!root.IsMap()) {
            throw std::runtime_error("configuration root must be a mapping");
        }
        requireKeys(root, {"max_parallel", "mutexes", "jobs"}, "configuration");

        Config config;
        if (root["max_parallel"]) {
            const auto value = root["max_parallel"].as<long long>();
            if (value <= 0) {
                throw std::runtime_error("max_parallel must be greater than zero");
            }
            config.max_parallel = static_cast<std::size_t>(value);
        }

        if (root["mutexes"]) {
            const YAML::Node mutexes = root["mutexes"];
            if (!mutexes.IsSequence()) {
                throw std::runtime_error("mutexes must be a sequence");
            }
            for (const auto& entry : mutexes) {
                const auto name = readName(entry, "mutexes");
                if (!config.mutexes.insert(name).second) {
                    throw std::runtime_error("duplicate mutex declaration '" + name + "'");
                }
            }
        }

        const YAML::Node jobs = root["jobs"];
        if (!jobs || !jobs.IsSequence()) {
            throw std::runtime_error("jobs must be a sequence");
        }

        for (const auto& entry : jobs) {
            if (!entry.IsMap()) {
                throw std::runtime_error("each job must be a mapping");
            }
            requireKeys(entry, {"id", "command", "depends_on", "mutexes"}, "job");

            JobConfig job;
            job.id = entry["id"].as<int>();
            if (!entry["command"] || !entry["command"].IsScalar()) {
                throw std::runtime_error("job " + std::to_string(job.id) +
                                         ": command must be a non-empty string");
            }
            job.command = entry["command"].as<std::string>();
            if (job.command.empty()) {
                throw std::runtime_error("job " + std::to_string(job.id) +
                                         ": command must be a non-empty string");
            }

            if (entry["depends_on"]) {
                if (!entry["depends_on"].IsSequence()) {
                    throw std::runtime_error("job " + std::to_string(job.id) +
                                             ": depends_on must be a sequence");
                }
                for (const auto& dependency : entry["depends_on"]) {
                    job.dependencies.push_back(dependency.as<int>());
                }
            }

            if (entry["mutexes"]) {
                if (!entry["mutexes"].IsSequence()) {
                    throw std::runtime_error("job " + std::to_string(job.id) +
                                             ": mutexes must be a sequence");
                }
                for (const auto& mutex : entry["mutexes"]) {
                    job.mutexes.push_back(readName(mutex, "job " + std::to_string(job.id)));
                }
            }
            config.jobs.push_back(std::move(job));
        }

        validateGraph(config);
        return config;
    } catch (const YAML::Exception& error) {
        throw std::runtime_error("failed to parse '" + path + "': " + error.what());
    }
}

}
