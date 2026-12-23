#pragma once

#include <cstddef>
#include <set>
#include <string>
#include <vector>

namespace dag {

struct JobConfig {
    int id = 0;
    std::string command;
    std::vector<int> dependencies;
    std::vector<std::string> mutexes;
};

struct Config {
    std::size_t max_parallel = 1;
    std::set<std::string> mutexes;
    std::vector<JobConfig> jobs;
};

Config loadConfig(const std::string& path);

}  // namespace dag
