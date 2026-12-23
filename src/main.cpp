#include "config.h"
#include "scheduler.h"

#include <csignal>
#include <exception>
#include <iostream>
#include <utility>

namespace dag {
volatile std::sig_atomic_t received_signal = 0;
}

namespace {

void handleSignal(int signal) {
    dag::received_signal = signal;
}

void installSignalHandlers() {
    struct sigaction action {};
    action.sa_handler = handleSignal;
    sigemptyset(&action.sa_mask);
    action.sa_flags = 0;
    sigaction(SIGINT, &action, nullptr);
    sigaction(SIGTERM, &action, nullptr);
}

}  // namespace

int main(int argc, char* argv[]) {
    if (argc != 2) {
        std::cerr << "Usage: " << argv[0] << " <config.yaml>\n";
        return 2;
    }

    try {
        installSignalHandlers();
        auto config = dag::loadConfig(argv[1]);
        dag::Scheduler scheduler(std::move(config));
        return scheduler.run();
    } catch (const std::exception& error) {
        std::cerr << "Error: " << error.what() << '\n';
        return 2;
    }
}
