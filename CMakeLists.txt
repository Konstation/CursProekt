cmake_minimum_required(VERSION 3.16)

project(dag_scheduler VERSION 1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(yaml-cpp REQUIRED)

add_executable(dag_scheduler
    src/main.cpp
    src/config.cpp
    src/scheduler.cpp
)

target_include_directories(dag_scheduler PRIVATE include)

if(TARGET yaml-cpp::yaml-cpp)
    target_link_libraries(dag_scheduler PRIVATE yaml-cpp::yaml-cpp)
elseif(TARGET yaml-cpp)
    target_link_libraries(dag_scheduler PRIVATE yaml-cpp)
else()
    target_include_directories(dag_scheduler PRIVATE ${YAML_CPP_INCLUDE_DIRS})
    target_link_libraries(dag_scheduler PRIVATE ${YAML_CPP_LIBRARIES})
endif()

if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(dag_scheduler PRIVATE -Wall -Wextra -Wpedantic)
endif()
