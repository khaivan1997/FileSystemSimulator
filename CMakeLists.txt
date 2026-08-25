cmake_minimum_required(VERSION 3.16)

if(POLICY CMP0169)
  cmake_policy(SET CMP0169 OLD) # allow direct FetchContent_Populate for manual source-only fetch
endif()

project(FileSystemSimulator LANGUAGES CXX) # TODO: give a real name to your project here

set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Search for SimGrid
set(CMAKE_MODULE_PATH ${CMAKE_MODULE_PATH} "${CMAKE_SOURCE_DIR}/cmake/Modules/")
find_package(SimGrid 3.27 REQUIRED) # This template requires SimGrid v3.27 because we use templated get()

include_directories(${SimGrid_INCLUDE_DIR})

include_directories(src)

find_path(ZMQ_INCLUDE_DIR NAMES zmq.hpp)
find_library(ZMQ_LIBRARY NAMES zmq)
if(NOT ZMQ_INCLUDE_DIR OR NOT ZMQ_LIBRARY)
  message(FATAL_ERROR "ZeroMQ (zmq.hpp / libzmq) not found. Please install libzmq development files.")
endif()

# Glob all source files from src directory
file(GLOB_RECURSE SRC_FILES "src/*.cpp" "src/*.c")

add_executable(FileSystemSimulator main.cpp ${SRC_FILES})
# Note: SimGrid and ZMQ are linked via elastisim_components (PUBLIC)

include(FetchContent)

set(ELASTISIM_GIT_TAG "main" CACHE STRING "Git tag or branch to fetch for ElastiSim when cloning automatically")

# Download ElastiSim to external/elastisim for easy development access
set(ELASTISIM_SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/external/elastisim")
set(ELASTISIM_EXAMPLE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/external/elastisim-example")
set(ELASTISIM_PYTHON_DIR "${CMAKE_CURRENT_SOURCE_DIR}/external/elastisim-python")

FetchContent_Declare(elastisim
  GIT_REPOSITORY https://github.com/elastisim/elastisim.git
  GIT_TAG ${ELASTISIM_GIT_TAG}
  SOURCE_DIR "${ELASTISIM_SOURCE_DIR}")

FetchContent_Declare(elastisim_example
  GIT_REPOSITORY https://github.com/elastisim/example-project.git
  GIT_TAG main
  SOURCE_DIR "${ELASTISIM_EXAMPLE_DIR}")

FetchContent_Declare(elastisim_python
  GIT_REPOSITORY https://github.com/elastisim/elastisim-python.git
  GIT_TAG main
  SOURCE_DIR "${ELASTISIM_PYTHON_DIR}")

FetchContent_GetProperties(elastisim)
if(NOT elastisim_POPULATED)
  FetchContent_Populate(elastisim)
endif()

message(STATUS "ElastiSim sources available at ${ELASTISIM_SOURCE_DIR}")

FetchContent_GetProperties(elastisim_example)
if(NOT elastisim_example_POPULATED)
  FetchContent_Populate(elastisim_example)
endif()

message(STATUS "ElastiSim example project available at ${ELASTISIM_EXAMPLE_DIR}")

FetchContent_GetProperties(elastisim_python)
if(NOT elastisim_python_POPULATED)
  FetchContent_Populate(elastisim_python)
endif()

message(STATUS "ElastiSim Python interface available at ${ELASTISIM_PYTHON_DIR}")

set(ELASTISIM_SOURCES
  ${ELASTISIM_SOURCE_DIR}/src/software/Job.cpp
  ${ELASTISIM_SOURCE_DIR}/src/system/Scheduler.cpp
  ${ELASTISIM_SOURCE_DIR}/src/system/Node.cpp
  ${ELASTISIM_SOURCE_DIR}/src/system/PeriodicInvoker.cpp
  ${ELASTISIM_SOURCE_DIR}/src/software/Workload.cpp
  ${ELASTISIM_SOURCE_DIR}/src/system/PlatformManager.cpp
  ${ELASTISIM_SOURCE_DIR}/src/tasks/Task.cpp
  ${ELASTISIM_SOURCE_DIR}/src/tasks/BusyWaitTask.cpp
  ${ELASTISIM_SOURCE_DIR}/src/tasks/CombinedTask.cpp
  ${ELASTISIM_SOURCE_DIR}/src/tasks/BurstBufferWriteTask.cpp
  ${CMAKE_CURRENT_SOURCE_DIR}/src/elastisim_ext/Sensing.cpp
  ${ELASTISIM_SOURCE_DIR}/src/system/JobSubmitter.cpp
  ${ELASTISIM_SOURCE_DIR}/src/software/Application.cpp
  ${ELASTISIM_SOURCE_DIR}/src/system/WalltimeMonitor.cpp
  ${ELASTISIM_SOURCE_DIR}/src/tasks/IoTask.cpp
  ${ELASTISIM_SOURCE_DIR}/src/tasks/BurstBufferReadTask.cpp
  ${ELASTISIM_SOURCE_DIR}/src/tasks/SequenceTask.cpp
  ${ELASTISIM_SOURCE_DIR}/src/software/Phase.cpp
  ${ELASTISIM_SOURCE_DIR}/src/interface/SchedulingInterface.cpp
  ${ELASTISIM_SOURCE_DIR}/src/system/messages/SimMsg.cpp
  ${ELASTISIM_SOURCE_DIR}/src/system/messages/SchedMsg.cpp
  ${ELASTISIM_SOURCE_DIR}/src/util/Configuration.cpp
  ${ELASTISIM_SOURCE_DIR}/src/tasks/CombinedGpuTask.cpp
  ${ELASTISIM_SOURCE_DIR}/src/system/Gpu.cpp
  ${ELASTISIM_SOURCE_DIR}/src/tasks/IdleTask.cpp
  ${ELASTISIM_SOURCE_DIR}/src/tasks/DelayTask.cpp
  ${ELASTISIM_SOURCE_DIR}/src/tasks/CombinedCpuTask.cpp
  ${ELASTISIM_SOURCE_DIR}/src/tasks/AsyncSleep.cpp
)

add_library(elastisim_components STATIC ${ELASTISIM_SOURCES})
target_include_directories(elastisim_components
  PUBLIC
    ${ELASTISIM_SOURCE_DIR}/src
    ${ELASTISIM_SOURCE_DIR}/src/interface
    ${ELASTISIM_SOURCE_DIR}/src/software
    ${ELASTISIM_SOURCE_DIR}/src/system
    ${ELASTISIM_SOURCE_DIR}/src/system/messages
    ${ELASTISIM_SOURCE_DIR}/src/tasks
    ${ELASTISIM_SOURCE_DIR}/src/util
    ${ELASTISIM_SOURCE_DIR}/third-party/exprtk
    ${ELASTISIM_SOURCE_DIR}/third-party/nlohmann_json
    ${ELASTISIM_SOURCE_DIR}/third-party/indicators
    ${ZMQ_INCLUDE_DIR})
target_link_libraries(elastisim_components PUBLIC ${SimGrid_LIBRARY} ${ZMQ_LIBRARY})
target_compile_features(elastisim_components PUBLIC cxx_std_23)

target_link_libraries(FileSystemSimulator PRIVATE elastisim_components)

# Patched ElastiSim headers (e.g. PfsReadTask.h / PfsWriteTask.h) live in
# src/elastisim_ext and must be found BEFORE the upstream ones in
# external/elastisim/src/tasks so the extended task classes are used.
target_include_directories(FileSystemSimulator BEFORE PRIVATE
  ${CMAKE_CURRENT_SOURCE_DIR}/src/elastisim_ext)

# The patched parser is the only translation unit pulling in third-party exprtk,
# whose legacy templates trip a default-error diagnostic on newer Clang. Scope
# the suppression to this file so the rest of the build stays strict.
set_source_files_properties(
  ${CMAKE_CURRENT_SOURCE_DIR}/src/elastisim_ext/utility.cpp
  PROPERTIES COMPILE_OPTIONS "-Wno-missing-template-arg-list-after-template-kw")
