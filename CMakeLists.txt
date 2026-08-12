cmake_minimum_required(VERSION 3.16)

project(minikv VERSION 0.1.0 LANGUAGES NONE)

if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
    message(FATAL_ERROR "MiniKV uses Linux epoll/eventfd. Build it in WSL2 or a Linux environment.")
endif()

enable_language(CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)

add_library(minikv_core
    src/common.cpp
    src/storage.cpp
    src/network.cpp
    src/raft_node.cpp
)

target_include_directories(minikv_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_link_libraries(minikv_core PUBLIC Threads::Threads)
target_compile_definitions(minikv_core PRIVATE _GNU_SOURCE=1)
target_compile_options(minikv_core PRIVATE -Wall -Wextra -Wpedantic -Wconversion)

add_executable(minikv src/main.cpp)
target_link_libraries(minikv PRIVATE minikv_core)
target_compile_options(minikv PRIVATE -Wall -Wextra -Wpedantic -Wconversion)

include(CTest)
if(BUILD_TESTING)
    add_executable(storage_test tests/storage_test.cpp)
    target_link_libraries(storage_test PRIVATE minikv_core)
    target_compile_options(storage_test PRIVATE -Wall -Wextra -Wpedantic -Wconversion)
    add_test(NAME storage_test COMMAND storage_test)
endif()
