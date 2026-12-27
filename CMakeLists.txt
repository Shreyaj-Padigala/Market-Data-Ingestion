cmake_minimum_required(VERSION 3.24)

project(market_data_ingestion LANGUAGES CXX)

# Use C++20, and stop if the compiler doesn't support it.
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# Build the fast, optimized version unless told otherwise.
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release)
endif()

# Download IXWebSocket, the library that connects to BloFin.
include(FetchContent)
set(USE_TLS ON)  # Needed for secure wss:// connections.
FetchContent_Declare(
  ixwebsocket
  GIT_REPOSITORY https://github.com/machinezone/IXWebSocket.git
  GIT_TAG v11.4.5
  GIT_SHALLOW TRUE
)
FetchContent_MakeAvailable(ixwebsocket)

# Program 1: live BloFin data (Kafka and the recording come later)
add_executable(collector
  apps/collector.cpp
  src/collect/blofin_client.cpp
)
target_include_directories(collector PRIVATE src)
target_link_libraries(collector PRIVATE ixwebsocket)

# Ask the compiler to warn about likely mistakes.
if(MSVC)
  target_compile_options(collector PRIVATE /W4)
else()
  target_compile_options(collector PRIVATE -Wall -Wextra -Wpedantic)
endif()
