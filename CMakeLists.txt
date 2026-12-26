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

# Program 1: live BloFin data -> Kafka + recording
add_executable(collector apps/collector.cpp)
target_include_directories(collector PRIVATE src)

# Ask the compiler to warn about likely mistakes.
if(MSVC)
  target_compile_options(collector PRIVATE /W4)
else()
  target_compile_options(collector PRIVATE -Wall -Wextra -Wpedantic)
endif()