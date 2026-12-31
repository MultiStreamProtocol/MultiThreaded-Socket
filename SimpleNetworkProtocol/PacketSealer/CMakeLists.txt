cmake_minimum_required(VERSION 3.25)

project(PacketSealer)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED True)

if (NOT TARGET Packet)
    add_subdirectory(../Packet Packet)
endif()

find_package(OpenSSL 3.0 REQUIRED COMPONENTS Crypto)
find_path(LZ4_INCLUDE_DIR lz4.h REQUIRED)
find_library(LZ4_LIBRARY lz4 REQUIRED)

file(GLOB_RECURSE SRC_FILES src/*.cpp include/*.hpp)

add_library(PacketSealer STATIC ${SRC_FILES})
target_link_libraries(PacketSealer PUBLIC Packet OpenSSL::Crypto PRIVATE ${LZ4_LIBRARY})

target_include_directories(PacketSealer
    PUBLIC
        ${PROJECT_SOURCE_DIR}/include
)
target_include_directories(PacketSealer SYSTEM PRIVATE ${LZ4_INCLUDE_DIR})

if(ENABLE_PRECOMPILE_HEADERS)
    target_precompile_headers(PacketSealer PRIVATE ../pch.hpp)
endif()
