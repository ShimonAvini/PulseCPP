cmake_minimum_required(VERSION 3.20)
project(PulseCPP VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(ENABLE_ASAN "Enable AddressSanitizer" OFF)

if(MSVC)
    add_compile_options(/W4 /permissive- /utf-8 /EHsc)
    add_compile_definitions(_WIN32_WINNT=0x0A00 WIN32_LEAN_AND_MEAN NOMINMAX)
    if(ENABLE_ASAN)
        add_compile_options(/fsanitize=address /Zi)
    endif()
endif()

find_package(Crow CONFIG REQUIRED)
find_package(nlohmann_json CONFIG REQUIRED)
find_package(unofficial-sqlite3 CONFIG REQUIRED)
find_package(GTest CONFIG REQUIRED)

include_directories(${CMAKE_SOURCE_DIR}/include)

add_library(pulse_core STATIC
    src/ThreadPool.cpp
    src/DatabaseManager.cpp
    src/BatchWriter.cpp
)

target_link_libraries(pulse_core PUBLIC
    nlohmann_json::nlohmann_json
    unofficial::sqlite3::sqlite3
)

add_executable(pulse_server src/main.cpp)
target_link_libraries(pulse_server PRIVATE 
    pulse_core
    Crow::Crow 
)

if(WIN32)
    target_link_libraries(pulse_server PRIVATE ws2_32 mswsock)
endif()

enable_testing()
add_executable(pulse_tests tests/test_main.cpp)
target_link_libraries(pulse_tests PRIVATE 
    pulse_core
    GTest::gtest 
    GTest::gtest_main 
)

include(GoogleTest)
gtest_discover_tests(pulse_tests)
