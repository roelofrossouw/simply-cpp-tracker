cmake_minimum_required(VERSION 3.22)
set(SC_MODULE tracker)
project(simply-cpp-${SC_MODULE} HOMEPAGE_URL "https://github.com/roelofrossouw/simply-cpp-tracker" LANGUAGES CXX)
include(cmake/sc_bootstrap.cmake)

option(SC_TRACKER_BUILD_TESTS "Build simply-cpp-tracker tests" ${PROJECT_IS_TOP_LEVEL})

get_sc_version()
message(STATUS "SimplyCPP ${SC_MODULE} Version: ${SC_VERSION}")

# sc::config, sc::log_level; nlohmann/json comes with it.
find_or_install_package(sc-core simply-cpp-dev simply-cpp 4.0.0)
find_or_install_package(sc-net simply-cpp-net-dev simply-cpp-net 1.0.0)
# The devices' connections; 5.0.1: data that arrives with the peer's FIN.
find_or_install_package(sc-tcp simply-cpp-tcp-dev simply-cpp-tcp 5.0.1)
# The producer and its security (SASL/SCRAM, TLS, a password file).
find_or_install_package(sc-kafka simply-cpp-kafka-dev simply-cpp-kafka 6.0.0)
# The commands waiting for devices; slot routing for Cluster.
find_or_install_package(sc-redis simply-cpp-redis-dev simply-cpp-redis 5.0.0)
# GET /status, /metrics, POST /commands/rescan; 3.2.0: security headers.
find_or_install_package(sc-rest-server simply-cpp-rest-server-dev simply-cpp-rest-server 3.2.0)

set(SOURCE_OBJECTS include/sc/tracker/tracker.h)
set(SOURCE_LIBRARIES)
set(SOURCE_LINK_LIBRARIES)

add_sc_object(stats)
add_sc_object(listener
        LINK_LIBRARIES sc::sc-tcp sc::sc-net
        PUBLIC_LINK_LIBRARIES sc::sc-tcp sc::sc-net)
add_sc_object(commands
        LINK_LIBRARIES sc::sc-redis sc::sc-tcp sc::sc-net
        PUBLIC_LINK_LIBRARIES sc::sc-redis)
add_sc_object(service
        LINK_LIBRARIES sc::sc-kafka sc::sc-rest-server sc::sc-redis sc::sc-tcp sc::sc-net
        PUBLIC_LINK_LIBRARIES sc::sc-kafka sc::sc-rest-server)

add_sc_libraries(DESCRIPTION "simply-cpp GPS tracker listeners: TCP devices to Kafka through a brand's protocol, commands from Redis, figures, REST, systemd")
target_compile_features(sc-tracker PUBLIC cxx_std_20)
target_compile_features(sc-tracker-shared PUBLIC cxx_std_20)

install_sc_module(PATH_VARS CMAKE_INSTALL_INCLUDEDIR)
install(FILES cmake/SimplyCppFunctions.cmake cmake/sc_bootstrap.cmake
        DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/sc-tracker
        COMPONENT development)

if (SC_TRACKER_BUILD_TESTS)
    enable_testing()
    add_subdirectory(tests sc-tracker-test)
endif ()

package_sc_module(DEV_DEPENDS "simply-cpp-dev (>= 4.0.0~)" "simply-cpp-net-dev (>= 1.0.0~)" "simply-cpp-tcp-dev (>= 5.0.1~)"
        "simply-cpp-kafka-dev (>= 6.0.0~)" "simply-cpp-redis-dev (>= 5.0.0~)" "simply-cpp-rest-server-dev (>= 3.2.0~)")
