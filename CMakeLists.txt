cmake_minimum_required(VERSION 3.20)
project(capy-conduit VERSION 0.2.0 LANGUAGES CXX)

include(CMakePackageConfigHelpers)
include(FetchContent)
include(GNUInstallDirs)

find_package(Threads REQUIRED)

option(CAPY_CONDUIT_FETCH_CAPY
    "Download cppalliance/capy via FetchContent if Boost::capy is not already found" ON)
option(CAPY_CONDUIT_ENABLE_CONCURRENTQUEUE
    "Enable mpsc::lockfree_unbounded backed by moodycamel::ConcurrentQueue" OFF)
option(CAPY_CONDUIT_FETCH_CONCURRENTQUEUE
    "Download cameron314/concurrentqueue via FetchContent when enabled and not found" ON)
option(CAPY_CONDUIT_INSTALL
    "Generate install rules for capy-conduit" ${PROJECT_IS_TOP_LEVEL})
option(CAPY_CONDUIT_INSTALL_CPS
    "Install CPS package metadata (requires CMake >= 4.3)" OFF)
option(CAPY_CONDUIT_BUILD_TESTS
    "Build capy-conduit unit tests" ${PROJECT_IS_TOP_LEVEL})
option(CAPY_CONDUIT_BUILD_EXAMPLES
    "Build capy-conduit examples" ${PROJECT_IS_TOP_LEVEL})

set(CAPY_CONDUIT_CAPY_GIT_REPOSITORY "https://github.com/cppalliance/capy.git"
    CACHE STRING "Git repository for Boost.Capy")
set(CAPY_CONDUIT_CAPY_GIT_TAG "develop"
    CACHE STRING "Git branch, tag, or commit for Boost.Capy")

set(CAPY_CONDUIT_CONCURRENTQUEUE_GIT_REPOSITORY "https://github.com/cameron314/concurrentqueue.git"
    CACHE STRING "Git repository for moodycamel::ConcurrentQueue")
set(CAPY_CONDUIT_CONCURRENTQUEUE_GIT_TAG "v1.0.5"
    CACHE STRING "Git branch, tag, or commit for moodycamel::ConcurrentQueue")

# ---------------------------------------------------------------------------
# Dependency: Boost.Capy (find existing/installed first, optional FetchContent)
# ---------------------------------------------------------------------------
set(CAPY_CONDUIT_CAPY_IS_IMPORTED OFF)
if(TARGET Boost::capy)
    get_target_property(_capy_imported Boost::capy IMPORTED)
    if(_capy_imported)
        set(CAPY_CONDUIT_CAPY_IS_IMPORTED ON)
    endif()
else()
    find_package(boost_capy CONFIG QUIET)
    if(boost_capy_FOUND AND TARGET Boost::capy)
        set(CAPY_CONDUIT_CAPY_IS_IMPORTED ON)
    elseif(CAPY_CONDUIT_FETCH_CAPY)
        set(BOOST_CAPY_BUILD_TESTS OFF CACHE BOOL "" FORCE)
        set(BOOST_CAPY_BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
        set(BOOST_CAPY_BUILD_BENCH OFF CACHE BOOL "" FORCE)

        FetchContent_Declare(
            boost_capy
            GIT_REPOSITORY "${CAPY_CONDUIT_CAPY_GIT_REPOSITORY}"
            GIT_TAG "${CAPY_CONDUIT_CAPY_GIT_TAG}"
            GIT_SHALLOW TRUE
            GIT_SUBMODULES ""
        )
        FetchContent_MakeAvailable(boost_capy)
    elseif(CAPY_CONDUIT_BUILD_TESTS OR CAPY_CONDUIT_BUILD_EXAMPLES)
        message(FATAL_ERROR
            "Boost::capy was not found and CAPY_CONDUIT_FETCH_CAPY is OFF. "
            "Install boost_capy (pass CMAKE_PREFIX_PATH), provide Boost::capy "
            "in the parent project, or set -DCAPY_CONDUIT_FETCH_CAPY=ON.")
    else()
        message(STATUS
            "capy-conduit: Boost::capy not found (CAPY_CONDUIT_FETCH_CAPY=OFF); "
            "configuring header-only install target — consumers must provide Boost::capy.")
    endif()
endif()

# ---------------------------------------------------------------------------
# Optional Dependency: moodycamel::ConcurrentQueue (mpsc::lockfree_unbounded)
# ---------------------------------------------------------------------------
set(CAPY_CONDUIT_CONCURRENTQUEUE_PACKAGE "")
set(CAPY_CONDUIT_CONCURRENTQUEUE_TARGET "")
set(CAPY_CONDUIT_CONCURRENTQUEUE_IS_IMPORTED OFF)

if(CAPY_CONDUIT_ENABLE_CONCURRENTQUEUE)
    if(TARGET unofficial::concurrentqueue::concurrentqueue)
        set(CAPY_CONDUIT_CONCURRENTQUEUE_PACKAGE "unofficial-concurrentqueue")
        set(CAPY_CONDUIT_CONCURRENTQUEUE_TARGET unofficial::concurrentqueue::concurrentqueue)
        get_target_property(_cq_imported ${CAPY_CONDUIT_CONCURRENTQUEUE_TARGET} IMPORTED)
        if(_cq_imported)
            set(CAPY_CONDUIT_CONCURRENTQUEUE_IS_IMPORTED ON)
        endif()
    elseif(TARGET concurrentqueue::concurrentqueue)
        set(CAPY_CONDUIT_CONCURRENTQUEUE_PACKAGE "concurrentqueue")
        set(CAPY_CONDUIT_CONCURRENTQUEUE_TARGET concurrentqueue::concurrentqueue)
        get_target_property(_cq_imported ${CAPY_CONDUIT_CONCURRENTQUEUE_TARGET} IMPORTED)
        if(_cq_imported)
            set(CAPY_CONDUIT_CONCURRENTQUEUE_IS_IMPORTED ON)
        endif()
    elseif(TARGET concurrentqueue)
        set(CAPY_CONDUIT_CONCURRENTQUEUE_PACKAGE "concurrentqueue")
        set(CAPY_CONDUIT_CONCURRENTQUEUE_TARGET concurrentqueue)
        get_target_property(_cq_imported ${CAPY_CONDUIT_CONCURRENTQUEUE_TARGET} IMPORTED)
        if(_cq_imported)
            set(CAPY_CONDUIT_CONCURRENTQUEUE_IS_IMPORTED ON)
        endif()
    else()
        find_package(unofficial-concurrentqueue CONFIG QUIET)
        if(unofficial-concurrentqueue_FOUND AND TARGET unofficial::concurrentqueue::concurrentqueue)
            set(CAPY_CONDUIT_CONCURRENTQUEUE_PACKAGE "unofficial-concurrentqueue")
            set(CAPY_CONDUIT_CONCURRENTQUEUE_TARGET unofficial::concurrentqueue::concurrentqueue)
            set(CAPY_CONDUIT_CONCURRENTQUEUE_IS_IMPORTED ON)
        else()
            find_package(concurrentqueue CONFIG QUIET)
            if(concurrentqueue_FOUND AND TARGET concurrentqueue::concurrentqueue)
                set(CAPY_CONDUIT_CONCURRENTQUEUE_PACKAGE "concurrentqueue")
                set(CAPY_CONDUIT_CONCURRENTQUEUE_TARGET concurrentqueue::concurrentqueue)
                set(CAPY_CONDUIT_CONCURRENTQUEUE_IS_IMPORTED ON)
            elseif(CAPY_CONDUIT_FETCH_CONCURRENTQUEUE)
                FetchContent_Declare(
                    concurrentqueue
                    GIT_REPOSITORY "${CAPY_CONDUIT_CONCURRENTQUEUE_GIT_REPOSITORY}"
                    GIT_TAG "${CAPY_CONDUIT_CONCURRENTQUEUE_GIT_TAG}"
                    GIT_SHALLOW TRUE
                    GIT_SUBMODULES ""
                )
                FetchContent_MakeAvailable(concurrentqueue)
                set(CAPY_CONDUIT_CONCURRENTQUEUE_PACKAGE "concurrentqueue")
                if(TARGET concurrentqueue::concurrentqueue)
                    set(CAPY_CONDUIT_CONCURRENTQUEUE_TARGET concurrentqueue::concurrentqueue)
                else()
                    set(CAPY_CONDUIT_CONCURRENTQUEUE_TARGET concurrentqueue)
                endif()
            else()
                find_package(concurrentqueue CONFIG REQUIRED)
                set(CAPY_CONDUIT_CONCURRENTQUEUE_PACKAGE "concurrentqueue")
                set(CAPY_CONDUIT_CONCURRENTQUEUE_TARGET concurrentqueue::concurrentqueue)
                set(CAPY_CONDUIT_CONCURRENTQUEUE_IS_IMPORTED ON)
            endif()
        endif()
    endif()
endif()

set(CAPY_CONDUIT_ENABLE_CONCURRENTQUEUE_VALUE 0)
if(CAPY_CONDUIT_ENABLE_CONCURRENTQUEUE)
    set(CAPY_CONDUIT_ENABLE_CONCURRENTQUEUE_VALUE 1)
endif()

configure_file(
    "${CMAKE_CURRENT_SOURCE_DIR}/cmake/config.hpp.in"
    "${CMAKE_CURRENT_BINARY_DIR}/include/capy_conduit/config.hpp"
    @ONLY
)

add_library(capy_conduit INTERFACE)
add_library(capy_conduit::capy_conduit ALIAS capy_conduit)

target_include_directories(capy_conduit
    INTERFACE
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<BUILD_INTERFACE:${CMAKE_CURRENT_BINARY_DIR}/include>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)
target_compile_features(capy_conduit INTERFACE cxx_std_20)

if(TARGET Boost::capy)
    if(CAPY_CONDUIT_CAPY_IS_IMPORTED)
        target_link_libraries(capy_conduit INTERFACE Boost::capy)
    else()
        target_link_libraries(capy_conduit INTERFACE $<BUILD_INTERFACE:Boost::capy>)
    endif()
endif()

if(CAPY_CONDUIT_ENABLE_CONCURRENTQUEUE)
    target_compile_definitions(capy_conduit INTERFACE CAPY_CONDUIT_ENABLE_CONCURRENTQUEUE=1)
    if(CAPY_CONDUIT_CONCURRENTQUEUE_IS_IMPORTED)
        target_link_libraries(capy_conduit INTERFACE ${CAPY_CONDUIT_CONCURRENTQUEUE_TARGET})
    else()
        target_link_libraries(capy_conduit INTERFACE $<BUILD_INTERFACE:${CAPY_CONDUIT_CONCURRENTQUEUE_TARGET}>)
    endif()
else()
    target_compile_definitions(capy_conduit INTERFACE CAPY_CONDUIT_ENABLE_CONCURRENTQUEUE=0)
endif()

if(CAPY_CONDUIT_INSTALL)
    install(TARGETS capy_conduit
        EXPORT capy-conduit-targets
    )

    install(DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}/include/"
        DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}"
    )

    install(FILES "${CMAKE_CURRENT_BINARY_DIR}/include/capy_conduit/config.hpp"
        DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}/capy_conduit"
    )

    install(EXPORT capy-conduit-targets
        FILE capy-conduit-targets.cmake
        NAMESPACE capy_conduit::
        DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/capy-conduit"
    )

    configure_package_config_file(
        "${CMAKE_CURRENT_SOURCE_DIR}/cmake/capy-conduit-config.cmake.in"
        "${CMAKE_CURRENT_BINARY_DIR}/capy-conduit-config.cmake"
        INSTALL_DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/capy-conduit"
    )

    write_basic_package_version_file(
        "${CMAKE_CURRENT_BINARY_DIR}/capy-conduit-config-version.cmake"
        VERSION "${PROJECT_VERSION}"
        COMPATIBILITY SameMinorVersion
    )

    install(FILES
        "${CMAKE_CURRENT_BINARY_DIR}/capy-conduit-config.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/capy-conduit-config-version.cmake"
        DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/capy-conduit"
    )

    if(CAPY_CONDUIT_INSTALL_CPS)
        if(CMAKE_VERSION VERSION_LESS 4.3)
            message(FATAL_ERROR
                "CAPY_CONDUIT_INSTALL_CPS requires CMake 4.3 or newer (found ${CMAKE_VERSION}).")
        endif()
        install(PACKAGE_INFO capy-conduit
            EXPORT capy-conduit-targets
            VERSION "${PROJECT_VERSION}"
            VERSION_SCHEMA simple
            COMPAT_VERSION "0.2.0"
            LICENSE "MIT"
            DESCRIPTION "Tokio-inspired C++20 coroutine-native async channels built on Boost.Capy"
            HOMEPAGE_URL "https://github.com/deretame/capy-conduit"
            DEFAULT_TARGETS capy_conduit
        )
    endif()
endif()

if(CAPY_CONDUIT_BUILD_TESTS)
    enable_testing()

    set(CAPY_CONDUIT_TEST_SOURCES
        tests/test_channels.cpp
        tests/test_streams.cpp
    )
    if(CAPY_CONDUIT_ENABLE_CONCURRENTQUEUE)
        list(APPEND CAPY_CONDUIT_TEST_SOURCES tests/test_lockfree.cpp)
    endif()

    set(CAPY_CONDUIT_TEST_SUITE_TARGET "")
    if(TARGET Boost::capy_test_suite_main)
        set(CAPY_CONDUIT_TEST_SUITE_TARGET Boost::capy_test_suite_main)
    elseif(TARGET boost_capy_test_suite_main)
        set(CAPY_CONDUIT_TEST_SUITE_TARGET boost_capy_test_suite_main)
    elseif(TARGET Boost::boost_capy_test_suite_main)
        set(CAPY_CONDUIT_TEST_SUITE_TARGET Boost::boost_capy_test_suite_main)
    else()
        message(FATAL_ERROR
            "Could not find Boost::capy_test_suite_main / boost_capy_test_suite_main target from Boost.Capy.")
    endif()

    add_executable(capy_conduit_tests ${CAPY_CONDUIT_TEST_SOURCES})
    target_link_libraries(capy_conduit_tests PRIVATE
        capy_conduit::capy_conduit
        ${CAPY_CONDUIT_TEST_SUITE_TARGET}
    )
    if(MSVC AND NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
        target_compile_options(capy_conduit_tests PRIVATE /utf-8 /W4)
    else()
        target_compile_options(capy_conduit_tests PRIVATE -Wall -Wextra)
    endif()
    add_test(NAME capy_conduit_tests COMMAND capy_conduit_tests)
endif()

if(CAPY_CONDUIT_BUILD_EXAMPLES)
    add_executable(capy_conduit_quickstart
        examples/quickstart.cpp
    )
    target_link_libraries(capy_conduit_quickstart PRIVATE
        capy_conduit::capy_conduit
    )
    if(MSVC AND NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
        target_compile_options(capy_conduit_quickstart PRIVATE /utf-8 /W4)
    else()
        target_compile_options(capy_conduit_quickstart PRIVATE -Wall -Wextra)
    endif()
endif()
