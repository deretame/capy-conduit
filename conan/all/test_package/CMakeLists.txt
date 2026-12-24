cmake_minimum_required(VERSION 3.20)
project(test_package LANGUAGES CXX)

include(FetchContent)

find_package(Threads REQUIRED)
find_package(capy-conduit CONFIG REQUIRED)

if(NOT TARGET Boost::capy)
    find_package(boost_capy CONFIG QUIET)
endif()
if(NOT TARGET Boost::capy)
    set(BOOST_CAPY_BUILD_TESTS OFF CACHE BOOL "" FORCE)
    set(BOOST_CAPY_BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
    set(BOOST_CAPY_BUILD_BENCH OFF CACHE BOOL "" FORCE)
    FetchContent_Declare(
        boost_capy
        GIT_REPOSITORY https://github.com/cppalliance/capy.git
        GIT_TAG develop
        GIT_SHALLOW TRUE
        GIT_SUBMODULES ""
    )
    FetchContent_MakeAvailable(boost_capy)
endif()

if(TARGET capy_conduit::capy_conduit)
    set(_capy_conduit_target capy_conduit::capy_conduit)
else()
    set(_capy_conduit_target capy-conduit::capy_conduit)
endif()

if(NOT TARGET concurrentqueue::concurrentqueue AND NOT TARGET unofficial::concurrentqueue::concurrentqueue)
    find_package(concurrentqueue CONFIG QUIET)
endif()

add_executable(${PROJECT_NAME} test_package.cpp)
target_compile_features(${PROJECT_NAME} PRIVATE cxx_std_20)
target_link_libraries(${PROJECT_NAME} PRIVATE ${_capy_conduit_target} Boost::capy)
if(TARGET concurrentqueue::concurrentqueue)
    target_link_libraries(${PROJECT_NAME} PRIVATE concurrentqueue::concurrentqueue)
elseif(TARGET unofficial::concurrentqueue::concurrentqueue)
    target_link_libraries(${PROJECT_NAME} PRIVATE unofficial::concurrentqueue::concurrentqueue)
endif()
if(MSVC AND NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    target_compile_options(${PROJECT_NAME} PRIVATE /utf-8)
endif()
