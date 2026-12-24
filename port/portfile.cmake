# Header-only library (overlay port / git registry usage).
# Note: Boost.Capy is not yet in the official vcpkg registry. Provide Boost::capy
# in your consumer project (e.g. via FetchContent or a local boost-capy overlay port).
set(VCPKG_BUILD_TYPE release)

vcpkg_from_github(
    OUT_SOURCE_PATH SOURCE_PATH
    REPO deretame/capy-conduit
    REF "v${VERSION}"
    SHA512 470444c37c94bd583dc542ff316e5076400779ab7d6945ddf556af82971ed810a1bbf146a1eacc1b66b55d0568518c6b37d6494529f5be8c74dcf998923c6da4
    HEAD_REF main
)

vcpkg_check_features(OUT_FEATURE_OPTIONS FEATURE_OPTIONS
    FEATURES
        "concurrentqueue" CAPY_CONDUIT_ENABLE_CONCURRENTQUEUE
)

vcpkg_cmake_configure(
    SOURCE_PATH "${SOURCE_PATH}"
    OPTIONS
        ${FEATURE_OPTIONS}
        -DCAPY_CONDUIT_FETCH_CAPY=OFF
        -DCAPY_CONDUIT_FETCH_CONCURRENTQUEUE=OFF
        -DCAPY_CONDUIT_BUILD_TESTS=OFF
        -DCAPY_CONDUIT_BUILD_EXAMPLES=OFF
)

vcpkg_cmake_install()
vcpkg_cmake_config_fixup(CONFIG_PATH "lib/cmake/capy-conduit")

file(REMOVE_RECURSE "${CURRENT_PACKAGES_DIR}/debug" "${CURRENT_PACKAGES_DIR}/lib")

vcpkg_install_copyright(FILE_LIST "${SOURCE_PATH}/LICENSE")
