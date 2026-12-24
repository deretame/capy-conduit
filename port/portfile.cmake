# Header-only library (overlay port / git registry usage).
# Note: Boost.Capy is not yet in the official vcpkg registry. Provide Boost::capy
# in your consumer project (e.g. via FetchContent or a local boost-capy overlay port).
set(VCPKG_BUILD_TYPE release)

vcpkg_from_github(
    OUT_SOURCE_PATH SOURCE_PATH
    REPO deretame/capy-conduit
    REF "v${VERSION}"
    SHA512 5e35ae0578e49558b1cdeac4aa7e29e05027234430efc34a27634722aa4a1f7236eac759a5f05eedcc7d5a938b692918e18a04d6c085f8745b8c7cadaeee06d1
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
