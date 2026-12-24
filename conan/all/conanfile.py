from conan import ConanFile
from conan.tools.build import check_min_cppstd
from conan.tools.files import copy, get, save
from conan.tools.layout import basic_layout
import os

required_conan_version = ">=2.0"


class CapyConduitConan(ConanFile):
    name = "capy-conduit"
    description = (
        "Tokio-inspired C++20 coroutine-native async channels built on Boost.Capy"
    )
    license = "MIT"
    url = "https://github.com/deretame/capy-conduit"
    homepage = "https://github.com/deretame/capy-conduit"
    topics = (
        "async",
        "coroutines",
        "boost-capy",
        "capy",
        "channels",
        "header-only",
    )
    package_type = "header-library"
    settings = "os", "arch", "compiler", "build_type"
    options = {
        "with_concurrentqueue": [True, False],
    }
    default_options = {
        "with_concurrentqueue": False,
    }
    no_copy_source = True

    def layout(self):
        basic_layout(self, src_folder="src")

    def requirements(self):
        if self.options.with_concurrentqueue:
            self.requires("concurrentqueue/1.0.5", transitive_headers=True)

    def package_id(self):
        self.info.clear()

    def validate(self):
        check_min_cppstd(self, 20)

    def source(self):
        get(self, **self.conan_data["sources"][self.version], strip_root=True)

    def package(self):
        copy(
            self,
            "LICENSE",
            self.source_folder,
            os.path.join(self.package_folder, "licenses"),
        )
        copy(
            self,
            "*",
            os.path.join(self.source_folder, "include"),
            os.path.join(self.package_folder, "include"),
        )
        cq_val = 1 if self.options.with_concurrentqueue else 0
        save(
            self,
            os.path.join(self.package_folder, "include", "capy_conduit", "config.hpp"),
            (
                "#pragma once\n"
                "#ifndef CAPY_CONDUIT_ENABLE_CONCURRENTQUEUE\n"
                f"    #define CAPY_CONDUIT_ENABLE_CONCURRENTQUEUE {cq_val}\n"
                "#endif\n"
            ),
        )

    def package_info(self):
        self.cpp_info.bindirs = []
        self.cpp_info.libdirs = []

        self.cpp_info.set_property("cmake_file_name", "capy-conduit")
        self.cpp_info.set_property("cmake_target_name", "capy_conduit::capy_conduit")

        self.cpp_info.defines = [
            f"CAPY_CONDUIT_ENABLE_CONCURRENTQUEUE={1 if self.options.with_concurrentqueue else 0}",
        ]

        if self.options.with_concurrentqueue:
            self.cpp_info.requires.append("concurrentqueue::concurrentqueue")
