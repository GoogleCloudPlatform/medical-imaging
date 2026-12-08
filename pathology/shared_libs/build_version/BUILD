load("@pathology_cloud_deps//:requirements.bzl", "requirement")

# Copyright 2023 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
# ==============================================================================

package(
    default_applicable_licenses = ["//pathology:license"],
    default_visibility = ["//pathology:__subpackages__"],
)

licenses(["notice"])

py_library(
    name = "build_version",
    srcs = [
        "build_version.py",
    ],
    data = ["build_version.txt"],
    srcs_version = "PY3",
    type_checking = True,
    deps = [
        "//pathology/shared_libs/logging_lib:cloud_logging_client",
    ],
)

py_test(
    name = "build_version_test",
    srcs = [
        "build_version_test.py",
    ],
    type_checking = True,
    deps = [
        requirement("absl-py"),
        ":build_version",
        "//pathology/shared_libs/logging_lib:cloud_logging_client",
    ],
)
