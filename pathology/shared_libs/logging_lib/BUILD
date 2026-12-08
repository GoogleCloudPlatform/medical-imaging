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

licenses(["notice"])

package(
    default_applicable_licenses = ["//pathology:license"],
    default_visibility = ["//pathology:__subpackages__"],
)

py_library(
    name = "cloud_logging_client",
    srcs = [
        "cloud_logging_client.py",
    ],
    srcs_version = "PY3",
    type_checking = True,
    deps = [
        requirement("absl-py"),
        requirement("google-auth"),
        ":cloud_logging_client_instance",
        "//pathology/shared_libs/flags:secret_flag_utils",
        requirement("psutil"),
    ],
)

py_library(
    name = "cloud_logging_client_instance",
    srcs = [
        "cloud_logging_client_instance.py",
    ],
    srcs_version = "PY3",
    type_checking = True,
    deps = [
        requirement("absl-py"),
        requirement("google-auth"),
        requirement("google-cloud-logging"),
    ],
)

py_test(
    name = "cloud_logging_client_test",
    srcs = [
        "cloud_logging_client_test.py",
    ],
    python_version = "PY3",
    srcs_version = "PY3",
    type_checking = True,
    deps = [
        requirement("absl-py"),
        requirement("google-auth"),
        ":cloud_logging_client",
        ":cloud_logging_client_instance",
        requirement("google-cloud-logging"),
    ],
)

filegroup(
    name = "logging_lib_sources",
    srcs = glob(
        ["**/*"],
        exclude = ["BUILD"],
    ),
    visibility = ["//visibility:public"],
)
