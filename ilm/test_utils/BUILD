# Copyright 2024 Google LLC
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

load("@pathology_cloud_deps//:requirements.bzl", "requirement")

licenses(["notice"])

package(
    default_applicable_licenses = ["//pathology:license"],
    default_visibility = ["//ilm:__subpackages__"],
)

py_library(
    name = "test_const",
    testonly = True,
    srcs = ["test_const.py"],
    type_checking = True,
    deps = [
        "//ilm:ilm_config",
        "//ilm:ilm_types",
    ],
)
