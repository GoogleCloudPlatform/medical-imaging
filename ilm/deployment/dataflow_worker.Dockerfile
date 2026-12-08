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
#
# ==============================================================================
# ILM Dataflow Worker Base Image
#
# See go/beam-sdk-containers#python-sdk-images for more info about base images.
FROM gcr.io/cloud-dataflow/v1beta3/beam_python3.14_sdk:2.78.0

ARG WORKDIR=/dataflow/template

RUN apt-get update && \
    apt-get upgrade -y && \
    mkdir -p ${WORKDIR} "${WORKDIR}/ilm"

WORKDIR ${WORKDIR}
COPY ilm/deployment/requirements.txt .

## Note: the worker needs pip during runtime so we cannot uninstall it.
RUN python3 -m pip install -r requirements.txt --require-hashes && \
    rm requirements.txt && \
    cp /opt/apache/beam/tars/apache-beam.tar.gz apache-beam.tar.gz

COPY ./pathology/__init__.py /pathology/
COPY ./pathology/shared_libs/__init__.py /pathology/shared_libs/
COPY ./pathology/shared_libs/test_utils/__init__.py /pathology/shared_libs/test_utils/
COPY ./pathology/shared_libs/test_utils/gcs_mock /pathology/shared_libs/test_utils/gcs_mock/
COPY ilm/ ilm/
COPY ilm/batch_pipeline_main.py .

# Security fixes
RUN rm -rf \
    # Remove go binaries from gcloud SDK that trigger twistlock warnings.
    /usr/local/gcloud/google-cloud-sdk/bin/anthoscli \
    /usr/local/gcloud/google-cloud-sdk/bin/gcloud-crc32c \
    # Remove unused go file built with go1.18 which triggers vulnerabilities.
    /opt/google/dataflow/boot \
    /usr/local/gcloud/google-cloud-sdk/platform/bundledpythonunix/lib/python3.*/site-packages/cryptography*

# Remove packages with potential vulnerabilities
RUN apt-get purge -y \
    mariadb-common \
    git \
    curl \
    libsqlite3-0 \
    libtiff-dev && \
    apt-get autoremove -y

# Run unit tests on the worker.
ENV PYTHONPATH="${PYTHONPATH}:/"
RUN set -e && \
    python3 -m unittest discover -p "*_test.py" && \
    set +e
