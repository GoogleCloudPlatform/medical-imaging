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
# Base Debian Docker container for wsi image ingestion
#
# Debian 13.8-slim + Python 3.15.2
#
FROM debian:13.8-slim

# Start Python 3.15.2 install.
# docker install code from offical python 3.15.2 DOCKER image.
# https://github.com/docker-library/python/blob/f4c67ece208dead594e43628d22e3c6027dd97ab/3.15/slim-trixie/Dockerfile

# ensure local python is preferred over distribution python
ENV PATH /usr/local/bin:$PATH

# cannot remove LANG even though https://bugs.python.org/issue19846 is fixed
# - embedded interpreters (uWSGI, mod_wsgi, etc) skip locale coercion and UTF-8 mode before Python 3.15, so they fall back to ASCII
# - musl (alpine) never gets LC_CTYPE set, so anything that reads locale environment variables (babel) finds none
# last attempted removal of LANG broke many users:
# https://github.com/docker-library/python/pull/570
# embedded interpreter reproducer (fails with UnicodeEncodeError without LANG on 3.14 and earlier, needs a non-slim Debian variant for gcc):
# docker run --rm --env LANG= python:3.15 sh -c 'printf "#include <Python.h>\nint main(){Py_Initialize();PyRun_SimpleString(\"print(chr(252),flush=True)\");}" | gcc -x c - $(python3-config --embed --cflags --ldflags) && ./a.out'
ENV LANG C.UTF-8

# runtime dependencies
RUN set -eux; \
  apt-get update; \
  apt-get install -y --no-install-recommends \
    ca-certificates \
    netbase \
    tzdata \
  ; \
  apt-get dist-clean

ENV PYTHON_VERSION 3.15.2
ENV PYTHON_SHA256 8b5536d280142ecf6cdfe15d12a21ba1c65e300bbf7b28a8d0cdb849575797de

RUN set -eux; \
  \
  savedAptMark="$(apt-mark showmanual)"; \
  apt-get update; \
  apt-get install -y --no-install-recommends \
    dpkg-dev \
    g++ \
    gcc \
    gnupg \
    libbluetooth-dev \
    libbz2-dev \
    libc6-dev \
    libdb-dev \
    libffi-dev \
    libgdbm-dev \
    liblzma-dev \
    libmpdec-dev \
    libncursesw5-dev \
    libreadline-dev \
    libsqlite3-dev \
    libssl-dev \
    libzstd-dev \
    make \
    tk-dev \
    uuid-dev \
    wget \
    xz-utils \
    zlib1g-dev \
  ; \
  \
  wget -O python.tar.xz "https://www.python.org/ftp/python/3.15.2/Python-3.15.2.tar.xz"; \
  echo "$PYTHON_SHA256 *python.tar.xz" | sha256sum -c -; \
  mkdir -p /usr/src/python; \
  tar --extract --directory /usr/src/python --strip-components=1 --file python.tar.xz; \
  rm python.tar.xz; \
  \
  cd /usr/src/python; \
  gnuArch="$(dpkg-architecture --query DEB_BUILD_GNU_TYPE)"; \
  ./configure \
    --build="$gnuArch" \
    --enable-loadable-sqlite-extensions \
    --enable-optimizations \
    --enable-option-checking=fatal \
    --enable-shared \
    $(test "${gnuArch%%-*}" != 'riscv64' && echo '--with-lto') \
    --with-ensurepip \
  ; \
  nproc="$(nproc)"; \
  EXTRA_CFLAGS="$(dpkg-buildflags --get CFLAGS)"; \
  LDFLAGS="$(dpkg-buildflags --get LDFLAGS)"; \
  LDFLAGS="${LDFLAGS:-} -Wl,--strip-all"; \
  arch="$(dpkg --print-architecture)"; arch="${arch##*-}"; \
# https://docs.python.org/3.12/howto/perf_profiling.html
# https://github.com/docker-library/python/pull/1000#issuecomment-2597021615
  case "$arch" in \
    amd64|arm64) \
      # only add "-mno-omit-leaf" on arches that support it
      # https://gcc.gnu.org/onlinedocs/gcc-14.2.0/gcc/x86-Options.html#index-momit-leaf-frame-pointer-2
      # https://gcc.gnu.org/onlinedocs/gcc-14.2.0/gcc/AArch64-Options.html#index-momit-leaf-frame-pointer
      EXTRA_CFLAGS="${EXTRA_CFLAGS:-} -fno-omit-frame-pointer -mno-omit-leaf-frame-pointer"; \
      ;; \
    i386) \
      # don't enable frame-pointers on 32bit x86 due to performance drop.
      ;; \
    *) \
      # other arches don't support "-mno-omit-leaf"
      EXTRA_CFLAGS="${EXTRA_CFLAGS:-} -fno-omit-frame-pointer"; \
      ;; \
  esac; \
  make -j "$nproc" \
    "EXTRA_CFLAGS=${EXTRA_CFLAGS:-}" \
    "LDFLAGS=${LDFLAGS:-}" \
  ; \
# https://github.com/docker-library/python/issues/784
# prevent accidental usage of a system installed libpython of the same version
  rm python; \
  make -j "$nproc" \
    "EXTRA_CFLAGS=${EXTRA_CFLAGS:-}" \
    "LDFLAGS=${LDFLAGS:-} -Wl,-rpath='\$\$ORIGIN/../lib'" \
    python \
  ; \
  make install; \
  ldconfig; \
  \
  apt-mark auto '.*' > /dev/null; \
  apt-mark manual $savedAptMark; \
  find /usr/local -type f -executable -not \( -name '*tkinter*' \) -exec ldd '{}' ';' \
    | awk '/=>/ { so = $(NF-1); if (index(so, "/usr/local/") == 1) { next }; gsub("^/(usr/)?", "", so); printf "*%s\n", so }' \
    | sort -u \
    | xargs -rt dpkg-query --search \
# https://manpages.debian.org/bookworm/dpkg/dpkg-query.1.en.html#S (we ignore diversions and it'll be really unusual for more than one package to provide any given .so file)
    | awk 'sub(":$", "", $1) { print $1 }' \
    | sort -u \
    | xargs -r apt-mark manual \
  ; \
  apt-get purge -y --auto-remove -o APT::AutoRemove::RecommendsImportant=false; \
  apt-get dist-clean; \
  \
  export PYTHONDONTWRITEBYTECODE=1; \
  python3 --version; \
  pip3 --version

# make some useful symlinks that are expected to exist ("/usr/local/bin/python" and friends)
RUN set -eux; \
  for src in idle3 pip3 pydoc3 python3 python3-config; do \
    dst="$(echo "$src" | tr -d 3)"; \
    [ -s "/usr/local/bin/$src" ]; \
    [ ! -e "/usr/local/bin/$dst" ]; \
    ln -svT "$src" "/usr/local/bin/$dst"; \
  done
# End Python 3.15.2 install

# Add gcloud to base container
# Add public key for gcloud
# https://randomadult.com/install-google-cloud-cli-on-debian-12/
COPY ./requirements.txt /requirements.txt
RUN apt-get update && \
    apt-get install -y apt-utils && \
    apt-get install -y curl apt-transport-https ca-certificates gnupg && \
    curl -fsSL https://packages.cloud.google.com/apt/doc/apt-key.gpg | \
      gpg --dearmor -o /usr/share/keyrings/cloud.google.gpg && \
    echo "deb [signed-by=/usr/share/keyrings/cloud.google.gpg] https://packages.cloud.google.com/apt cloud-sdk main" | \
      tee -a /etc/apt/sources.list.d/google-cloud-sdk.list && \
    apt-get update -y && apt-get install -y google-cloud-cli && \
    # Mark this package from upgrades later - since we remove vulnerable
    # binaries below we do not want them reinstalled in an upgrade.
    apt-mark hold google-cloud-cli && \
    groupadd -r NonRootUserGroup && useradd -r -m -g NonRootUserGroup NonRootUser && \
    runuser -l NonRootUser -c "gcloud config set disable_file_logging true" && \
    # Patch gcloud packaged python 3.11.8 distribution
    cd /usr/lib/google-cloud-sdk/platform/bundledpythonunix && \
    ./bin/pip3 install --upgrade -r /requirements.txt --require-hashes && \
    rm /requirements.txt

# Remove some of the above installed packages to reduce vulnerabilities.
RUN apt-get purge -y curl apt-utils && apt-get -y autoremove && \
  apt-get dist-clean && \
# Pip reports (albeit disputed) https://nvd.nist.gov/vuln/detail/CVE-2018-20225
# Remove these from google-cloud-sdk - Pip is installed above for general use.
  rm -rf /usr/lib/google-cloud-sdk/platform/bundledpythonunix/lib/python3.*/ensurepip \
  /usr/lib/google-cloud-sdk/platform/bundledpythonunix/lib/python3.*/site-packages/pip-*.egg \
  /usr/lib/google-cloud-sdk/platform/bundledpythonunix/bin/pip \
  /usr/lib/google-cloud-sdk/bin/gcloud-crc32c \
  /usr/lib/google-cloud-sdk/bin/anthoscli

# Remove test key material included by 3rd-party libraries
RUN find /usr/lib/google-cloud-sdk/platform/gsutil/third_party \
         /usr/local/lib/python3.15/test/certdata \
         /usr/src/python/Lib/test/certdata \
         -type f \( -name "*.pem" -o -name "*.key" \) -delete

ENV CLOUDSDK_CONFIG=/home/NonRootUser/.config/gcloud

USER NonRootUser