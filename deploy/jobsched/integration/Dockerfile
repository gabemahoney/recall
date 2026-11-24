# recall's integration gate: `go test -tags integration ./...` against an
# in-container scratch llama-server, with runtime networking off.
#
# Build context: the root of a self-contained recall clone (full history,
# no remote; make-context.sh creates it). Build with
#   docker build -f deploy/jobsched/integration/Dockerfile <checkout>
# The build needs the network (base image, llama.cpp release, model,
# `go mod download`); the run
# does not: the llama-server listens on the container's loopback.
#
# Pins (change them together with the README's chunker build):
# - llama.cpp's prebuilt CPU llama-server, release b11026 (commit
#   b49650adb31f2e49a0d76113aeb1792134fd8413), the build recall's README
#   installs for the chunker, verified by the release asset's SHA-256.
# - Qwen2.5-0.5B-Instruct Q4_K_M GGUF at Hugging Face revision
#   9217f5db79a29953eb74d5343926648285ec7e67, verified by its LFS SHA-256.
FROM golang:1.26-bookworm

ARG LLAMA_TAG=b11026
ARG LLAMA_SHA256=219cf1c726bae1da4289b96a6378314d5485c6bc74c43891a4203e30906afb06
ARG MODEL_REPO=Qwen/Qwen2.5-0.5B-Instruct-GGUF
ARG MODEL_REV=9217f5db79a29953eb74d5343926648285ec7e67
ARG MODEL_FILE=qwen2.5-0.5b-instruct-q4_k_m.gguf
ARG MODEL_SHA256=74a4da8c9fdbcd15bd1f6d01d621410d31c6fc00986f5eb687824e7b93d7a9db

RUN apt-get update \
 && apt-get install -y --no-install-recommends libgomp1 libcurl4 ca-certificates curl \
 && rm -rf /var/lib/apt/lists/*

RUN mkdir -p /opt/llama /opt/model \
 && curl -fsSL --retry 3 -o /tmp/llama.tar.gz \
      "https://github.com/ggml-org/llama.cpp/releases/download/${LLAMA_TAG}/llama-${LLAMA_TAG}-bin-ubuntu-x64.tar.gz" \
 && echo "${LLAMA_SHA256}  /tmp/llama.tar.gz" | sha256sum -c - \
 && tar -xzf /tmp/llama.tar.gz -C /opt/llama \
 && rm /tmp/llama.tar.gz \
 && ln -s "/opt/llama/llama-${LLAMA_TAG}/llama-server" /opt/llama/llama-server \
 && /opt/llama/llama-server --version

RUN curl -fsSL --retry 3 -o "/opt/model/${MODEL_FILE}" \
      "https://huggingface.co/${MODEL_REPO}/resolve/${MODEL_REV}/${MODEL_FILE}" \
 && echo "${MODEL_SHA256}  /opt/model/${MODEL_FILE}" | sha256sum -c - \
 && ln -s "/opt/model/${MODEL_FILE}" /opt/model/model.gguf

# Tests check file modes, so they must not run as root (see recall's
# deploy/jobsched/untagged/Dockerfile for why /src is made here).
RUN useradd --create-home --uid 1000 tester \
 && mkdir /src /opt/gate \
 && chown tester:tester /src

USER tester
ENV HOME=/home/tester \
    GOPATH=/home/tester/go \
    GOCACHE=/home/tester/.cache/go-build \
    GOTOOLCHAIN=local

WORKDIR /src
COPY --chown=tester:tester go.mod go.sum /src/
COPY deploy/jobsched/go-mod-download.sh /usr/local/bin/go-mod-download.sh
RUN sh /usr/local/bin/go-mod-download.sh

COPY deploy/jobsched/integration/run-integration.sh /opt/gate/run-integration.sh
COPY --chown=tester:tester . /src
# Warm the build cache, integration-tagged files included.
RUN test -w /tmp \
 && go build -o /home/tester/testoutput ./deploy/jobsched/testoutput \
 && go build ./... && go build -tags integration ./...

ENV GOPROXY=off \
    GOFLAGS=-mod=readonly

CMD ["bash", "/opt/gate/run-integration.sh"]
