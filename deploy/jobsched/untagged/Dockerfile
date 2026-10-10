# Runs recall's untagged test suite and `make fmt-check` in a container.
#
# Build context: the root of a self-contained recall checkout (a clone with
# its own .git and full history; the REQ-0 host-neutrality test scans every
# tracked file and commit message). Build with
#   docker build -f deploy/jobsched/untagged/Dockerfile <checkout>
# The build needs the network (base image, `go mod download`); the run does
# not: the untagged suite is hermetic and the module cache is in the image.
# The last line of the run's output is the verdict (see run-suite.sh).
FROM golang:1.26-bookworm

# Tests check file modes, so they must not run as root. /src is created
# here, owned by tester: WORKDIR would create it owned by root, and git then
# refuses the checkout as "dubious ownership". Git's safe.directory is no
# fix, because the host-neutrality test runs git with global and system
# config ignored.
RUN useradd --create-home --uid 1000 tester \
 && mkdir /src \
 && chown tester:tester /src

USER tester
ENV HOME=/home/tester \
    GOPATH=/home/tester/go \
    GOCACHE=/home/tester/.cache/go-build \
    GOTOOLCHAIN=local

WORKDIR /src
COPY --chown=tester:tester go.mod go.sum /src/
RUN go mod download

COPY --chown=tester:tester . /src
# Warm the build cache so the run spends its time on tests.
RUN go build ./...

# From here on the module cache is all there is.
ENV GOPROXY=off \
    GOFLAGS=-mod=readonly

CMD ["bash", "/src/deploy/jobsched/untagged/run-suite.sh"]
