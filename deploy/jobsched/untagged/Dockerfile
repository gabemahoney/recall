# Runs recall's untagged test suite and `make fmt-check` in a container.
#
# Build context: the root of a self-contained recall checkout (a clone with
# its own .git and full history; the host-neutrality test scans every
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
COPY deploy/jobsched/go-mod-download.sh /usr/local/bin/go-mod-download.sh
RUN sh /usr/local/bin/go-mod-download.sh

COPY --chown=tester:tester . /src
# Warm the build cache so the run spends its time on tests.
RUN test -w /tmp \
 && go build -o /home/tester/testoutput ./deploy/jobsched/testoutput \
 && go build ./...

# From here on the module cache is all there is.
ENV GOPROXY=off \
    GOFLAGS=-mod=readonly

CMD ["bash", "/src/deploy/jobsched/untagged/run-suite.sh"]
