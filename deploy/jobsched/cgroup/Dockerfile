FROM ubuntu:22.04
ARG DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends python3 util-linux && rm -rf /var/lib/apt/lists/*
COPY recall-supervise-start recall-supervise-loop /opt/recall/bin/
COPY fake-recall /opt/recall/bin/recall
COPY recall-supervise.desktop run-cgroup.py source.txt /opt/cgroup/
RUN chmod 0755 /opt/recall/bin/* /opt/cgroup/run-cgroup.py
CMD ["/usr/bin/python3", "-u", "/opt/cgroup/run-cgroup.py"]
