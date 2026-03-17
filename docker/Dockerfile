FROM ros:humble

ENV DEBIAN_FRONTEND=noninteractive \
    ROS_DISTRO=humble \
    ROS_WS=/ros2_ws

SHELL ["/bin/bash", "-lc"]

RUN set -eux; \
    find /etc/apt -name "*.list" -type f -exec sed -i 's/^[[:space:]]*deb-src/# deb-src/g' {} + || true; \
    rm -rf /var/lib/apt/lists/*; \
    ok=0; \
    for i in 1 2 3 4 5; do \
      if apt-get -o Acquire::Retries=3 update; then ok=1; break; fi; \
      echo "apt-get update failed (attempt ${i}), retrying..."; \
      rm -rf /var/lib/apt/lists/*; \
      sleep 5; \
    done; \
    test "$ok" -eq 1; \
    apt-get install -y --no-install-recommends \
      python3-colcon-common-extensions \
      python3-vcstool \
      python3-rosdep \
      python3-pip \
      ros-humble-rosidl-default-generators \
      ros-humble-rosidl-default-runtime; \
    rm -rf /var/lib/apt/lists/*

RUN python3 -m pip install --no-cache-dir \
    websockets \
    websocket-client

WORKDIR ${ROS_WS}
RUN mkdir -p src

# Build context is expected at workspace root (e.g. ~/ros2_ws)
# Source paths are configurable from docker-compose build args.
ARG AMR_GC250_SRC_REL=src/amr_gc250
ARG INTERFACES_SRC_REL=src/navigation_interfaces
ARG TEST_ACTIONS_SRC_REL=src/test_actions

COPY ${INTERFACES_SRC_REL} ${ROS_WS}/src/navigation_interfaces
COPY ${AMR_GC250_SRC_REL} ${ROS_WS}/src/amr_gc250
COPY ${TEST_ACTIONS_SRC_REL} ${ROS_WS}/src/test_actions

RUN source /opt/ros/${ROS_DISTRO}/setup.bash \
    && colcon build --packages-select navigation_interfaces amr_gc250 test_actions --symlink-install

COPY ${AMR_GC250_SRC_REL}/docker/entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

ENTRYPOINT ["/entrypoint.sh"]
CMD ["bash"]
