FROM ros:humble-ros-base

ENV DEBIAN_FRONTEND=noninteractive \
    ROS_DISTRO=humble \
    ROS_WS=/ros2_ws

SHELL ["/bin/bash", "-lc"]

RUN apt-get update && apt-get install -y --no-install-recommends \
    python3-colcon-common-extensions \
    python3-vcstool \
    python3-rosdep \
    python3-pip \
    ros-humble-rosidl-default-generators \
    ros-humble-rosidl-default-runtime \
    && rm -rf /var/lib/apt/lists/*

RUN python3 -m pip install --no-cache-dir \
    websockets \
    websocket-client

WORKDIR ${ROS_WS}
RUN mkdir -p src

# Build context is expected at workspace root (e.g. ~/ros2_ws)
COPY src/navigation_interfaces ${ROS_WS}/src/navigation_interfaces
COPY src/amr_gc250 ${ROS_WS}/src/amr_gc250

RUN source /opt/ros/${ROS_DISTRO}/setup.bash \
    && colcon build --packages-select navigation_interfaces amr_gc250 --symlink-install

COPY src/amr_gc250/docker/entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

ENTRYPOINT ["/entrypoint.sh"]
CMD ["bash"]
