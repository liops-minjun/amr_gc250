#!/usr/bin/env python3
"""
Publish raw worker payload from Concert as a single ROS topic.

Other nodes (battery/location publishers, action servers, planning telemetry bridge)
should subscribe this topic instead of calling req_get_worker independently.
"""

from __future__ import annotations

import json
import time
from typing import Any, Dict, Optional

import rclpy
from rclpy.node import Node
from std_msgs.msg import String

from .fms_client import FMSClient


def _as_text(value: Any) -> str:
    if value is None:
        return ''
    if isinstance(value, str):
        return value.strip()
    return str(value).strip()


class WorkerStatePublisher(Node):
    def __init__(self):
        super().__init__('worker_state_publisher')

        self.declare_parameter('concert_ip', '127.0.0.1')
        self.declare_parameter('concert_port', 20002)
        self.declare_parameter('login_id', '')
        self.declare_parameter('api_key', '')
        self.declare_parameter('worker_name', '')
        self.declare_parameter('topic_name', 'worker_state')
        self.declare_parameter('poll_interval', 0.7)

        self.concert_ip = _as_text(self.get_parameter('concert_ip').value)
        self.concert_port = int(self.get_parameter('concert_port').value)
        self.login_id = _as_text(self.get_parameter('login_id').value)
        self.api_key = _as_text(self.get_parameter('api_key').value)
        configured_worker = _as_text(self.get_parameter('worker_name').value)
        self.worker_name = configured_worker if configured_worker else self.login_id
        self.topic_name = _as_text(self.get_parameter('topic_name').value) or 'worker_state'
        self.poll_interval = float(self.get_parameter('poll_interval').value)
        if self.poll_interval <= 0.0:
            self.poll_interval = 0.7

        self.publisher_ = self.create_publisher(String, self.topic_name, 10)
        self.timer_ = self.create_timer(self.poll_interval, self._on_timer)

        self._last_status = ''
        self._last_status_p = ''
        self._warn_count = 0

        self.get_logger().info(
            f'WorkerStatePublisher started: topic={self.topic_name}, '
            f'worker={self.worker_name or "-"}, poll_interval={self.poll_interval:.2f}s'
        )

    def _new_client(self) -> FMSClient:
        return FMSClient(
            robot_ip=self.concert_ip,
            robot_port=self.concert_port,
            concert_ip=self.concert_ip,
            concert_port=self.concert_port,
            login_id=self.login_id,
            api_key=self.api_key,
        )

    def _fetch_worker_payload(self) -> Optional[Dict[str, Any]]:
        if not self.api_key:
            self.get_logger().error('api_key is empty; cannot query Concert worker info')
            return None
        if not self.worker_name:
            self.get_logger().error('worker_name/login_id is empty; cannot query worker info')
            return None

        client = self._new_client()
        return client.get_worker_info_sync(self.worker_name)

    def _publish_payload(self, payload: Dict[str, Any]) -> None:
        msg = String()
        msg.data = json.dumps(
            {
                'worker_name': self.worker_name,
                'login_id': self.login_id,
                'timestamp': time.time(),
                'payload': payload,
            },
            ensure_ascii=False,
        )
        self.publisher_.publish(msg)

    def _on_timer(self) -> None:
        payload = self._fetch_worker_payload()
        if not payload:
            self._warn_count += 1
            if self._warn_count % 5 == 1:
                self.get_logger().warn('Failed to fetch worker payload from Concert')
            return

        self._warn_count = 0
        self._publish_payload(payload)

        status = _as_text(payload.get('status'))
        status_p = _as_text(payload.get('status_p'))
        if status != self._last_status or status_p != self._last_status_p:
            self.get_logger().info(
                f'Published worker_state: status={status or "-"}, status_p={status_p or "-"}'
            )
            self._last_status = status
            self._last_status_p = status_p


def main(args=None):
    rclpy.init(args=args)
    node = WorkerStatePublisher()
    try:
        rclpy.spin(node)
    except KeyboardInterrupt:
        pass
    finally:
        node.destroy_node()
        rclpy.shutdown()


if __name__ == '__main__':
    main()
