#!/usr/bin/env python3
"""
Wait-for-charging action server.

This node does not talk to FMS directly.
It simply subscribes to sensor_msgs/BatteryState and keeps the action running
until battery percentage reaches the configured target.
"""

from __future__ import annotations

import math
import threading
import time
from typing import Optional, Tuple

import rclpy
from rclpy.action import ActionServer, CancelResponse, GoalResponse
from rclpy.callback_groups import ReentrantCallbackGroup
from rclpy.executors import MultiThreadedExecutor
from rclpy.node import Node
from sensor_msgs.msg import BatteryState

from navigation_interfaces.action import WaitForCharging


def _normalize_action_name(value: str, default_name: str) -> str:
    text = str(value).strip()
    if not text:
        return default_name
    return text if text.startswith('/') else f'/{text}'


def _safe_float(value, default_value: float) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default_value


class WaitForChargingActionServer(Node):
    def __init__(self) -> None:
        super().__init__('wait_for_charging_action_server')

        self.declare_parameter('action_name', '/wait_for_charging')
        self.declare_parameter('battery_topic', 'battery_state')
        self.declare_parameter('target_percent', 50.0)
        self.declare_parameter('feedback_interval', 0.5)
        self.declare_parameter('battery_stale_sec', 10.0)
        self.declare_parameter('max_wait_sec', -1.0)

        self.action_name = _normalize_action_name(
            self.get_parameter('action_name').value,
            '/wait_for_charging',
        )
        self.battery_topic = str(self.get_parameter('battery_topic').value).strip() or 'battery_state'
        self.target_percent = max(0.0, min(100.0, _safe_float(self.get_parameter('target_percent').value, 50.0)))
        self.feedback_interval = max(0.1, _safe_float(self.get_parameter('feedback_interval').value, 0.5))
        self.battery_stale_sec = max(0.5, _safe_float(self.get_parameter('battery_stale_sec').value, 10.0))
        self.max_wait_sec = _safe_float(self.get_parameter('max_wait_sec').value, -1.0)

        self._battery_lock = threading.Lock()
        self._battery_event = threading.Event()
        self._latest_percent: Optional[float] = None
        self._latest_stamp: float = 0.0
        self._latest_status: int = BatteryState.POWER_SUPPLY_STATUS_UNKNOWN

        self._battery_sub = self.create_subscription(
            BatteryState,
            self.battery_topic,
            self._on_battery,
            10,
        )

        self._action_server = ActionServer(
            self,
            WaitForCharging,
            self.action_name,
            execute_callback=self.execute_callback,
            goal_callback=self.goal_callback,
            cancel_callback=self.cancel_callback,
            callback_group=ReentrantCallbackGroup(),
        )

        self.get_logger().info(
            'WaitForCharging Action Server started. '
            f'Action={self.action_name}, battery_topic={self.battery_topic}, '
            f'target_percent={self.target_percent:.1f}, '
            f'feedback_interval={self.feedback_interval:.1f}s, '
            f'battery_stale_sec={self.battery_stale_sec:.1f}s, '
            f'max_wait_sec={self.max_wait_sec:.1f}'
        )

    def _on_battery(self, msg: BatteryState) -> None:
        percent = None
        if math.isfinite(msg.percentage):
            percent = float(msg.percentage)
            if 0.0 <= percent <= 1.0:
                percent *= 100.0
            percent = max(0.0, min(100.0, percent))

        if percent is None:
            return

        with self._battery_lock:
            self._latest_percent = percent
            self._latest_stamp = time.time()
            self._latest_status = int(msg.power_supply_status)
        self._battery_event.set()

    def _get_latest_battery(self) -> Tuple[Optional[float], float, int]:
        with self._battery_lock:
            return self._latest_percent, self._latest_stamp, self._latest_status

    def goal_callback(self, goal_request) -> GoalResponse:
        self.get_logger().info(
            f'Received wait_for_charging goal. note="{goal_request.note}", '
            f'target_percent={self.target_percent:.1f}'
        )
        return GoalResponse.ACCEPT

    def cancel_callback(self, goal_handle) -> CancelResponse:
        self.get_logger().info('Received wait_for_charging cancel request')
        return CancelResponse.ACCEPT

    def execute_callback(self, goal_handle):
        result = WaitForCharging.Result()
        feedback = WaitForCharging.Feedback()

        started_at = time.time()
        start_percent: Optional[float] = None
        self._battery_event.clear()

        while rclpy.ok():
            if goal_handle.is_cancel_requested:
                percent, _, _ = self._get_latest_battery()
                result.success = False
                result.final_battery_percent = float(percent or 0.0)
                result.message = 'wait_for_charging cancelled'
                goal_handle.canceled()
                return result

            percent, stamp, power_status = self._get_latest_battery()
            now = time.time()
            age = now - stamp if stamp > 0.0 else float('inf')
            is_fresh = percent is not None and age <= self.battery_stale_sec

            if self.max_wait_sec > 0.0 and (now - started_at) > self.max_wait_sec:
                result.success = False
                result.final_battery_percent = float(percent or 0.0)
                result.message = (
                    f'wait_for_charging timeout after {self.max_wait_sec:.1f}s '
                    f'(latest_battery={percent if percent is not None else "unknown"})'
                )
                goal_handle.abort()
                return result

            if is_fresh and start_percent is None and percent is not None:
                start_percent = percent

            if is_fresh and percent is not None and percent >= self.target_percent:
                feedback.status = f'Charging target reached ({percent:.1f}% >= {self.target_percent:.1f}%)'
                feedback.progress = 1.0
                feedback.battery_percent = percent
                goal_handle.publish_feedback(feedback)

                result.success = True
                result.final_battery_percent = percent
                result.message = f'Battery reached target percent {self.target_percent:.1f}%'
                goal_handle.succeed()
                return result

            if is_fresh and percent is not None:
                denom = max(self.target_percent - (start_percent if start_percent is not None else percent), 1e-6)
                progress = max(0.0, min(0.99, (percent - (start_percent if start_percent is not None else percent)) / denom))
                status_parts = [f'Charging... {percent:.1f}% / {self.target_percent:.1f}%']
                if power_status == BatteryState.POWER_SUPPLY_STATUS_CHARGING:
                    status_parts.append('(charging)')
                elif power_status == BatteryState.POWER_SUPPLY_STATUS_DISCHARGING:
                    status_parts.append('(not charging)')
                feedback.status = ' '.join(status_parts)
                feedback.progress = progress
                feedback.battery_percent = percent
            else:
                feedback.status = (
                    f'Waiting for fresh battery_state on "{self.battery_topic}" '
                    f'(stale>{self.battery_stale_sec:.1f}s)'
                )
                feedback.progress = 0.0
                feedback.battery_percent = float(percent or 0.0)

            goal_handle.publish_feedback(feedback)
            self._battery_event.wait(timeout=self.feedback_interval)
            self._battery_event.clear()

        result.success = False
        result.final_battery_percent = 0.0
        result.message = 'wait_for_charging stopped because ROS is shutting down'
        goal_handle.abort()
        return result


def main(args=None):
    rclpy.init(args=args)
    node = WaitForChargingActionServer()

    executor = MultiThreadedExecutor()
    executor.add_node(node)

    try:
        executor.spin()
    except KeyboardInterrupt:
        pass
    finally:
        node.destroy_node()
        rclpy.shutdown()


if __name__ == '__main__':
    main()
