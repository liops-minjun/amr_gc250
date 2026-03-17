#!/usr/bin/env python3
"""
Publish battery_state topic from Concert worker status.

This node periodically calls Concert API (via FMSClient module),
extracts battery percentage, and publishes sensor_msgs/BatteryState.
"""

from __future__ import annotations

import json
import re
import threading
from typing import Any, Dict, Iterable, Optional

import rclpy
from rclpy.node import Node
from sensor_msgs.msg import BatteryState
from std_msgs.msg import String

from .fms_client import FMSClient


def _as_text(value: Any) -> str:
    if value is None:
        return ''
    if isinstance(value, str):
        return value.strip()
    return str(value).strip()


def _as_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    if isinstance(value, str):
        return value.strip().lower() in {'1', 'true', 'yes', 'y', 'on'}
    return bool(value)


def _normalize_key(value: Any) -> str:
    text = _as_text(value).lower()
    return ''.join(ch for ch in text if ch.isalnum() or ch == '_')


def _to_float(value: Any) -> Optional[float]:
    if value is None:
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        text = value.strip().replace('%', '')
        if text == '':
            return None
        try:
            return float(text)
        except ValueError:
            return None
    return None


def _to_percent(value: Any) -> Optional[float]:
    number = _to_float(value)
    if number is None:
        return None

    # ratio -> percent
    if 0.0 <= number <= 1.0:
        number *= 100.0

    if number < 0.0:
        return None

    return max(0.0, min(100.0, number))


def _iter_nested_values(payload: Any) -> Iterable[tuple[str, Any]]:
    """Yield (normalized_key, value) for every nested dict key."""
    if isinstance(payload, dict):
        for key, value in payload.items():
            yield _normalize_key(key), value
            yield from _iter_nested_values(value)
    elif isinstance(payload, list):
        for item in payload:
            yield from _iter_nested_values(item)


class BatteryStatePublisher(Node):
    def __init__(self):
        super().__init__('battery_state_publisher')

        self.declare_parameter('concert_ip', '127.0.0.1')
        self.declare_parameter('concert_port', 20002)
        self.declare_parameter('login_id', '')
        self.declare_parameter('api_key', '')
        self.declare_parameter('worker_name', '')
        self.declare_parameter('topic_name', 'battery_state')
        self.declare_parameter('poll_interval', 2.0)
        self.declare_parameter('worker_state_topic', 'worker_state')
        self.declare_parameter('worker_state_max_age_sec', 5.0)
        self.declare_parameter('allow_api_fallback', False)

        self.concert_ip = _as_text(self.get_parameter('concert_ip').value)
        self.concert_port = int(self.get_parameter('concert_port').value)
        self.login_id = _as_text(self.get_parameter('login_id').value)
        self.api_key = _as_text(self.get_parameter('api_key').value)
        configured_worker = _as_text(self.get_parameter('worker_name').value)
        self.worker_name = configured_worker if configured_worker else self.login_id
        self.topic_name = _as_text(self.get_parameter('topic_name').value) or 'battery_state'
        self.poll_interval = float(self.get_parameter('poll_interval').value)
        if self.poll_interval <= 0.0:
            self.poll_interval = 2.0
        self.worker_state_topic = _as_text(self.get_parameter('worker_state_topic').value) or 'worker_state'
        self.worker_state_max_age_sec = float(self.get_parameter('worker_state_max_age_sec').value)
        if self.worker_state_max_age_sec <= 0.0:
            self.worker_state_max_age_sec = 5.0
        self.allow_api_fallback = _as_bool(self.get_parameter('allow_api_fallback').value)

        self.publisher_ = self.create_publisher(BatteryState, self.topic_name, 10)
        self.timer_ = self.create_timer(self.poll_interval, self._on_timer)
        self._worker_state_sub = self.create_subscription(
            String,
            self.worker_state_topic,
            self._on_worker_state,
            10,
        )
        self._payload_lock = threading.Lock()
        self._latest_payload: Optional[Dict[str, Any]] = None
        self._latest_payload_stamp: float = 0.0

        self._last_percent: Optional[float] = None
        self._last_now_charging: Optional[bool] = None
        self._warn_count = 0

        self.get_logger().info(
            f'BatteryStatePublisher started: topic={self.topic_name}, '
            f'worker={self.worker_name or "-"}, poll_interval={self.poll_interval:.1f}s, '
            f'worker_state_topic={self.worker_state_topic}, '
            f'worker_state_max_age_sec={self.worker_state_max_age_sec}, '
            f'allow_api_fallback={self.allow_api_fallback}'
        )

    def _on_worker_state(self, msg: String) -> None:
        try:
            data = json.loads(msg.data)
        except Exception:
            return
        if not isinstance(data, dict):
            return
        payload = data.get('payload')
        if not isinstance(payload, dict):
            return

        worker_name = _as_text(data.get('worker_name'))
        login_id = _as_text(data.get('login_id'))
        expected_names = {_as_text(self.worker_name), _as_text(self.login_id)}
        if worker_name and expected_names and worker_name not in expected_names:
            return
        if login_id and expected_names and login_id not in expected_names:
            return

        with self._payload_lock:
            self._latest_payload = payload
            self._latest_payload_stamp = self.get_clock().now().nanoseconds / 1e9

    def _get_cached_worker_payload(self, max_age_sec: Optional[float] = None) -> Optional[Dict[str, Any]]:
        with self._payload_lock:
            if not isinstance(self._latest_payload, dict):
                return None
            if max_age_sec is not None:
                now = self.get_clock().now().nanoseconds / 1e9
                age = now - self._latest_payload_stamp
                if age > max_age_sec:
                    return None
            return dict(self._latest_payload)

    @staticmethod
    def _extract_percent_from_worker_payload(payload: Dict[str, Any]) -> Optional[float]:
        # Fast path: known nested battery dict-like structure
        direct_candidates = (
            payload.get('battery'),
            payload.get('battery_percent'),
            payload.get('battery_percentage'),
            payload.get('soc'),
            (payload.get('type_specific') or {}).get('battery') if isinstance(payload.get('type_specific'), dict) else None,
        )
        for candidate in direct_candidates:
            if isinstance(candidate, dict):
                for key in ('percent', 'percentage', 'soc', 'value', 'remain', 'remaining'):
                    # Yujin worker payload path:
                    # type_specific.battery.battery_level
                    # type_specific.battery.level
                    # type_specific.battery.percent
                    # ...
                    if key in candidate:
                        percent = _to_percent(candidate.get(key))
                        if percent is not None:
                            return percent
                for key in ('battery_level', 'level'):
                    if key in candidate:
                        percent = _to_percent(candidate.get(key))
                        if percent is not None:
                            return percent
            else:
                percent = _to_percent(candidate)
                if percent is not None:
                    return percent

        # Generic deep search by key names
        battery_like_keys = {
            'battery',
            'batterylevel',
            'batterypercent',
            'batterypercentage',
            'remainbattery',
            'remainingbattery',
            'soc',
            'stateofcharge',
        }

        for normalized_key, value in _iter_nested_values(payload):
            if normalized_key in battery_like_keys:
                if isinstance(value, dict):
                    for sub_key in ('percent', 'percentage', 'soc', 'value', 'remain', 'remaining', 'battery_level', 'level'):
                        percent = _to_percent(value.get(sub_key))
                        if percent is not None:
                            return percent
                else:
                    percent = _to_percent(value)
                    if percent is not None:
                        return percent

        # Last fallback: scan strings that look like "xx%"
        for _, value in _iter_nested_values(payload):
            if not isinstance(value, str):
                continue
            match = re.search(r'([0-9]+(?:\.[0-9]+)?)\s*%', value)
            if match:
                percent = _to_percent(match.group(1))
                if percent is not None:
                    return percent

        return None

    @staticmethod
    def _extract_now_charging(payload: Dict[str, Any]) -> Optional[bool]:
        for normalized_key, value in _iter_nested_values(payload):
            if normalized_key in {'now_charging', 'ischarging', 'charging'}:
                if isinstance(value, bool):
                    return value
                if isinstance(value, (int, float)):
                    return value != 0
                if isinstance(value, str):
                    text = value.strip().lower()
                    if text in {'true', '1', 'yes', 'y', 'on'}:
                        return True
                    if text in {'false', '0', 'no', 'n', 'off'}:
                        return False
        return None

    def _fetch_worker_payload(self) -> Optional[Dict[str, Any]]:
        if not self.api_key:
            self.get_logger().error('api_key is empty; cannot query Concert worker info')
            return None
        if not self.worker_name:
            self.get_logger().error('worker_name/login_id is empty; cannot query worker info')
            return None

        client = FMSClient(
            robot_ip=self.concert_ip,
            robot_port=self.concert_port,
            concert_ip=self.concert_ip,
            concert_port=self.concert_port,
            login_id=self.login_id,
            api_key=self.api_key,
        )
        return client.get_worker_info_sync(self.worker_name)

    def _publish_battery(self, percent: float, now_charging: Optional[bool]) -> None:
        msg = BatteryState()
        msg.header.stamp = self.get_clock().now().to_msg()
        msg.percentage = max(0.0, min(1.0, percent / 100.0))
        if now_charging is True:
            msg.power_supply_status = BatteryState.POWER_SUPPLY_STATUS_CHARGING
        elif now_charging is False:
            msg.power_supply_status = BatteryState.POWER_SUPPLY_STATUS_DISCHARGING
        else:
            msg.power_supply_status = BatteryState.POWER_SUPPLY_STATUS_UNKNOWN
        msg.power_supply_health = BatteryState.POWER_SUPPLY_HEALTH_UNKNOWN
        msg.power_supply_technology = BatteryState.POWER_SUPPLY_TECHNOLOGY_UNKNOWN
        self.publisher_.publish(msg)

    def _on_timer(self) -> None:
        payload = self._get_cached_worker_payload(max_age_sec=self.worker_state_max_age_sec)
        if payload is None and self.allow_api_fallback:
            payload = self._fetch_worker_payload()
        if not payload:
            self._warn_count += 1
            if self._warn_count % 5 == 1:
                self.get_logger().warn(
                    f'No worker payload from topic "{self.worker_state_topic}" '
                    '(and API fallback disabled or failed)'
                )
            return

        percent = self._extract_percent_from_worker_payload(payload)
        if percent is None:
            self._warn_count += 1
            if self._warn_count % 5 == 1:
                self.get_logger().warn('Battery percent not found in worker payload')
            return

        now_charging = self._extract_now_charging(payload)
        self._warn_count = 0
        self._publish_battery(percent, now_charging)

        if (
            self._last_percent is None
            or abs(self._last_percent - percent) >= 1.0
            or self._last_now_charging != now_charging
        ):
            self.get_logger().info(
                f'Published battery_state: {percent:.1f}% '
                f'(charging={now_charging if now_charging is not None else "unknown"})'
            )
            self._last_percent = percent
            self._last_now_charging = now_charging


def main(args=None):
    rclpy.init(args=args)
    node = BatteryStatePublisher()
    try:
        rclpy.spin(node)
    except KeyboardInterrupt:
        pass
    finally:
        node.destroy_node()
        rclpy.shutdown()


if __name__ == '__main__':
    main()
