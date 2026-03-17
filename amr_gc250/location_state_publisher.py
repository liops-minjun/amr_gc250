#!/usr/bin/env python3
"""
Publish discrete agent location (marker/resource name) for planning_state telemetry.

Priority:
1) Use direct location name from worker payload (if available)
2) Fallback: infer nearest marker/location from worker pose + Concert resources
"""

from __future__ import annotations

import json
import math
import re
import threading
import time
from typing import Any, Dict, Iterable, List, Optional, Tuple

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
        text = value.strip()
        if text == '':
            return None
        try:
            return float(text)
        except ValueError:
            return None
    return None


def _iter_nested_values(payload: Any) -> Iterable[tuple[str, Any]]:
    if isinstance(payload, dict):
        for key, value in payload.items():
            yield _normalize_key(key), value
            yield from _iter_nested_values(value)
    elif isinstance(payload, list):
        for item in payload:
            yield from _iter_nested_values(item)


class LocationStatePublisher(Node):
    def __init__(self):
        super().__init__('location_state_publisher')

        self.declare_parameter('concert_ip', '127.0.0.1')
        self.declare_parameter('concert_port', 20002)
        self.declare_parameter('login_id', '')
        self.declare_parameter('api_key', '')
        self.declare_parameter('worker_name', '')
        self.declare_parameter('map_id', '')
        self.declare_parameter('topic_name', 'agent_location')
        self.declare_parameter('poll_interval', 1.0)
        self.declare_parameter('nearest_max_distance', 1.0)
        self.declare_parameter('resource_refresh_sec', 30.0)
        self.declare_parameter('resource_types', 'Marker,Location')
        self.declare_parameter('default_location', 'none')
        self.declare_parameter('worker_state_topic', 'worker_state')
        self.declare_parameter('worker_state_max_age_sec', 5.0)
        self.declare_parameter('allow_api_fallback', False)

        self.concert_ip = _as_text(self.get_parameter('concert_ip').value)
        self.concert_port = int(self.get_parameter('concert_port').value)
        self.login_id = _as_text(self.get_parameter('login_id').value)
        self.api_key = _as_text(self.get_parameter('api_key').value)
        configured_worker = _as_text(self.get_parameter('worker_name').value)
        self.worker_name = configured_worker if configured_worker else self.login_id
        self.fixed_map_id = _as_text(self.get_parameter('map_id').value)
        self.topic_name = _as_text(self.get_parameter('topic_name').value) or 'agent_location'
        self.poll_interval = float(self.get_parameter('poll_interval').value)
        if self.poll_interval <= 0.0:
            self.poll_interval = 1.0
        self.nearest_max_distance = float(self.get_parameter('nearest_max_distance').value)
        if self.nearest_max_distance <= 0.0:
            self.nearest_max_distance = 1.0
        self.resource_refresh_sec = float(self.get_parameter('resource_refresh_sec').value)
        if self.resource_refresh_sec <= 0.0:
            self.resource_refresh_sec = 30.0
        self.default_location = _as_text(self.get_parameter('default_location').value) or 'none'
        self.worker_state_topic = _as_text(self.get_parameter('worker_state_topic').value) or 'worker_state'
        self.worker_state_max_age_sec = float(self.get_parameter('worker_state_max_age_sec').value)
        if self.worker_state_max_age_sec <= 0.0:
            self.worker_state_max_age_sec = 5.0
        self.allow_api_fallback = _as_bool(self.get_parameter('allow_api_fallback').value)

        resource_types_raw = _as_text(self.get_parameter('resource_types').value)
        parsed_types = [part.strip() for part in re.split(r'[,; ]+', resource_types_raw) if part.strip()]
        self.resource_types = parsed_types if parsed_types else ['Marker', 'Location']

        self.publisher_ = self.create_publisher(String, self.topic_name, 10)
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

        self._last_location: Optional[str] = None
        self._warn_count = 0
        self._resource_cache: Dict[str, Tuple[float, List[Tuple[str, float, float]]]] = {}

        self.get_logger().info(
            f'LocationStatePublisher started: topic={self.topic_name}, '
            f'worker={self.worker_name or "-"}, poll_interval={self.poll_interval:.1f}s, '
            f'resource_types={self.resource_types}, '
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

    def _new_client(self) -> FMSClient:
        return FMSClient(
            robot_ip=self.concert_ip,
            robot_port=self.concert_port,
            concert_ip=self.concert_ip,
            concert_port=self.concert_port,
            login_id=self.login_id,
            api_key=self.api_key,
        )

    @staticmethod
    def _extract_worker_map_id(payload: Dict[str, Any]) -> Optional[str]:
        type_specific = payload.get('type_specific') if isinstance(payload, dict) else None
        location = type_specific.get('location') if isinstance(type_specific, dict) else None
        candidates = [
            (location or {}).get('map') if isinstance(location, dict) else None,
            (location or {}).get('map_id') if isinstance(location, dict) else None,
            payload.get('map_id') if isinstance(payload, dict) else None,
        ]
        for candidate in candidates:
            text = _as_text(candidate)
            if text:
                return text
        return None

    @staticmethod
    def _extract_worker_pose(payload: Dict[str, Any]) -> Optional[Tuple[float, float]]:
        def _pose_from_obj(obj: Any) -> Optional[Tuple[float, float]]:
            if not isinstance(obj, dict):
                return None
            x = _to_float(obj.get('x'))
            y = _to_float(obj.get('y'))
            if x is None or y is None:
                return None
            return x, y

        direct_candidates = [
            payload.get('pose'),
            (payload.get('type_specific') or {}).get('pose') if isinstance(payload.get('type_specific'), dict) else None,
            ((payload.get('type_specific') or {}).get('location') or {}).get('pose')
            if isinstance(payload.get('type_specific'), dict) and isinstance((payload.get('type_specific') or {}).get('location'), dict)
            else None,
        ]
        for candidate in direct_candidates:
            pose = _pose_from_obj(candidate)
            if pose:
                return pose

        # Generic nested search for dict containing x/y
        for _, value in _iter_nested_values(payload):
            pose = _pose_from_obj(value)
            if pose:
                return pose
        return None

    @staticmethod
    def _extract_location_name(payload: Dict[str, Any]) -> Optional[str]:
        # Fast-path: common location blocks
        type_specific = payload.get('type_specific') if isinstance(payload, dict) else None
        location = type_specific.get('location') if isinstance(type_specific, dict) else None
        if isinstance(location, dict):
            for key in (
                'name', 'location_name', 'resource_name', 'marker_name',
                'target_name', 'node_name', 'destination_name'
            ):
                text = _as_text(location.get(key))
                if text:
                    return text

        for key in ('location_name', 'current_location', 'marker_name', 'resource_name', 'node_name'):
            text = _as_text(payload.get(key))
            if text:
                return text

        # Generic nested search
        location_like_keys = {
            'location_name', 'current_location', 'marker_name', 'resource_name',
            'node_name', 'destination_name', 'target_name', 'location'
        }
        for normalized_key, value in _iter_nested_values(payload):
            if normalized_key not in location_like_keys:
                continue
            if isinstance(value, dict):
                for sub_key in ('name', 'location_name', 'resource_name', 'marker_name', 'node_name', 'target_name'):
                    text = _as_text(value.get(sub_key))
                    if text:
                        return text
                continue
            text = _as_text(value)
            if text:
                return text

        return None

    def _get_resource_points(self, map_id: str) -> List[Tuple[str, float, float]]:
        now = time.time()
        cache_key = map_id or '__all__'
        cached = self._resource_cache.get(cache_key)
        if cached and (now - cached[0]) <= self.resource_refresh_sec:
            return cached[1]

        client = self._new_client()
        payload = client.get_resources_sync(map_id or None)
        points: List[Tuple[str, float, float]] = []
        if isinstance(payload, dict):
            for resource_type in self.resource_types:
                resources = payload.get(resource_type, [])
                if not isinstance(resources, list):
                    continue
                for resource in resources:
                    if not isinstance(resource, dict):
                        continue
                    name = _as_text(resource.get('name'))
                    pose = resource.get('pose') if isinstance(resource.get('pose'), dict) else {}
                    x = _to_float(pose.get('x'))
                    y = _to_float(pose.get('y'))
                    if not name or x is None or y is None:
                        continue
                    points.append((name, x, y))

        self._resource_cache[cache_key] = (now, points)
        return points

    def _infer_nearest_location(self, payload: Dict[str, Any]) -> Optional[str]:
        pose = self._extract_worker_pose(payload)
        if not pose:
            return None

        map_id = self.fixed_map_id or self._extract_worker_map_id(payload) or ''
        points = self._get_resource_points(map_id)
        if not points:
            return None

        px, py = pose
        nearest_name = None
        nearest_distance = None
        for name, x, y in points:
            distance = math.hypot(px - x, py - y)
            if nearest_distance is None or distance < nearest_distance:
                nearest_distance = distance
                nearest_name = name

        if nearest_name is None or nearest_distance is None:
            return None
        if nearest_distance > self.nearest_max_distance:
            return None
        return nearest_name

    def _fetch_worker_payload(self) -> Optional[Dict[str, Any]]:
        if not self.api_key:
            self.get_logger().error('api_key is empty; cannot query Concert worker info')
            return None
        if not self.worker_name:
            self.get_logger().error('worker_name/login_id is empty; cannot query worker info')
            return None

        client = self._new_client()
        return client.get_worker_info_sync(self.worker_name)

    def _publish_location(self, location_name: str) -> None:
        msg = String()
        msg.data = location_name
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

        location_name = self._extract_location_name(payload)
        if not location_name:
            location_name = self._infer_nearest_location(payload)
        if not location_name:
            location_name = self.default_location

        self._warn_count = 0
        self._publish_location(location_name)

        if self._last_location != location_name:
            self.get_logger().info(f'Published agent_location: {location_name}')
            self._last_location = location_name


def main(args=None):
    rclpy.init(args=args)
    node = LocationStatePublisher()
    try:
        rclpy.spin(node)
    except KeyboardInterrupt:
        pass
    finally:
        node.destroy_node()
        rclpy.shutdown()


if __name__ == '__main__':
    main()
