#!/usr/bin/env python3
"""
Park Action Server (Compose Job mode)

This server does not send robot low-level park commands directly.
It creates a job through Concert API `req_compose_job`, matching UI flow.
"""

import json
import math
import threading
import time
import uuid
from typing import Any, Dict, Optional, Tuple

import rclpy
from rclpy.action import ActionServer, CancelResponse, GoalResponse
from rclpy.callback_groups import ReentrantCallbackGroup
from rclpy.executors import MultiThreadedExecutor
from rclpy.node import Node

import websocket
from std_msgs.msg import String

from navigation_interfaces.action import Dock


def _as_bool(value) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in ('1', 'true', 'yes', 'y', 'on')
    return bool(value)


def _as_int(value) -> int:
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    return int(str(value).strip())


def _as_text(value) -> str:
    if value is None:
        return ''
    if isinstance(value, str):
        return value.strip()
    return str(value).strip()


def _normalize_drive_direction(value, default: str = 'backward') -> str:
    text = _as_text(value).lower()
    if text in ('forward', 'backward'):
        return text
    return default


def _normalize_name(value: Any) -> str:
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


class ConcertComposeClient:
    def __init__(self, concert_ip: str, concert_port: int, api_key: str, timeout: float):
        self._uri = f'ws://{concert_ip}:{concert_port}'
        self._api_key = api_key
        self._timeout = timeout
        self._ws = None
        self._login_retry_count = 4
        self._login_retry_delay = 0.3

    def connect(self) -> None:
        self._ws = websocket.create_connection(self._uri, timeout=self._timeout)
        self._ws.settimeout(self._timeout)

    def close(self) -> None:
        if self._ws is not None:
            self._ws.close()
            self._ws = None

    def _request(self, method: str, params: Optional[Dict] = None, timeout: Optional[float] = None) -> Dict:
        if self._ws is None:
            raise RuntimeError('Concert websocket not connected')

        request_uuid = str(uuid.uuid4())
        message = {
            'uuid': request_uuid,
            'method': method,
            'params': params or {},
            'timestamp': 0,
        }
        self._ws.send(json.dumps(message))

        deadline = time.time() + (timeout if timeout is not None else self._timeout)
        while time.time() < deadline:
            remaining = max(0.1, deadline - time.time())
            self._ws.settimeout(remaining)
            raw = self._ws.recv()
            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if data.get('uuid') == request_uuid:
                return data

        raise TimeoutError(f'Timeout waiting response for {method}')

    @staticmethod
    def _login_error_text(error: object) -> str:
        if isinstance(error, dict):
            code = _as_text(error.get('code'))
            msg = _as_text(error.get('message') or error.get('description'))
            if code and msg:
                return f'{code}: {msg}'
            if msg:
                return msg
            if code:
                return code
            return json.dumps(error, ensure_ascii=False)
        return _as_text(error) or str(error)

    @staticmethod
    def _is_transient_login_error(error: object) -> bool:
        text = ConcertComposeClient._login_error_text(error).lower()
        return (
            'sas0014' in text
            or 'not found user info' in text
            or 'socket' in text
            or 'timeout' in text
            or 'connection' in text
        )

    def _reconnect_ws(self) -> None:
        self.close()
        self.connect()

    def login(self) -> None:
        if not self._api_key:
            raise RuntimeError('api_key is empty')

        last_error = ''
        attempts = max(1, int(self._login_retry_count))
        for attempt in range(1, attempts + 1):
            try:
                resp = self._request('req_login_api', {'apikey': self._api_key}, timeout=10.0)
                if resp.get('isSuccess', False):
                    return

                error = resp.get('error')
                last_error = self._login_error_text(error)
                transient = self._is_transient_login_error(error)
                if not transient:
                    raise RuntimeError(f"req_login_api failed: {error}")
            except Exception as exc:
                last_error = str(exc)
                transient = self._is_transient_login_error(last_error)
                if not transient:
                    raise

            if attempt >= attempts:
                break

            try:
                self._reconnect_ws()
            except Exception as reconnect_exc:
                last_error = f'{last_error} (reconnect failed: {reconnect_exc})'

            time.sleep(self._login_retry_delay * attempt)

        raise RuntimeError(
            f'req_login_api failed after {attempts} attempts: {last_error}'
        )

    def get_worker_id(self, worker_name: str) -> str:
        payload = self.get_worker(worker_name)
        worker_id = payload.get('id') or payload.get('_id')
        if not worker_id:
            raise RuntimeError(f'Worker not found: {worker_name}')
        return str(worker_id)

    def get_worker(self, worker_name: str) -> Dict:
        resp = self._request('req_get_worker', {'name': worker_name}, timeout=10.0)
        if not resp.get('isSuccess', False):
            raise RuntimeError(f"req_get_worker failed: {resp.get('error')}")
        payload = resp.get('payload') or {}
        if not payload:
            raise RuntimeError(f'Worker not found: {worker_name}')
        return payload

    def get_resource_id(self, resource_name: str) -> str:
        resp = self._request('req_get_resource', {'name': resource_name}, timeout=10.0)
        if not resp.get('isSuccess', False):
            raise RuntimeError(f"req_get_resource failed: {resp.get('error')}")

        payload = resp.get('payload') or {}
        resource_id = payload.get('id') or payload.get('_id')
        if not resource_id:
            raise RuntimeError(f'Resource not found: {resource_name}')
        return str(resource_id)

    def get_task(self, task_name: str) -> Dict:
        resp = self._request('req_get_task', {'name': task_name}, timeout=10.0)
        if resp.get('isSuccess', False):
            payload = resp.get('payload') or {}
            if payload:
                return payload

        resp2 = self._request('req_get_tasks', {'detail': True}, timeout=10.0)
        if not resp2.get('isSuccess', False):
            raise RuntimeError(
                f"req_get_task/req_get_tasks failed: {resp.get('error')} / {resp2.get('error')}"
            )

        for task in (resp2.get('payload') or []):
            if task.get('name') == task_name:
                return task

        raise RuntimeError(f'Task not found: {task_name}')

    def get_tasks(self) -> list[Dict]:
        resp = self._request('req_get_tasks', {'detail': True}, timeout=10.0)
        if not resp.get('isSuccess', False):
            raise RuntimeError(f"req_get_tasks failed: {resp.get('error')}")
        payload = resp.get('payload') or []
        if not isinstance(payload, list):
            raise RuntimeError(f'Invalid tasks payload type: {type(payload).__name__}')
        return payload

    def get_resources(self, map_id: str = '') -> Dict:
        params = {}
        map_text = _as_text(map_id)
        if map_text:
            params['map_id'] = map_text
        resp = self._request('req_get_resources', params, timeout=10.0)
        if not resp.get('isSuccess', False):
            raise RuntimeError(f"req_get_resources failed: {resp.get('error')}")
        payload = resp.get('payload') or {}
        if not isinstance(payload, dict):
            raise RuntimeError(f'Invalid resources payload type: {type(payload).__name__}')
        return payload

    def compose_job(self, params: Dict) -> Dict:
        return self._request('req_compose_job', params, timeout=15.0)

    def get_report(self, report_id: str) -> Dict:
        resp = self._request('req_get_report', {'id': report_id}, timeout=10.0)
        if not resp.get('isSuccess', False):
            raise RuntimeError(f"req_get_report failed: {resp.get('error')}")
        payload = resp.get('payload') or {}
        if not payload:
            raise RuntimeError(f'Report not found: {report_id}')
        return payload


class ParkActionServer(Node):
    def __init__(self):
        super().__init__('park_action_server')

        # Common parameters
        self.declare_parameter('concert_ip', '192.168.0.134')
        self.declare_parameter('concert_port', 20002)
        self.declare_parameter('login_id', 'GC250-02')
        self.declare_parameter('api_key', '')
        self.declare_parameter('action_name', '')

        # Compose-job parameters
        self.declare_parameter('task_name', '')
        self.declare_parameter('worker_name', '')
        self.declare_parameter('default_resource', 'CNC_01')
        self.declare_parameter('method', 'station')
        self.declare_parameter('direction', 'backward')
        self.declare_parameter('move_direction', 'backward')
        self.declare_parameter('finishing_timeout', -1)
        self.declare_parameter('do_move', True)
        self.declare_parameter('priority', -1)
        self.declare_parameter('title_prefix', 'park_action')
        self.declare_parameter('request_timeout', 10.0)
        self.declare_parameter('wait_for_idle', True)
        self.declare_parameter('finish_on_report_success', True)
        self.declare_parameter('idle_wait_timeout', 600.0)
        self.declare_parameter('idle_poll_interval', 0.1)
        self.declare_parameter('require_non_idle_before_success', True)
        self.declare_parameter('poll_unavailable_success_after', 45.0)
        self.declare_parameter('skip_if_already_at_resource', True)
        self.declare_parameter('already_at_max_distance', 1.0)
        self.declare_parameter('already_at_resource_types', 'Marker,Location')
        self.declare_parameter('worker_state_topic', 'worker_state')
        self.declare_parameter('worker_state_wait_timeout', 15.0)
        self.declare_parameter('worker_state_stale_sec', 5.0)
        self.declare_parameter('worker_state_allow_api_fallback', False)
        self.declare_parameter('compose_retry_interval', 1.0)
        self.declare_parameter('compose_retry_timeout', 120.0)
        self.declare_parameter('compose_retry_max_attempts', 0)

        self.concert_ip = self.get_parameter('concert_ip').value
        self.concert_port = _as_int(self.get_parameter('concert_port').value)
        self.login_id = self.get_parameter('login_id').value
        self.api_key = self.get_parameter('api_key').value
        configured_action_name = str(self.get_parameter('action_name').value).strip()
        if configured_action_name:
            self.action_name = (
                configured_action_name
                if configured_action_name.startswith('/')
                else f'/{configured_action_name}'
            )
        else:
            self.action_name = '/navigate_and_park'

        self.task_name = self.get_parameter('task_name').value
        worker_name_param = self.get_parameter('worker_name').value
        self.worker_name = worker_name_param if worker_name_param else self.login_id
        self.default_resource = self.get_parameter('default_resource').value
        self.method = self.get_parameter('method').value
        self.direction = _normalize_drive_direction(self.get_parameter('direction').value, 'backward')
        self.move_direction = _normalize_drive_direction(
            self.get_parameter('move_direction').value,
            'backward',
        )
        self.finishing_timeout = _as_int(self.get_parameter('finishing_timeout').value)
        self.do_move = _as_bool(self.get_parameter('do_move').value)
        self.priority = _as_int(self.get_parameter('priority').value)
        self.title_prefix = self.get_parameter('title_prefix').value
        self.request_timeout = float(self.get_parameter('request_timeout').value)
        self.wait_for_idle = _as_bool(self.get_parameter('wait_for_idle').value)
        self.finish_on_report_success = _as_bool(
            self.get_parameter('finish_on_report_success').value
        )
        self.idle_wait_timeout = float(self.get_parameter('idle_wait_timeout').value)
        self.idle_poll_interval = float(self.get_parameter('idle_poll_interval').value)
        self.require_non_idle_before_success = _as_bool(
            self.get_parameter('require_non_idle_before_success').value
        )
        self.poll_unavailable_success_after = float(
            self.get_parameter('poll_unavailable_success_after').value
        )
        self.skip_if_already_at_resource = _as_bool(
            self.get_parameter('skip_if_already_at_resource').value
        )
        self.already_at_max_distance = float(
            self.get_parameter('already_at_max_distance').value
        )
        if self.already_at_max_distance <= 0.0:
            self.already_at_max_distance = 1.0
        resource_types_raw = _as_text(self.get_parameter('already_at_resource_types').value)
        parsed_types = [
            part.strip()
            for part in resource_types_raw.replace(';', ',').split(',')
            if part.strip()
        ]
        self.already_at_resource_types = parsed_types if parsed_types else ['Marker', 'Location']
        self.worker_state_topic = _as_text(self.get_parameter('worker_state_topic').value) or 'worker_state'
        self.worker_state_wait_timeout = float(self.get_parameter('worker_state_wait_timeout').value)
        if self.worker_state_wait_timeout <= 0.0:
            self.worker_state_wait_timeout = 15.0
        self.worker_state_stale_sec = float(self.get_parameter('worker_state_stale_sec').value)
        if self.worker_state_stale_sec <= 0.0:
            self.worker_state_stale_sec = 5.0
        self.worker_state_allow_api_fallback = _as_bool(
            self.get_parameter('worker_state_allow_api_fallback').value
        )
        self.compose_retry_interval = float(self.get_parameter('compose_retry_interval').value)
        if self.compose_retry_interval <= 0.0:
            self.compose_retry_interval = 1.0
        self.compose_retry_timeout = float(self.get_parameter('compose_retry_timeout').value)
        self.compose_retry_max_attempts = _as_int(self.get_parameter('compose_retry_max_attempts').value)

        self._action_server = ActionServer(
            self,
            Dock,
            self.action_name,
            execute_callback=self.execute_callback,
            goal_callback=self.goal_callback,
            cancel_callback=self.cancel_callback,
            callback_group=ReentrantCallbackGroup(),
        )
        self._worker_state_lock = threading.Lock()
        self._worker_state_event = threading.Event()
        self._latest_worker_payload: Optional[Dict[str, Any]] = None
        self._latest_worker_stamp: float = 0.0
        self._latest_worker_name: str = ''
        self._worker_state_sub = self.create_subscription(
            String,
            self.worker_state_topic,
            self._on_worker_state,
            10,
        )

        self.get_logger().info(
            f'Park Action Server started (compose mode). concert={self.concert_ip}:{self.concert_port}, '
            f'action={self.action_name}'
        )
        self.get_logger().info(
            f'Defaults: task={self.task_name}, worker={self.worker_name}, '
            f'resource={self.default_resource}, method={self.method}, '
            f'direction={self.direction}, move_direction={self.move_direction}, '
            f'finishing_timeout={self.finishing_timeout}, do_move={self.do_move}, '
            f'wait_for_idle={self.wait_for_idle}, '
            f'finish_on_report_success={self.finish_on_report_success}, '
            f'idle_wait_timeout={self.idle_wait_timeout}s, '
            f'require_non_idle_before_success={self.require_non_idle_before_success}, '
            f'poll_unavailable_success_after={self.poll_unavailable_success_after}s, '
            f'skip_if_already_at_resource={self.skip_if_already_at_resource}, '
            f'already_at_max_distance={self.already_at_max_distance}, '
            f'already_at_resource_types={self.already_at_resource_types}, '
            f'worker_state_topic={self.worker_state_topic}, '
            f'worker_state_wait_timeout={self.worker_state_wait_timeout}, '
            f'worker_state_stale_sec={self.worker_state_stale_sec}, '
            f'worker_state_allow_api_fallback={self.worker_state_allow_api_fallback}, '
            f'compose_retry_interval={self.compose_retry_interval}, '
            f'compose_retry_timeout={self.compose_retry_timeout}, '
            f'compose_retry_max_attempts={self.compose_retry_max_attempts}'
        )

    def goal_callback(self, goal_request):
        resource_name = (goal_request.marker_name or self.default_resource).strip()
        self.get_logger().info(f'Received park goal: resource={resource_name}')
        return GoalResponse.ACCEPT

    def cancel_callback(self, goal_handle):
        self.get_logger().info('Received park cancel request')
        return CancelResponse.ACCEPT

    @staticmethod
    def _pick_park_action(task_payload: Dict) -> Dict:
        actions = task_payload.get('actions') or []
        for action in actions:
            if action.get('func_name') == 'park':
                return action
        raise RuntimeError('No park action found in task')

    @staticmethod
    def _resource_arg_spec(task_action: Dict) -> Optional[Dict]:
        for arg in (task_action.get('args') or []):
            if not isinstance(arg, dict):
                continue
            if _as_text(arg.get('key')).lower() == 'resource':
                return arg
        return None

    @classmethod
    def _resource_user_input_allowed(cls, task_action: Dict) -> bool:
        spec = cls._resource_arg_spec(task_action)
        if not isinstance(spec, dict):
            return False
        options = spec.get('options') if isinstance(spec.get('options'), dict) else {}
        return _as_bool(options.get('user_input'))

    @classmethod
    def _resolve_resource_value_from_task_domain(
        cls,
        task_action: Dict,
        requested_resource_name: str,
    ) -> Tuple[str, str]:
        """Resolve park resource argument value from task domain.

        Returns:
            (value, source_text). value empty means not resolved.
        """
        spec = cls._resource_arg_spec(task_action)
        if not isinstance(spec, dict):
            return '', ''

        requested_text = _as_text(requested_resource_name)
        if not requested_text:
            return '', ''
        normalized_requested = _normalize_name(requested_text)
        if not normalized_requested:
            return '', ''

        domain = spec.get('domain') or []
        if not isinstance(domain, list):
            return '', ''

        def domain_item_candidates(item: Dict) -> list[Tuple[str, str]]:
            alias_full = _as_text(item.get('alias'))
            alias_short = alias_full.split('(')[0].strip() if alias_full else ''
            value_text = _as_text(item.get('value'))
            pairs: list[Tuple[str, str]] = []
            for raw, label in (
                (alias_full, 'alias'),
                (alias_short, 'alias_short'),
                (value_text, 'value'),
            ):
                norm = _normalize_name(raw)
                if norm:
                    pairs.append((norm, label))
            return pairs

        # 1) Exact normalized match (preferred)
        for item in domain:
            if not isinstance(item, dict):
                continue
            value_text = _as_text(item.get('value'))
            alias_text = _as_text(item.get('alias'))
            for norm, label in domain_item_candidates(item):
                if normalized_requested == norm and value_text:
                    return value_text, f'task_domain:{label}:{alias_text or value_text}'

        # 2) Fuzzy contains match (e.g., "cnc01" inside "cnc01 (id:0, rid4)")
        for item in domain:
            if not isinstance(item, dict):
                continue
            value_text = _as_text(item.get('value'))
            alias_text = _as_text(item.get('alias'))
            for norm, label in domain_item_candidates(item):
                if normalized_requested and normalized_requested in norm and value_text:
                    return value_text, f'task_domain_fuzzy:{label}:{alias_text or value_text}'

        return '', ''

    @classmethod
    def _find_values_by_keys(cls, payload: object, candidate_keys) -> list[object]:
        targets = {str(k).strip().lower() for k in candidate_keys}
        found: list[object] = []

        def walk(node: object) -> None:
            if isinstance(node, dict):
                for key, value in node.items():
                    if str(key).strip().lower() in targets:
                        found.append(value)
                    walk(value)
                return
            if isinstance(node, list):
                for item in node:
                    walk(item)

        walk(payload)
        return found

    @classmethod
    def _extract_task_candidates_from_worker(cls, worker_payload: Dict) -> list[str]:
        candidates: list[str] = []

        def append_candidate(value: object):
            text = _as_text(value)
            if text and text not in candidates:
                candidates.append(text)

        direct_keys = (
            'task', 'task_name', 'taskname', 'current_task', 'default_task',
            'work_task', 'job_task', 'task_id',
        )
        for value in cls._find_values_by_keys(worker_payload, direct_keys):
            if isinstance(value, dict):
                append_candidate(value.get('id'))
                append_candidate(value.get('_id'))
                append_candidate(value.get('name'))
            else:
                append_candidate(value)

        return candidates

    @staticmethod
    def _iter_nested_values(payload: Any):
        if isinstance(payload, dict):
            for key, value in payload.items():
                yield _normalize_name(key), value
                yield from ParkActionServer._iter_nested_values(value)
        elif isinstance(payload, list):
            for item in payload:
                yield from ParkActionServer._iter_nested_values(item)

    @classmethod
    def _extract_worker_location_name(cls, payload: Dict[str, Any]) -> str:
        type_specific = payload.get('type_specific') if isinstance(payload, dict) else None
        location = type_specific.get('location') if isinstance(type_specific, dict) else None
        if isinstance(location, dict):
            for key in (
                'name',
                'location_name',
                'resource_name',
                'marker_name',
                'target_name',
                'node_name',
                'destination_name',
            ):
                text = _as_text(location.get(key))
                if text:
                    return text

        for key in ('location_name', 'current_location', 'marker_name', 'resource_name', 'node_name'):
            text = _as_text(payload.get(key))
            if text:
                return text

        location_like_keys = {
            'location_name',
            'current_location',
            'marker_name',
            'resource_name',
            'node_name',
            'destination_name',
            'target_name',
            'location',
        }
        for normalized_key, value in cls._iter_nested_values(payload):
            if normalized_key not in location_like_keys:
                continue
            if isinstance(value, dict):
                for sub_key in (
                    'name',
                    'location_name',
                    'resource_name',
                    'marker_name',
                    'node_name',
                    'target_name',
                ):
                    text = _as_text(value.get(sub_key))
                    if text:
                        return text
                continue
            text = _as_text(value)
            if text:
                return text
        return ''

    @staticmethod
    def _extract_worker_map_id(payload: Dict[str, Any]) -> str:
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
        return ''

    @staticmethod
    def _extract_worker_pose_xy(payload: Dict[str, Any]) -> Optional[Tuple[float, float]]:
        type_specific = payload.get('type_specific') if isinstance(payload, dict) else None
        if isinstance(type_specific, dict):
            location = type_specific.get('location')
            if isinstance(location, dict):
                pose2d = location.get('pose2d')
                if isinstance(pose2d, dict):
                    x = _to_float(pose2d.get('x'))
                    y = _to_float(pose2d.get('y'))
                    if x is not None and y is not None:
                        return x, y
                pose = location.get('pose')
                if isinstance(pose, dict):
                    x = _to_float(pose.get('x'))
                    y = _to_float(pose.get('y'))
                    if x is not None and y is not None:
                        return x, y
        return None

    def _infer_nearest_resource_name(
        self,
        client: ConcertComposeClient,
        worker_payload: Dict[str, Any],
    ) -> Tuple[str, Optional[float]]:
        pose = self._extract_worker_pose_xy(worker_payload)
        if not pose:
            return '', None
        map_id = self._extract_worker_map_id(worker_payload)
        resources_payload = client.get_resources(map_id)
        px, py = pose
        best_name = ''
        best_distance = None
        for resource_type in self.already_at_resource_types:
            resources = resources_payload.get(resource_type) or []
            if not isinstance(resources, list):
                continue
            for resource in resources:
                if not isinstance(resource, dict):
                    continue
                name = _as_text(resource.get('name'))
                pose_obj = resource.get('pose') if isinstance(resource.get('pose'), dict) else {}
                x = _to_float(pose_obj.get('x'))
                y = _to_float(pose_obj.get('y'))
                if not name or x is None or y is None:
                    continue
                distance = math.hypot(px - x, py - y)
                if best_distance is None or distance < best_distance:
                    best_distance = distance
                    best_name = name
        return best_name, best_distance

    @staticmethod
    def _task_has_action(task_payload: Dict, func_name: str) -> bool:
        for action in (task_payload.get('actions') or []):
            if _as_text(action.get('func_name')).lower() == func_name.lower():
                return True
        return False

    def _resolve_task_payload(
        self,
        client: ConcertComposeClient,
        worker_payload: Dict,
        required_func_name: str,
    ) -> Tuple[Dict, str]:
        candidates: list[str] = []

        configured = _as_text(self.task_name)
        if configured:
            candidates.append(configured)

        for inferred in self._extract_task_candidates_from_worker(worker_payload):
            if inferred not in candidates:
                candidates.append(inferred)

        errors: list[str] = []
        for candidate in candidates:
            try:
                task_payload = client.get_task(candidate)
                if self._task_has_action(task_payload, required_func_name):
                    return task_payload, f'candidate:{candidate}'
                errors.append(f'{candidate}(missing {required_func_name})')
            except Exception as exc:
                errors.append(f'{candidate}({exc})')

        tasks = client.get_tasks()
        for task in tasks:
            if self._task_has_action(task, required_func_name):
                task_name = _as_text(task.get('name')) or '-'
                task_id = _as_text(task.get('id') or task.get('_id')) or '-'
                return task, f'fallback:req_get_tasks(name={task_name},id={task_id})'

        raise RuntimeError(
            f'No task with action "{required_func_name}" found. '
            f'tried={candidates}, errors={errors}'
        )

    @staticmethod
    def _extract_action_arg_defaults(task_action: Dict) -> Dict[str, object]:
        defaults: Dict[str, object] = {}
        for arg in (task_action.get('args') or []):
            if not isinstance(arg, dict):
                continue
            key = _as_text(arg.get('key'))
            if not key:
                continue
            if 'value' in arg:
                defaults[key] = arg.get('value')
                continue
            value_alias = arg.get('value_alias')
            if isinstance(value_alias, dict) and 'value' in value_alias:
                defaults[key] = value_alias.get('value')
        return defaults

    @staticmethod
    def _resolve_action_message(task_action: Dict, arg_defaults: Dict[str, object], keys) -> str:
        for key in keys:
            text = _as_text(arg_defaults.get(key))
            if text:
                return text
        for key in keys:
            text = _as_text(task_action.get(key))
            if text:
                return text
        return ''

    @staticmethod
    def _is_idle_worker(worker_payload: Dict) -> bool:
        status = str(worker_payload.get('status', '')).strip().lower()
        status_p = str(worker_payload.get('status_p', '')).strip().lower()
        return status == 'idle' or status_p == 'idle'

    @staticmethod
    def _is_report_success(status: str) -> bool:
        normalized = str(status).strip().lower()
        return normalized in ('finished', 'done', 'success', 'succeeded')

    @staticmethod
    def _is_report_failure(status: str) -> bool:
        normalized = str(status).strip().lower()
        return normalized in ('cancelled', 'aborted', 'failed', 'failure')

    @staticmethod
    def _is_socket_closed_error(error_text: str) -> bool:
        text = str(error_text).strip().lower()
        return (
            'already closed' in text
            or 'socket is closed' in text
            or 'broken pipe' in text
            or 'connection reset' in text
            or 'not connected' in text
        )

    @staticmethod
    def _is_transient_worker_poll_error(error_text: str) -> bool:
        text = str(error_text).strip().lower()
        return (
            'sas0008' in text
            or 'worker-service error' in text
            or 'timeout' in text
            or 'socket' in text
            or 'connection' in text
            or 'temporar' in text
        )

    def _try_reconnect_client(self, client: ConcertComposeClient, context_label: str) -> bool:
        try:
            client.close()
            client.connect()
            client.login()
            self.get_logger().warning(f'{context_label}: websocket reconnected')
            return True
        except Exception as reconnect_exc:
            self.get_logger().warning(
                f'{context_label}: reconnect failed: {reconnect_exc}'
            )
            return False

    def _get_worker_with_retry(
        self,
        client: ConcertComposeClient,
        worker_name: str,
        attempts: int = 3,
    ) -> Dict:
        last_exc: Optional[Exception] = None
        for attempt in range(1, max(1, attempts) + 1):
            try:
                return client.get_worker(worker_name)
            except Exception as exc:  # noqa: PERF203
                last_exc = exc
                error_text = str(exc)
                transient = self._is_transient_worker_poll_error(error_text)
                if attempt >= attempts or not transient:
                    raise
                self.get_logger().warning(
                    f'Initial worker resolve failed (attempt {attempt}/{attempts}): {error_text}'
                )
                self._try_reconnect_client(client, 'park initial worker resolve')
                time.sleep(0.15 * attempt)
        if last_exc is not None:
            raise last_exc
        raise RuntimeError(f'Worker not found: {worker_name}')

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

        self._cache_worker_payload(
            payload=payload,
            worker_name=(worker_name or _as_text(payload.get('name'))),
        )

    def _cache_worker_payload(self, payload: Dict[str, Any], worker_name: str = '') -> None:
        if not isinstance(payload, dict):
            return
        with self._worker_state_lock:
            self._latest_worker_payload = payload
            if worker_name:
                self._latest_worker_name = worker_name
            self._latest_worker_stamp = time.time()
        self._worker_state_event.set()

    def _get_cached_worker_payload(self, max_age_sec: Optional[float] = None) -> Optional[Dict[str, Any]]:
        with self._worker_state_lock:
            if not isinstance(self._latest_worker_payload, dict):
                return None
            age = time.time() - self._latest_worker_stamp
            if max_age_sec is not None and age > max_age_sec:
                return None
            return dict(self._latest_worker_payload)

    def _wait_worker_payload_from_topic(self, timeout_sec: float) -> Optional[Dict[str, Any]]:
        deadline = time.time() + max(0.1, timeout_sec)
        while rclpy.ok() and time.time() < deadline:
            payload = self._get_cached_worker_payload(max_age_sec=self.worker_state_stale_sec)
            if payload:
                return payload
            remaining = max(0.01, deadline - time.time())
            self._worker_state_event.wait(timeout=min(0.2, remaining))
            self._worker_state_event.clear()
        return None

    @staticmethod
    def _compose_error_message(resp: Optional[Dict[str, Any]], exc: Optional[Exception] = None) -> str:
        if exc is not None:
            return str(exc)
        if not isinstance(resp, dict):
            return 'req_compose_job failed'
        error = resp.get('error') or {}
        if isinstance(error, dict):
            code = _as_text(error.get('code'))
            message = _as_text(error.get('message') or error.get('description'))
            if code and message:
                return f'{code}: {message}'
            if message:
                return message
            if code:
                return code
            return _as_text(error) or 'req_compose_job failed'
        return _as_text(error) or 'req_compose_job failed'

    @staticmethod
    def _is_transient_compose_error(error_text: str) -> bool:
        text = _as_text(error_text).lower()
        return (
            'sas0008' in text
            or 'worker-service error' in text
            or 'report-service error' in text
            or 'not found user info' in text
            or 'socket' in text
            or 'connection' in text
            or 'timeout' in text
            or 'temporar' in text
            or 'gateway time-out' in text
        )

    def _compose_job_with_retry(
        self,
        client: ConcertComposeClient,
        make_compose_params,
        task_ref: str,
        fallback_task_name: str,
        goal_handle,
        feedback,
    ) -> Dict[str, Any]:
        start = time.time()
        attempts = 0
        last_error = ''
        last_resp: Optional[Dict[str, Any]] = None

        while rclpy.ok():
            if goal_handle.is_cancel_requested:
                raise RuntimeError('Cancelled')

            attempts += 1
            used_task = task_ref
            try:
                compose_resp = client.compose_job(make_compose_params(used_task))
                last_resp = compose_resp
                if compose_resp.get('isSuccess', False):
                    return compose_resp

                message = self._compose_error_message(compose_resp)
                lower_message = message.strip().lower()
                if (
                    'invalid task name' in lower_message
                    and fallback_task_name
                    and fallback_task_name != task_ref
                ):
                    self.get_logger().warning(
                        f'Compose invalid task ref "{task_ref}", retrying immediately with '
                        f'task_name="{fallback_task_name}"'
                    )
                    used_task = fallback_task_name
                    compose_resp = client.compose_job(make_compose_params(used_task))
                    last_resp = compose_resp
                    if compose_resp.get('isSuccess', False):
                        return compose_resp
                    message = self._compose_error_message(compose_resp)

                last_error = message
                self.get_logger().warning(
                    f'Compose retry pending (attempt={attempts}, task={used_task}, '
                    f'login_id={self.login_id}, worker_name={self.worker_name}, '
                    f'error={message})'
                )
            except Exception as exc:
                last_error = self._compose_error_message(last_resp, exc)
                self.get_logger().warning(
                    f'Compose exception (attempt={attempts}, login_id={self.login_id}, '
                    f'worker_name={self.worker_name}): {last_error}'
                )

            elapsed = time.time() - start
            timeout_hit = self.compose_retry_timeout > 0.0 and elapsed >= self.compose_retry_timeout
            max_attempts_hit = self.compose_retry_max_attempts > 0 and attempts >= self.compose_retry_max_attempts
            transient = self._is_transient_compose_error(last_error)

            if timeout_hit or max_attempts_hit:
                break

            if (not transient) and self.compose_retry_max_attempts == 1:
                break

            feedback.status = (
                f'Sending req_compose_job retry#{attempts} '
                f'(error: {last_error or "-"})'
            )
            if self.compose_retry_timeout > 0.0:
                feedback.progress = 0.55 + (0.1 * min(elapsed / self.compose_retry_timeout, 1.0))
            else:
                feedback.progress = 0.6
            goal_handle.publish_feedback(feedback)

            if self._is_socket_closed_error(last_error):
                self._try_reconnect_client(client, 'park compose retry')
            time.sleep(self.compose_retry_interval)

        raise RuntimeError(
            f'req_compose_job failed after {attempts} attempts: {last_error or self._compose_error_message(last_resp)}'
        )

    def _get_worker_payload_prefer_topic(
        self,
        client: ConcertComposeClient,
        allow_api_fallback: bool = True,
    ) -> Tuple[Optional[Dict[str, Any]], str, str]:
        payload = self._get_cached_worker_payload(max_age_sec=self.worker_state_stale_sec)
        if payload:
            return payload, 'topic', ''

        if not allow_api_fallback:
            return None, 'none', 'worker_state topic not available'

        api_error = ''
        try:
            payload = client.get_worker(self.worker_name)
            if isinstance(payload, dict):
                self._cache_worker_payload(payload=payload, worker_name=_as_text(payload.get('name')))
                return payload, 'api', ''
        except Exception as exc:
            api_error = str(exc)

        return None, 'none', api_error or 'worker payload unavailable'

    async def execute_callback(self, goal_handle):
        result = Dock.Result()
        feedback = Dock.Feedback()

        requested_resource_name = (goal_handle.request.marker_name or '').strip()
        resource_name = (requested_resource_name or self.default_resource).strip()
        if not resource_name:
            resource_name = self.default_resource

        result.requested_marker_name = requested_resource_name

        client = ConcertComposeClient(
            concert_ip=self.concert_ip,
            concert_port=self.concert_port,
            api_key=self.api_key,
            timeout=self.request_timeout,
        )

        try:
            if goal_handle.is_cancel_requested:
                result.success = False
                result.message = 'Cancelled'
                goal_handle.canceled()
                return result

            feedback.status = 'Connecting to Concert'
            feedback.progress = 0.1
            goal_handle.publish_feedback(feedback)

            client.connect()
            client.login()

            feedback.status = 'Resolving worker/resource/task'
            feedback.progress = 0.3
            goal_handle.publish_feedback(feedback)

            worker_payload = self._wait_worker_payload_from_topic(self.worker_state_wait_timeout)
            worker_source = 'topic'
            if not isinstance(worker_payload, dict):
                if self.worker_state_allow_api_fallback:
                    worker_payload = self._get_worker_with_retry(client, self.worker_name, attempts=4)
                    worker_source = 'api'
                    self._cache_worker_payload(
                        payload=worker_payload,
                        worker_name=_as_text(worker_payload.get('name')),
                    )
                else:
                    raise RuntimeError(
                        f'worker_state topic "{self.worker_state_topic}" has no payload yet '
                        f'(waited {self.worker_state_wait_timeout:.1f}s)'
                    )
            else:
                self.get_logger().info(
                    f'Initial worker payload resolved from topic: worker={self.worker_name}'
                )
            worker_id = worker_payload.get('id') or worker_payload.get('_id')
            if not worker_id:
                raise RuntimeError(f'Worker not found: {self.worker_name}')
            worker_id = str(worker_id)
            worker_location = self._extract_worker_location_name(worker_payload)
            worker_status = _as_text(worker_payload.get('status')).lower()
            worker_status_p = _as_text(worker_payload.get('status_p')).lower()
            if (
                self.skip_if_already_at_resource
                and worker_location
                and _normalize_name(worker_location) == _normalize_name(resource_name)
                and self._is_idle_worker(worker_payload)
            ):
                result.success = True
                result.message = (
                    f'Already at resource "{resource_name}" '
                    f'(worker_location={worker_location}, status={worker_status or "-"}, '
                    f'status_p={worker_status_p or "-"})'
                )
                feedback.status = 'Already parked at target resource (skip compose)'
                feedback.progress = 1.0
                goal_handle.publish_feedback(feedback)
                goal_handle.succeed()
                self.get_logger().info(
                    'Skip compose: already at target resource '
                    f'(requested={resource_name}, worker_location={worker_location}, '
                    f'status={worker_status or "-"}, status_p={worker_status_p or "-"}, '
                    f'source={worker_source})'
                )
                return result
            if self.skip_if_already_at_resource and self._is_idle_worker(worker_payload):
                try:
                    nearest_name, nearest_distance = self._infer_nearest_resource_name(
                        client=client,
                        worker_payload=worker_payload,
                    )
                    if (
                        nearest_name
                        and nearest_distance is not None
                        and nearest_distance <= self.already_at_max_distance
                        and _normalize_name(nearest_name) == _normalize_name(resource_name)
                    ):
                        result.success = True
                        result.message = (
                            f'Already at resource "{resource_name}" by nearest pose '
                            f'(nearest={nearest_name}, distance={nearest_distance:.3f}m, '
                            f'status={worker_status or "-"}, status_p={worker_status_p or "-"})'
                        )
                        feedback.status = 'Already parked at target resource (skip compose)'
                        feedback.progress = 1.0
                        goal_handle.publish_feedback(feedback)
                        goal_handle.succeed()
                        self.get_logger().info(
                            'Skip compose by nearest-pose match: '
                            f'requested={resource_name}, nearest={nearest_name}, '
                            f'distance={nearest_distance:.3f}m, '
                            f'status={worker_status or "-"}, status_p={worker_status_p or "-"}'
                        )
                        return result
                except Exception as nearest_exc:
                    self.get_logger().warning(
                        f'Already-at nearest check failed (continue compose path): {nearest_exc}'
                    )
            task_payload, task_source = self._resolve_task_payload(
                client=client,
                worker_payload=worker_payload,
                required_func_name='park',
            )
            resolved_task_name = _as_text(task_payload.get('name'))
            resolved_task_ref = _as_text(task_payload.get('id') or task_payload.get('_id')) or resolved_task_name
            if not resolved_task_ref:
                raise RuntimeError('Resolved task has no id/name')
            park_action = self._pick_park_action(task_payload)
            park_arg_defaults = self._extract_action_arg_defaults(park_action)
            resolved_resource_value, resource_source = self._resolve_resource_value_from_task_domain(
                park_action,
                resource_name,
            )
            if not resolved_resource_value:
                try:
                    resolved_resource_value = client.get_resource_id(resource_name)
                    resource_source = 'req_get_resource'
                except Exception as resource_exc:
                    if self._resource_user_input_allowed(park_action):
                        resolved_resource_value = resource_name
                        resource_source = 'goal_name_fallback(user_input)'
                        self.get_logger().warning(
                            f'Resource id lookup failed, fallback to goal name because user_input is enabled '
                            f'(resource={resource_name}, error={resource_exc})'
                        )
                    else:
                        raise
            park_success_message = self._resolve_action_message(
                park_action,
                park_arg_defaults,
                ('success_message', 'success_msg', 'on_success_message'),
            )
            park_failure_message = self._resolve_action_message(
                park_action,
                park_arg_defaults,
                ('failure_message', 'failure_msg', 'on_failure_message'),
            )

            task_arg_keys = {
                arg.get('key')
                for arg in (park_action.get('args') or [])
                if isinstance(arg, dict) and arg.get('key')
            }

            candidate_args = {
                'resource': resolved_resource_value,
                'method': self.method,
                'direction': self.direction,
                'move_direction': self.move_direction,
                'finishing_timeout': self.finishing_timeout,
                'do_move': self.do_move,
            }

            if task_arg_keys:
                final_args = {k: v for k, v in candidate_args.items() if k in task_arg_keys}
            else:
                final_args = dict(candidate_args)

            compose_title = f'{self.title_prefix}_{int(time.time())}'

            def make_compose_params(task_ref: str) -> Dict:
                return {
                    'title': compose_title,
                    'worker': worker_id,
                    'task': task_ref,
                    'instructions': [
                        {
                            'id': str(uuid.uuid4()),
                            'func_name': 'park',
                            'args': final_args,
                        }
                    ],
                    'priority': self.priority,
                }

            self.get_logger().info(
                f'Compose park job: task_ref={resolved_task_ref}, task_name={resolved_task_name or "-"}, '
                f'task_source={task_source}, configured_task={_as_text(self.task_name) or "-"}, '
                f'worker={self.worker_name}({worker_id}), resource={resource_name}({resolved_resource_value}), '
                f'resource_source={resource_source or "-"}, '
                f'args={final_args}'
            )

            if goal_handle.is_cancel_requested:
                result.success = False
                result.message = 'Cancelled'
                goal_handle.canceled()
                return result

            feedback.status = 'Sending req_compose_job'
            feedback.progress = 0.6
            goal_handle.publish_feedback(feedback)

            compose_resp = self._compose_job_with_retry(
                client=client,
                make_compose_params=make_compose_params,
                task_ref=resolved_task_ref,
                fallback_task_name=resolved_task_name,
                goal_handle=goal_handle,
                feedback=feedback,
            )

            self.get_logger().info(f'Compose success. used_args={final_args}')

            payload = compose_resp.get('payload') or {}
            report_id = payload.get('id') or payload.get('_id') or payload.get('report_id')
            compose_message = (
                f'Job composed successfully. report_id={report_id}'
                if report_id
                else 'Job composed successfully'
            )

            if not self.wait_for_idle:
                result.success = True
                result.message = compose_message
                feedback.status = 'Park job composed'
                feedback.progress = 1.0
                goal_handle.publish_feedback(feedback)
                goal_handle.succeed()
                self.get_logger().info(result.message)
                return result

            feedback.status = 'Park job composed, waiting execution status'
            feedback.progress = 0.7
            goal_handle.publish_feedback(feedback)

            wait_start = time.time()
            poll_interval = max(0.2, self.idle_poll_interval)
            seen_non_idle = False
            last_status = ''
            last_status_p = ''
            last_poll_error = ''
            last_report_status = ''
            worker_poll_error_count = 0
            report_poll_error_count = 0
            report_finished = not bool(report_id)

            while rclpy.ok():
                if goal_handle.is_cancel_requested:
                    result.success = False
                    result.message = 'Cancelled'
                    goal_handle.canceled()
                    return result

                elapsed = time.time() - wait_start

                if report_id and not report_finished:
                    try:
                        report_payload = client.get_report(str(report_id))
                        last_report_status = str(report_payload.get('status', '')).strip().lower()
                        report_poll_error_count = 0

                        if self._is_report_success(last_report_status):
                            if self.finish_on_report_success:
                                result.success = True
                                result.message = park_success_message or (
                                    f'{compose_message}, report finished (status={last_report_status})'
                                )
                                feedback.status = f'Report finished ({last_report_status})'
                                feedback.progress = 1.0
                                goal_handle.publish_feedback(feedback)
                                goal_handle.succeed()
                                self.get_logger().info(result.message)
                                return result
                            report_finished = True
                            feedback.status = f'Report finished ({last_report_status}), checking worker idle'
                            feedback.progress = 0.82
                            goal_handle.publish_feedback(feedback)
                            continue

                        if self._is_report_failure(last_report_status):
                            result.success = False
                            fallback_failure = (
                                f'Park report failed (status={last_report_status})'
                            )
                            result.message = park_failure_message or fallback_failure
                            if park_failure_message:
                                self.get_logger().error(fallback_failure)
                            feedback.status = f'Report failed ({last_report_status})'
                            feedback.progress = 1.0
                            goal_handle.publish_feedback(feedback)
                            goal_handle.abort()
                            self.get_logger().error(result.message)
                            return result

                        feedback.status = (
                            f'Waiting report completion (status={last_report_status or "-"})'
                        )
                        if self.idle_wait_timeout > 0.0:
                            ratio = min(elapsed / self.idle_wait_timeout, 1.0)
                            feedback.progress = 0.7 + (0.12 * ratio)
                        else:
                            feedback.progress = 0.78
                        goal_handle.publish_feedback(feedback)
                    except Exception as report_exc:
                        report_poll_error_count += 1
                        last_poll_error = str(report_exc)
                        if self._is_socket_closed_error(last_poll_error):
                            self._try_reconnect_client(client, 'park report polling')
                        if report_poll_error_count % 5 == 0:
                            self.get_logger().warning(
                                f'Report poll unstable while waiting park completion '
                                f'(count={report_poll_error_count}, last_error={last_poll_error})'
                            )
                        feedback.status = (
                            f'Waiting report completion (poll error: {last_poll_error})'
                        )
                        if self.idle_wait_timeout > 0.0:
                            ratio = min(elapsed / self.idle_wait_timeout, 1.0)
                            feedback.progress = 0.7 + (0.12 * ratio)
                        else:
                            feedback.progress = 0.78
                        goal_handle.publish_feedback(feedback)
                else:
                    worker_payload, worker_source, worker_error = self._get_worker_payload_prefer_topic(
                        client=client,
                        allow_api_fallback=self.worker_state_allow_api_fallback,
                    )

                    if not isinstance(worker_payload, dict):
                        worker_poll_error_count += 1
                        last_poll_error = worker_error or 'worker payload unavailable'
                        if worker_poll_error_count % 5 == 0:
                            self.get_logger().warning(
                                f'Worker poll unstable while waiting park completion '
                                f'(count={worker_poll_error_count}, last_error={last_poll_error})'
                            )
                        if self._is_socket_closed_error(last_poll_error):
                            self._try_reconnect_client(client, 'park worker polling')
                        feedback.status = f'Waiting worker idle (poll error: {last_poll_error})'
                    else:
                        worker_poll_error_count = 0
                        last_status = str(worker_payload.get('status', '')).strip().lower()
                        last_status_p = str(worker_payload.get('status_p', '')).strip().lower()
                        is_idle = self._is_idle_worker(worker_payload)
                        if not is_idle:
                            seen_non_idle = True

                        can_complete = is_idle and (
                            (not self.require_non_idle_before_success) or seen_non_idle
                        )
                        if can_complete:
                            result.success = True
                            if last_report_status:
                                result.message = park_success_message or (
                                    f'{compose_message}, report_status={last_report_status}, worker is idle'
                                )
                            else:
                                result.message = park_success_message or (
                                    f'{compose_message}, worker is idle'
                                )
                            feedback.status = 'Worker idle'
                            feedback.progress = 1.0
                            goal_handle.publish_feedback(feedback)
                            goal_handle.succeed()
                            self.get_logger().info(result.message)
                            return result

                        if is_idle and self.require_non_idle_before_success and not seen_non_idle:
                            feedback.status = (
                                f'Waiting job start (still idle: status={last_status or "-"}, '
                                f'status_p={last_status_p or "-"}, source={worker_source})'
                            )
                        else:
                            feedback.status = (
                                f'Waiting worker idle (status={last_status or "-"}, '
                                f'status_p={last_status_p or "-"}, source={worker_source})'
                            )

                    if self.idle_wait_timeout > 0.0:
                        ratio = min(elapsed / self.idle_wait_timeout, 1.0)
                        feedback.progress = 0.82 + (0.17 * ratio)
                    else:
                        feedback.progress = 0.9
                    goal_handle.publish_feedback(feedback)

                if self.idle_wait_timeout > 0.0 and (time.time() - wait_start) >= self.idle_wait_timeout:
                    result.success = False
                    if last_poll_error:
                        fallback_failure = (
                            'Park job composed but worker idle wait timeout. '
                            f'Last worker poll error: {last_poll_error}'
                        )
                    elif report_id and not report_finished:
                        fallback_failure = (
                            'Park job composed but report completion wait timeout '
                            f'(report_status={last_report_status or "-"})'
                        )
                    else:
                        fallback_failure = (
                            'Park job composed but worker idle wait timeout '
                            f'(status={last_status or "-"}, status_p={last_status_p or "-"})'
                        )
                    result.message = park_failure_message or fallback_failure
                    if park_failure_message:
                        self.get_logger().error(fallback_failure)
                    goal_handle.abort()
                    self.get_logger().error(result.message)
                    return result

                time.sleep(poll_interval)

        except Exception as exc:
            result.success = False
            result.message = str(exc)
            self.get_logger().error(f'Park compose exception: {exc}')
            goal_handle.abort()
            return result

        finally:
            client.close()


def main(args=None):
    rclpy.init(args=args)
    node = ParkActionServer()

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
