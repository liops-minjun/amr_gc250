#!/usr/bin/env python3
"""
Navigate Action Server (Compose Job mode)

- Concert req_compose_job로 move_ext instruction 전송
- report/worker 상태를 폴링해 Action 완료 판정
- 모든 요청 실패 시 소켓 재생성(connect/login) 후 재시도
"""

import json
import threading
import time
import uuid
from typing import Dict, Optional, Tuple

import rclpy
from rclpy.action import ActionServer, CancelResponse, GoalResponse
from rclpy.callback_groups import ReentrantCallbackGroup
from rclpy.executors import MultiThreadedExecutor
from rclpy.node import Node

import websocket
from std_msgs.msg import String

from navigation_interfaces.action import NavigateToWaypoint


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


class ConcertComposeClient:
    def __init__(self, concert_ip: str, concert_port: int, api_key: str, timeout: float):
        self._uri = f'ws://{concert_ip}:{concert_port}'
        self._api_key = api_key
        self._timeout = timeout
        self._ws = None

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

    def login(self) -> None:
        if not self._api_key:
            raise RuntimeError('api_key is empty')

        resp = self._request('req_login_api', {'apikey': self._api_key}, timeout=10.0)
        if not resp.get('isSuccess', False):
            raise RuntimeError(f"req_login_api failed: {resp.get('error')}")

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


class MoveActionServer(Node):
    def __init__(self):
        super().__init__('move_action_server')

        # Common parameters (launch/config compatibility)
        self.declare_parameter('robot_ip', '192.168.0.181')
        self.declare_parameter('robot_port', 10900)
        self.declare_parameter('concert_ip', '192.168.0.134')
        self.declare_parameter('concert_port', 20002)
        self.declare_parameter('map_id', '')
        self.declare_parameter('login_id', 'GC250-02')
        self.declare_parameter('login_pwd', '')
        self.declare_parameter('api_key', '')
        self.declare_parameter('action_name', '')

        # Compose-job parameters
        self.declare_parameter('task_name', 'MOMA_liops')
        self.declare_parameter('worker_name', '')
        self.declare_parameter('default_waypoint', 'CNC_Dock_approach')

        # Move parameters (defaults)
        self.declare_parameter('move_speed', 1.0)
        self.declare_parameter('move_accel', 0.7)
        self.declare_parameter('move_rspeed', 20.0)
        self.declare_parameter('move_raccel', 40.0)
        self.declare_parameter('move_stop_distance', 0.5)
        self.declare_parameter('move_avoidance', 'active')
        self.declare_parameter('move_tolerance_radius', 0.5)
        self.declare_parameter('move_tolerance_max_trial', 3)
        self.declare_parameter('move_tolerance_timeout', 10.0)
        self.declare_parameter('move_just_in_goal', False)
        self.declare_parameter('move_seamless', True)
        self.declare_parameter('move_direction', 'forward')
        self.declare_parameter('move_result_timeout', 300.0)

        # compose/wait behavior
        self.declare_parameter('priority', -1)
        self.declare_parameter('title_prefix', 'move_action')
        self.declare_parameter('request_timeout', 10.0)
        self.declare_parameter('wait_for_idle', True)
        self.declare_parameter('finish_on_report_success', True)
        self.declare_parameter('idle_wait_timeout', 600.0)
        self.declare_parameter('idle_poll_interval', 0.1)
        self.declare_parameter('require_non_idle_before_success', False)
        self.declare_parameter('worker_state_topic', 'worker_state')
        self.declare_parameter('worker_state_stale_sec', 3.0)
        self.declare_parameter('worker_state_wait_timeout', 8.0)
        self.declare_parameter('location_topic', 'agent_location')
        self.declare_parameter('location_stale_sec', 5.0)
        self.declare_parameter('location_wait_timeout', 10.0)
        self.declare_parameter('location_poll_interval', 0.2)
        self.declare_parameter('retry_interval', 0.4)

        self.concert_ip = self.get_parameter('concert_ip').value
        self.concert_port = _as_int(self.get_parameter('concert_port').value)
        self.login_id = self.get_parameter('login_id').value
        self.api_key = self.get_parameter('api_key').value

        configured_action_name = _as_text(self.get_parameter('action_name').value)
        if configured_action_name:
            self.action_name = (
                configured_action_name
                if configured_action_name.startswith('/')
                else f'/{configured_action_name}'
            )
        else:
            self.action_name = '/navigate'

        self.task_name = self.get_parameter('task_name').value
        worker_name_param = self.get_parameter('worker_name').value
        self.worker_name = worker_name_param if worker_name_param else self.login_id
        self.default_waypoint = self.get_parameter('default_waypoint').value

        self.move_speed = float(self.get_parameter('move_speed').value)
        self.move_accel = float(self.get_parameter('move_accel').value)
        self.move_rspeed = float(self.get_parameter('move_rspeed').value)
        self.move_raccel = float(self.get_parameter('move_raccel').value)
        self.move_stop_distance = float(self.get_parameter('move_stop_distance').value)
        self.move_avoidance = _as_text(self.get_parameter('move_avoidance').value).lower() or 'active'
        self.move_tolerance_radius = float(self.get_parameter('move_tolerance_radius').value)
        self.move_tolerance_max_trial = _as_int(self.get_parameter('move_tolerance_max_trial').value)
        self.move_tolerance_timeout = float(self.get_parameter('move_tolerance_timeout').value)
        self.move_just_in_goal = _as_bool(self.get_parameter('move_just_in_goal').value)
        self.move_seamless = _as_bool(self.get_parameter('move_seamless').value)
        self.move_direction = _as_text(self.get_parameter('move_direction').value).lower()
        self.move_result_timeout = float(self.get_parameter('move_result_timeout').value)

        self.priority = _as_int(self.get_parameter('priority').value)
        self.title_prefix = self.get_parameter('title_prefix').value
        self.request_timeout = float(self.get_parameter('request_timeout').value)
        self.wait_for_idle = _as_bool(self.get_parameter('wait_for_idle').value)
        self.finish_on_report_success = _as_bool(self.get_parameter('finish_on_report_success').value)
        self.idle_wait_timeout = float(self.get_parameter('idle_wait_timeout').value)
        self.idle_poll_interval = float(self.get_parameter('idle_poll_interval').value)
        self.require_non_idle_before_success = _as_bool(
            self.get_parameter('require_non_idle_before_success').value
        )
        self.worker_state_topic = _as_text(self.get_parameter('worker_state_topic').value) or 'worker_state'
        self.worker_state_stale_sec = float(self.get_parameter('worker_state_stale_sec').value)
        if self.worker_state_stale_sec <= 0.0:
            self.worker_state_stale_sec = 3.0
        self.worker_state_wait_timeout = float(self.get_parameter('worker_state_wait_timeout').value)
        if self.worker_state_wait_timeout <= 0.0:
            self.worker_state_wait_timeout = 8.0
        self.location_topic = _as_text(self.get_parameter('location_topic').value) or 'agent_location'
        self.location_stale_sec = float(self.get_parameter('location_stale_sec').value)
        if self.location_stale_sec <= 0.0:
            self.location_stale_sec = 5.0
        self.location_wait_timeout = float(self.get_parameter('location_wait_timeout').value)
        if self.location_wait_timeout <= 0.0:
            self.location_wait_timeout = 10.0
        self.location_poll_interval = float(self.get_parameter('location_poll_interval').value)
        if self.location_poll_interval <= 0.0:
            self.location_poll_interval = 0.2
        self.retry_interval = float(self.get_parameter('retry_interval').value)
        if self.retry_interval <= 0.0:
            self.retry_interval = 0.4

        self._action_server = ActionServer(
            self,
            NavigateToWaypoint,
            self.action_name,
            execute_callback=self.execute_callback,
            goal_callback=self.goal_callback,
            cancel_callback=self.cancel_callback,
            callback_group=ReentrantCallbackGroup(),
        )

        self._worker_state_lock = threading.Lock()
        self._worker_state_event = threading.Event()
        self._latest_worker_payload: Optional[Dict] = None
        self._latest_worker_stamp: float = 0.0
        self._worker_state_sub = self.create_subscription(
            String,
            self.worker_state_topic,
            self._on_worker_state,
            10,
        )
        self._location_lock = threading.Lock()
        self._location_event = threading.Event()
        self._latest_location_name: str = ''
        self._latest_location_stamp: float = 0.0
        self._location_sub = self.create_subscription(
            String,
            self.location_topic,
            self._on_location_state,
            10,
        )

        self.get_logger().info(
            f'Move Action Server started (compose mode). concert={self.concert_ip}:{self.concert_port}, '
            f'action={self.action_name}'
        )
        self.get_logger().info(
            f'Defaults: task={self.task_name}, worker={self.worker_name}, waypoint={self.default_waypoint}, '
            f'speed={self.move_speed}, accel={self.move_accel}, rspeed={self.move_rspeed}, '
            f'raccel={self.move_raccel}, stop_distance={self.move_stop_distance}, '
            f'avoidance={self.move_avoidance}, tolerance_radius={self.move_tolerance_radius}, '
            f'tolerance_max_trial={self.move_tolerance_max_trial}, '
            f'tolerance_timeout={self.move_tolerance_timeout}, just_in_goal={self.move_just_in_goal}, '
            f'seamless={self.move_seamless}, direction={self.move_direction or "-"}, '
            f'result_timeout={self.move_result_timeout}, wait_for_idle={self.wait_for_idle}, '
            f'finish_on_report_success={self.finish_on_report_success}'
        )

    def goal_callback(self, goal_request):
        waypoint_name = (goal_request.waypoint_name or self.default_waypoint).strip()
        self.get_logger().info(f'Received move goal: waypoint={waypoint_name}')
        return GoalResponse.ACCEPT

    def cancel_callback(self, goal_handle):
        self.get_logger().info('Received move cancel request')
        return CancelResponse.ACCEPT

    @staticmethod
    def _extract_action_arg_defaults(task_action: Dict) -> Dict[str, object]:
        defaults: Dict[str, object] = {}
        for arg in (task_action.get('args') or []):
            if not isinstance(arg, dict):
                continue
            key = _as_text(arg.get('key'))
            if not key:
                continue
            value = arg.get('value')
            if value is not None:
                defaults[key] = value
                continue
            value_alias = arg.get('value_alias')
            if isinstance(value_alias, dict) and value_alias.get('value') is not None:
                defaults[key] = value_alias.get('value')
                continue
            default_obj = arg.get('default')
            if isinstance(default_obj, dict) and 'value' in default_obj:
                defaults[key] = default_obj.get('value')
                continue
            if default_obj is not None:
                defaults[key] = default_obj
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
    def _pick_move_action(task_payload: Dict) -> Tuple[Dict, str]:
        actions = task_payload.get('actions') or []
        for action in actions:
            if action.get('func_name') == 'move_ext':
                return action, 'move_ext'
        for action in actions:
            if action.get('func_name') == 'move':
                return action, 'move'
        raise RuntimeError('No move_ext/move action found in task')

    @staticmethod
    def _is_idle_worker(worker_payload: Dict) -> bool:
        status = _as_text(worker_payload.get('status')).lower()
        status_p = _as_text(worker_payload.get('status_p')).lower()
        return status == 'idle' or status_p == 'idle'

    @staticmethod
    def _is_report_success(status: str) -> bool:
        normalized = _as_text(status).lower()
        return normalized in ('finished', 'done', 'success', 'succeeded')

    @staticmethod
    def _is_report_failure(status: str) -> bool:
        normalized = _as_text(status).lower()
        return normalized in ('cancel', 'canceled', 'cancelled', 'abort', 'aborted', 'fail', 'failed', 'failure', 'error')

    @staticmethod
    def _extract_report_status(report_payload: Dict) -> str:
        if isinstance(report_payload, dict):
            result_obj = report_payload.get('result')
            if isinstance(result_obj, dict):
                nested = _as_text(result_obj.get('status')).lower()
                if nested:
                    return nested
            return _as_text(report_payload.get('status')).lower()
        return ''

    @staticmethod
    def _normalize_name(value: str) -> str:
        text = _as_text(value).lower()
        return ''.join(ch for ch in text if ch.isalnum())

    @staticmethod
    def _is_invalid_task_error(exc: Exception) -> bool:
        text = _as_text(exc).lower()
        return 'invalid task name' in text or 'task not found' in text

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
        expected = {_as_text(self.worker_name), _as_text(self.login_id)}
        if worker_name and expected and worker_name not in expected:
            return
        if login_id and expected and login_id not in expected:
            return

        with self._worker_state_lock:
            self._latest_worker_payload = payload
            self._latest_worker_stamp = time.time()
        self._worker_state_event.set()

    def _on_location_state(self, msg: String) -> None:
        location_name = _as_text(msg.data)
        if not location_name:
            return
        with self._location_lock:
            self._latest_location_name = location_name
            self._latest_location_stamp = time.time()
        self._location_event.set()

    def _get_topic_worker_payload(self, max_age_sec: Optional[float] = None) -> Optional[Dict]:
        with self._worker_state_lock:
            payload = self._latest_worker_payload
            stamp = self._latest_worker_stamp
        if not isinstance(payload, dict):
            return None
        if max_age_sec is not None and max_age_sec > 0.0:
            if (time.time() - stamp) > max_age_sec:
                return None
        return dict(payload)

    def _wait_topic_worker_payload(self, timeout_sec: float) -> Optional[Dict]:
        deadline = time.time() + max(0.1, timeout_sec)
        while rclpy.ok() and time.time() < deadline:
            payload = self._get_topic_worker_payload(max_age_sec=self.worker_state_stale_sec)
            if payload:
                return payload
            remain = max(0.01, deadline - time.time())
            self._worker_state_event.wait(timeout=min(0.2, remain))
            self._worker_state_event.clear()
        return None

    def _get_topic_location(self, max_age_sec: Optional[float] = None) -> Optional[str]:
        with self._location_lock:
            location_name = self._latest_location_name
            stamp = self._latest_location_stamp
        if not location_name:
            return None
        if max_age_sec is not None and max_age_sec > 0.0:
            if (time.time() - stamp) > max_age_sec:
                return None
        return location_name

    def _ensure_target_location(
        self,
        goal_handle,
        feedback: NavigateToWaypoint.Feedback,
        expected_name: str,
        progress_floor: float = 0.9,
    ) -> Optional[str]:
        expected = _as_text(expected_name)
        if not expected:
            return None
        expected_norm = self._normalize_name(expected)
        if not expected_norm:
            return None

        deadline = time.time() + self.location_wait_timeout
        last_location = ''
        while rclpy.ok() and time.time() < deadline:
            if goal_handle.is_cancel_requested:
                return 'Cancelled'
            current = self._get_topic_location(max_age_sec=self.location_stale_sec)
            if current:
                last_location = current
                if self._normalize_name(current) == expected_norm:
                    return None
            feedback.status = (
                f'Verifying final location (expected={expected}, current={last_location or "-"})'
            )
            elapsed = max(0.0, time.time() - (deadline - self.location_wait_timeout))
            ratio = min(elapsed / max(self.location_wait_timeout, 0.1), 1.0)
            feedback.progress = progress_floor + (0.09 * ratio)
            goal_handle.publish_feedback(feedback)
            remain = max(0.01, deadline - time.time())
            self._location_event.wait(timeout=min(self.location_poll_interval, remain))
            self._location_event.clear()

        if last_location:
            return (
                f'Navigate finished but location mismatch: expected={expected}, current={last_location}'
            )
        return (
            f'Navigate finished but no fresh location from topic "{self.location_topic}"'
        )

    def _retry_until_success(
        self,
        label: str,
        callback,
        goal_handle,
        feedback: NavigateToWaypoint.Feedback,
        progress: float,
        reconnect_client: Optional[ConcertComposeClient] = None,
        reconnect_label: str = '',
    ):
        attempt = 0
        while rclpy.ok():
            if goal_handle.is_cancel_requested:
                raise RuntimeError('Cancelled')
            attempt += 1
            try:
                return callback()
            except Exception as exc:
                if attempt == 1 or attempt % 5 == 0:
                    self.get_logger().warning(f'{label} retry#{attempt}: {exc}')
                if reconnect_client is not None:
                    self._reconnect_client_once(
                        reconnect_client,
                        reconnect_label or f'{label} retry',
                    )
                feedback.status = f'{label} retry#{attempt}'
                feedback.progress = progress
                goal_handle.publish_feedback(feedback)
                time.sleep(self.retry_interval)
        raise RuntimeError(f'{label} interrupted')

    def _reconnect_client_once(self, client: ConcertComposeClient, label: str) -> None:
        try:
            client.close()
        except Exception:
            pass
        try:
            client.connect()
            client.login()
            self.get_logger().warning(f'{label}: websocket reconnected')
        except Exception as exc:
            self.get_logger().warning(f'{label}: reconnect failed: {exc}')

    @staticmethod
    def _connect_and_login_once(client: ConcertComposeClient) -> None:
        try:
            client.close()
        except Exception:
            pass
        client.connect()
        client.login()

    async def execute_callback(self, goal_handle):
        result = NavigateToWaypoint.Result()
        feedback = NavigateToWaypoint.Feedback()

        requested_waypoint_name = (goal_handle.request.waypoint_name or '').strip()
        waypoint_name = requested_waypoint_name or self.default_waypoint
        result.requested_waypoint_name = requested_waypoint_name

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

            self._retry_until_success(
                'connect/login',
                lambda: self._connect_and_login_once(client),
                goal_handle,
                feedback,
                0.16,
            )

            feedback.status = 'Resolving worker/waypoint/task'
            feedback.progress = 0.3
            goal_handle.publish_feedback(feedback)

            worker_payload = self._wait_topic_worker_payload(self.worker_state_wait_timeout)
            if not worker_payload:
                worker_payload = self._retry_until_success(
                    'req_get_worker',
                    lambda: client.get_worker(self.worker_name),
                    goal_handle,
                    feedback,
                    0.3,
                    reconnect_client=client,
                    reconnect_label='move req_get_worker retry',
                )
            worker_id = worker_payload.get('id') or worker_payload.get('_id')
            if not worker_id:
                worker_payload = self._retry_until_success(
                    'req_get_worker',
                    lambda: client.get_worker(self.worker_name),
                    goal_handle,
                    feedback,
                    0.3,
                    reconnect_client=client,
                    reconnect_label='move req_get_worker retry',
                )
                worker_id = worker_payload.get('id') or worker_payload.get('_id')
            if not worker_id:
                raise RuntimeError(f'Worker not found: {self.worker_name}')
            worker_id = str(worker_id)

            destination_id = self._retry_until_success(
                'req_get_resource',
                lambda: client.get_resource_id(waypoint_name),
                goal_handle,
                feedback,
                0.34,
                reconnect_client=client,
                reconnect_label='move req_get_resource retry',
            )
            task_payload = self._retry_until_success(
                'req_get_task',
                lambda: client.get_task(self.task_name),
                goal_handle,
                feedback,
                0.38,
                reconnect_client=client,
                reconnect_label='move req_get_task retry',
            )
            resolved_task_name = _as_text(task_payload.get('name')) or self.task_name
            resolved_task_ref = _as_text(task_payload.get('id') or task_payload.get('_id')) or resolved_task_name
            if not resolved_task_ref:
                raise RuntimeError('Resolved task has no id/name')

            move_action, move_func_name = self._pick_move_action(task_payload)
            move_arg_defaults = self._extract_action_arg_defaults(move_action)
            move_success_message = self._resolve_action_message(
                move_action,
                move_arg_defaults,
                ('success_message', 'success_msg', 'on_success_message'),
            )
            move_failure_message = self._resolve_action_message(
                move_action,
                move_arg_defaults,
                ('failure_message', 'failure_msg', 'on_failure_message'),
            )

            task_arg_keys = {
                arg.get('key')
                for arg in (move_action.get('args') or [])
                if isinstance(arg, dict) and arg.get('key')
            }

            final_args: Dict[str, object]
            if task_arg_keys:
                final_args = {
                    key: move_arg_defaults.get(key)
                    for key in task_arg_keys
                    if key in move_arg_defaults
                }

                def _override(aliases, value):
                    for key in aliases:
                        if key in task_arg_keys:
                            final_args[key] = value

                _override(('destination',), destination_id)
                _override(('speed',), self.move_speed)
                _override(('accel',), self.move_accel)
                _override(('rspeed',), self.move_rspeed)
                _override(('raccel',), self.move_raccel)
                _override(('tolerance_radius',), self.move_tolerance_radius)
                _override(('tolerance_max_trial',), int(self.move_tolerance_max_trial))
                _override(('tolerance_timeout',), self.move_tolerance_timeout)
                _override(('tolerance_just_in_goal',), bool(self.move_just_in_goal))
                _override(('use_active_avoidance',), self.move_avoidance == 'active')
                _override(('instruction_timeout',), self.move_result_timeout)
                _override(('avoidance_tolerance',), self.move_stop_distance)
                _override(('use_guided_avoidance',), bool(self.move_seamless))
                if self.move_direction:
                    _override(('direction',), self.move_direction)

                fallback_defaults = {
                    'delay_time_notice': -1,
                    'elapsed_time_notice': -1,
                    'use_post_angles': False,
                }
                for key, fallback_value in fallback_defaults.items():
                    if key in task_arg_keys and final_args.get(key) is None:
                        final_args[key] = fallback_value
            else:
                final_args = {'destination': destination_id}
                if move_func_name == 'move_ext':
                    final_args.update({
                        'speed': self.move_speed,
                        'accel': self.move_accel,
                        'rspeed': self.move_rspeed,
                        'raccel': self.move_raccel,
                        'tolerance_radius': self.move_tolerance_radius,
                        'tolerance_max_trial': int(self.move_tolerance_max_trial),
                        'tolerance_timeout': self.move_tolerance_timeout,
                        'tolerance_just_in_goal': bool(self.move_just_in_goal),
                        'use_active_avoidance': self.move_avoidance == 'active',
                        'instruction_timeout': self.move_result_timeout,
                        'avoidance_tolerance': self.move_stop_distance,
                        'use_guided_avoidance': bool(self.move_seamless),
                    })
                    if self.move_direction:
                        final_args['direction'] = self.move_direction

            compose_title = f'{self.title_prefix}_{int(time.time())}'

            def make_compose_params(args_dict: Dict, task_ref: str) -> Dict:
                return {
                    'title': compose_title,
                    'worker': worker_id,
                    'task': task_ref,
                    'instructions': [
                        {
                            'id': str(uuid.uuid4()),
                            'func_name': move_func_name,
                            'args': args_dict,
                        }
                    ],
                    'priority': self.priority,
                }

            compose_task_candidates = []
            for candidate in (resolved_task_name, resolved_task_ref, _as_text(self.task_name)):
                text = _as_text(candidate)
                if text and text not in compose_task_candidates:
                    compose_task_candidates.append(text)

            self.get_logger().info(
                f'Compose move job: task_ref={resolved_task_ref}, task_name={resolved_task_name}, '
                f'worker={self.worker_name}({worker_id}), '
                f'destination={waypoint_name}({destination_id}), func={move_func_name}, args={final_args}'
            )

            if goal_handle.is_cancel_requested:
                result.success = False
                result.message = 'Cancelled'
                goal_handle.canceled()
                return result

            feedback.status = 'Sending req_compose_job'
            feedback.progress = 0.6
            goal_handle.publish_feedback(feedback)

            def _compose_once():
                last_exc: Optional[Exception] = None
                for task_candidate in compose_task_candidates:
                    compose_resp_local = client.compose_job(
                        make_compose_params(final_args, task_candidate)
                    )
                    if compose_resp_local.get('isSuccess', False):
                        return compose_resp_local
                    error = compose_resp_local.get('error') or {}
                    message = error.get('message') or str(error) or 'req_compose_job failed'
                    exc = RuntimeError(message)
                    if self._is_invalid_task_error(exc):
                        self.get_logger().warning(
                            f'Compose with task={task_candidate} failed: {message}. trying next candidate'
                        )
                        last_exc = exc
                        continue
                    raise exc

                if last_exc is not None:
                    raise last_exc
                raise RuntimeError('req_compose_job failed')

            compose_resp = self._retry_until_success(
                'req_compose_job',
                _compose_once,
                goal_handle,
                feedback,
                0.6,
                reconnect_client=client,
                reconnect_label='move compose retry',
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
                feedback.status = 'Move job composed'
                feedback.progress = 1.0
                goal_handle.publish_feedback(feedback)
                goal_handle.succeed()
                self.get_logger().info(result.message)
                return result

            feedback.status = 'Move job composed, waiting execution status'
            feedback.progress = 0.7
            goal_handle.publish_feedback(feedback)

            wait_start = time.time()
            last_poll_error = ''
            last_report_status = ''

            if report_id:
                while rclpy.ok():
                    if goal_handle.is_cancel_requested:
                        result.success = False
                        result.message = 'Cancelled'
                        goal_handle.canceled()
                        return result

                    try:
                        report_payload = client.get_report(str(report_id))
                        last_report_status = self._extract_report_status(report_payload)

                        if self._is_report_success(last_report_status):
                            if self.finish_on_report_success:
                                location_error = self._ensure_target_location(
                                    goal_handle,
                                    feedback,
                                    waypoint_name,
                                )
                                if location_error:
                                    result.success = False
                                    result.message = location_error
                                    goal_handle.abort()
                                    self.get_logger().error(result.message)
                                    return result
                                result.success = True
                                result.message = move_success_message or (
                                    f'{compose_message}, report finished (status={last_report_status})'
                                )
                                feedback.status = f'Report finished ({last_report_status})'
                                feedback.progress = 1.0
                                goal_handle.publish_feedback(feedback)
                                goal_handle.succeed()
                                self.get_logger().info(result.message)
                                return result
                            break

                        if self._is_report_failure(last_report_status):
                            result.success = False
                            fallback_failure = f'Move report failed (status={last_report_status})'
                            result.message = move_failure_message or fallback_failure
                            if move_failure_message:
                                self.get_logger().error(fallback_failure)
                            goal_handle.abort()
                            self.get_logger().error(result.message)
                            return result

                        feedback.status = f'Waiting report completion (status={last_report_status or "-"})'
                        elapsed = time.time() - wait_start
                        if self.idle_wait_timeout > 0.0:
                            ratio = min(elapsed / self.idle_wait_timeout, 1.0)
                            feedback.progress = 0.7 + (0.29 * ratio)
                        else:
                            feedback.progress = 0.8
                        goal_handle.publish_feedback(feedback)
                    except Exception as poll_exc:
                        last_poll_error = str(poll_exc)
                        self._reconnect_client_once(client, 'move report polling')
                        feedback.status = f'Waiting report completion (poll error: {last_poll_error})'
                        goal_handle.publish_feedback(feedback)

                    if self.idle_wait_timeout > 0.0 and (time.time() - wait_start) >= self.idle_wait_timeout:
                        result.success = False
                        if last_poll_error:
                            fallback_failure = (
                                'Move job composed but report wait timeout. '
                                f'Last poll error: {last_poll_error}'
                            )
                        else:
                            fallback_failure = (
                                'Move job composed but report wait timeout '
                                f'(status={last_report_status or "-"})'
                            )
                        result.message = move_failure_message or fallback_failure
                        if move_failure_message:
                            self.get_logger().error(fallback_failure)
                        goal_handle.abort()
                        self.get_logger().error(result.message)
                        return result

                    time.sleep(max(0.05, self.idle_poll_interval))

            seen_non_idle = False
            last_status = ''
            last_status_p = ''

            while rclpy.ok():
                if goal_handle.is_cancel_requested:
                    result.success = False
                    result.message = 'Cancelled'
                    goal_handle.canceled()
                    return result

                try:
                    worker_payload = self._get_topic_worker_payload(max_age_sec=self.worker_state_stale_sec)
                    source = 'topic'
                    if not worker_payload:
                        worker_payload = self._retry_until_success(
                            'req_get_worker',
                            lambda: client.get_worker(self.worker_name),
                            goal_handle,
                            feedback,
                            0.82,
                            reconnect_client=client,
                            reconnect_label='move worker-idle retry',
                        )
                        source = 'api'
                    last_status = _as_text(worker_payload.get('status')).lower()
                    last_status_p = _as_text(worker_payload.get('status_p')).lower()
                    is_idle = self._is_idle_worker(worker_payload)
                    if not is_idle:
                        seen_non_idle = True

                    can_complete = is_idle and (
                        (not self.require_non_idle_before_success) or seen_non_idle
                    )
                    if can_complete:
                        location_error = self._ensure_target_location(
                            goal_handle,
                            feedback,
                            waypoint_name,
                        )
                        if location_error:
                            result.success = False
                            result.message = location_error
                            goal_handle.abort()
                            self.get_logger().error(result.message)
                            return result
                        result.success = True
                        result.message = move_success_message or f'{compose_message}, worker is idle'
                        feedback.status = 'Worker idle'
                        feedback.progress = 1.0
                        goal_handle.publish_feedback(feedback)
                        goal_handle.succeed()
                        self.get_logger().info(result.message)
                        return result

                    if is_idle and self.require_non_idle_before_success and not seen_non_idle:
                        feedback.status = (
                            f'Waiting job start (still idle: status={last_status or "-"}, '
                            f'status_p={last_status_p or "-"}, source={source})'
                        )
                    else:
                        feedback.status = (
                            f'Waiting worker idle (status={last_status or "-"}, '
                            f'status_p={last_status_p or "-"}, source={source})'
                        )
                    elapsed = time.time() - wait_start
                    if self.idle_wait_timeout > 0.0:
                        ratio = min(elapsed / self.idle_wait_timeout, 1.0)
                        feedback.progress = 0.7 + (0.29 * ratio)
                    else:
                        feedback.progress = 0.8
                    goal_handle.publish_feedback(feedback)
                except Exception as poll_exc:
                    last_poll_error = str(poll_exc)
                    self._reconnect_client_once(client, 'move worker polling')
                    feedback.status = f'Waiting worker idle (poll error: {last_poll_error})'
                    goal_handle.publish_feedback(feedback)

                if self.idle_wait_timeout > 0.0 and (time.time() - wait_start) >= self.idle_wait_timeout:
                    result.success = False
                    if last_poll_error:
                        fallback_failure = (
                            'Move job composed but idle wait timeout. '
                            f'Last poll error: {last_poll_error}'
                        )
                    else:
                        if self.require_non_idle_before_success and not seen_non_idle:
                            fallback_failure = (
                                'Move job composed but worker never left idle '
                                f'(status={last_status or "-"}, status_p={last_status_p or "-"})'
                            )
                        else:
                            fallback_failure = (
                                'Move job composed but idle wait timeout '
                                f'(status={last_status or "-"}, status_p={last_status_p or "-"})'
                            )
                    result.message = move_failure_message or fallback_failure
                    if move_failure_message:
                        self.get_logger().error(fallback_failure)
                    goal_handle.abort()
                    self.get_logger().error(result.message)
                    return result

                time.sleep(max(0.05, self.idle_poll_interval))

        except Exception as exc:
            result.success = False
            result.message = str(exc)
            self.get_logger().error(f'Move compose exception: {exc}')
            goal_handle.abort()
            return result
        finally:
            client.close()


def main(args=None):
    rclpy.init(args=args)
    node = MoveActionServer()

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
