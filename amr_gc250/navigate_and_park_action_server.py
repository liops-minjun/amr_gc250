#!/usr/bin/env python3
"""
Park Action Server (Compose Job mode)

This server does not send robot low-level park commands directly.
It creates a job through Concert API `req_compose_job`, matching UI flow.
"""

import json
import time
import uuid
from typing import Dict, Optional

import rclpy
from rclpy.action import ActionServer, CancelResponse, GoalResponse
from rclpy.callback_groups import ReentrantCallbackGroup
from rclpy.executors import MultiThreadedExecutor
from rclpy.node import Node

import websocket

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
        self.declare_parameter('task_name', 'Gocart250 Delivery2')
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
        self.declare_parameter('idle_wait_timeout', 600.0)
        self.declare_parameter('idle_poll_interval', 0.1)
        self.declare_parameter('require_non_idle_before_success', True)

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
        self.idle_wait_timeout = float(self.get_parameter('idle_wait_timeout').value)
        self.idle_poll_interval = float(self.get_parameter('idle_poll_interval').value)
        self.require_non_idle_before_success = _as_bool(
            self.get_parameter('require_non_idle_before_success').value
        )

        self._action_server = ActionServer(
            self,
            Dock,
            self.action_name,
            execute_callback=self.execute_callback,
            goal_callback=self.goal_callback,
            cancel_callback=self.cancel_callback,
            callback_group=ReentrantCallbackGroup(),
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
            f'wait_for_idle={self.wait_for_idle}, idle_wait_timeout={self.idle_wait_timeout}s, '
            f'require_non_idle_before_success={self.require_non_idle_before_success}'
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

            worker_id = client.get_worker_id(self.worker_name)
            resource_id = client.get_resource_id(resource_name)
            task_payload = client.get_task(self.task_name)
            park_action = self._pick_park_action(task_payload)
            park_arg_defaults = self._extract_action_arg_defaults(park_action)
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
                'resource': resource_id,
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
            def make_compose_params(args_dict: Dict) -> Dict:
                return {
                    'title': compose_title,
                    'worker': worker_id,
                    'task': self.task_name,
                    'instructions': [
                        {
                            'id': str(uuid.uuid4()),
                            'func_name': 'park',
                            'args': args_dict,
                        }
                    ],
                    'priority': self.priority,
                }

            self.get_logger().info(
                f'Compose park job: task={self.task_name}, '
                f'worker={self.worker_name}({worker_id}), resource={resource_name}({resource_id}), '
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

            compose_resp = client.compose_job(make_compose_params(final_args))
            if not compose_resp.get('isSuccess', False):
                error = compose_resp.get('error') or {}
                message = error.get('message') or str(error) or 'req_compose_job failed'
                result.success = False
                result.message = message
                goal_handle.abort()
                self.get_logger().error(f'Compose failed: {message}')
                return result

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
                        last_report_status = str(report_payload.get('status', '')).strip().lower()

                        if self._is_report_success(last_report_status):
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

                        if self._is_report_failure(last_report_status):
                            result.success = False
                            fallback_failure = f'Park report failed (status={last_report_status})'
                            result.message = park_failure_message or fallback_failure
                            if park_failure_message:
                                self.get_logger().error(fallback_failure)
                            goal_handle.abort()
                            self.get_logger().error(result.message)
                            return result

                        feedback.status = (
                            f'Waiting report completion (status={last_report_status or "-"})'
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
                        feedback.status = (
                            f'Waiting report completion (poll error: {last_poll_error})'
                        )
                        goal_handle.publish_feedback(feedback)

                    if self.idle_wait_timeout > 0.0 and (time.time() - wait_start) >= self.idle_wait_timeout:
                        result.success = False
                        if last_poll_error:
                            fallback_failure = (
                                'Park job composed but report wait timeout. '
                                f'Last poll error: {last_poll_error}'
                            )
                        else:
                            fallback_failure = (
                                'Park job composed but report wait timeout '
                                f'(status={last_report_status or "-"})'
                            )
                        result.message = park_failure_message or fallback_failure
                        if park_failure_message:
                            self.get_logger().error(fallback_failure)
                        goal_handle.abort()
                        self.get_logger().error(result.message)
                        return result

                    time.sleep(max(0.05, self.idle_poll_interval))

            self.get_logger().warn(
                'Compose response has no report_id. Falling back to worker-idle wait mode.'
            )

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
                    worker_payload = client.get_worker(self.worker_name)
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
                        result.message = park_success_message or f'{compose_message}, worker is idle'
                        feedback.status = 'Worker idle'
                        feedback.progress = 1.0
                        goal_handle.publish_feedback(feedback)
                        goal_handle.succeed()
                        self.get_logger().info(result.message)
                        return result

                    if is_idle and self.require_non_idle_before_success and not seen_non_idle:
                        feedback.status = (
                            f'Waiting job start (still idle: status={last_status or "-"}, '
                            f'status_p={last_status_p or "-"})'
                        )
                    else:
                        feedback.status = (
                            f'Waiting worker idle (status={last_status or "-"}, '
                            f'status_p={last_status_p or "-"})'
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
                    feedback.status = f'Waiting worker idle (poll error: {last_poll_error})'
                    goal_handle.publish_feedback(feedback)

                if self.idle_wait_timeout > 0.0 and (time.time() - wait_start) >= self.idle_wait_timeout:
                    result.success = False
                    if last_poll_error:
                        fallback_failure = (
                            f'Park job composed but idle wait timeout. '
                            f'Last poll error: {last_poll_error}'
                        )
                    else:
                        if self.require_non_idle_before_success and not seen_non_idle:
                            fallback_failure = (
                                f'Park job composed but worker never left idle '
                                f'(status={last_status or "-"}, status_p={last_status_p or "-"})'
                            )
                        else:
                            fallback_failure = (
                                f'Park job composed but idle wait timeout '
                                f'(status={last_status or "-"}, status_p={last_status_p or "-"})'
                            )
                    result.message = park_failure_message or fallback_failure
                    if park_failure_message:
                        self.get_logger().error(fallback_failure)
                    goal_handle.abort()
                    self.get_logger().error(result.message)
                    return result

                time.sleep(max(0.05, self.idle_poll_interval))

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
