#!/usr/bin/env python3
"""
Unpark Action Server (Compose Job mode)

This server executes unpark by composing a Concert job/instruction and waiting
for completion status, similar to park_action_server.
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

from navigation_interfaces.action import Unpark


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

    def get_worker_id(self, worker_name: str) -> str:
        payload = self.get_worker(worker_name)
        worker_id = payload.get('id') or payload.get('_id')
        if not worker_id:
            raise RuntimeError(f'Worker not found: {worker_name}')
        return str(worker_id)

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

    def get_reports(self, yyyymmdd: str) -> list[Dict]:
        resp = self._request('req_get_reports', {'yyyymmdd': yyyymmdd}, timeout=10.0)
        if not resp.get('isSuccess', False):
            raise RuntimeError(f"req_get_reports failed: {resp.get('error')}")
        payload = resp.get('payload') or []
        if not isinstance(payload, list):
            raise RuntimeError(f'Invalid reports payload type: {type(payload).__name__}')
        return payload


class UnparkActionServer(Node):
    def __init__(self):
        super().__init__('unpark_action_server')

        # Common parameters
        self.declare_parameter('concert_ip', '192.168.0.134')
        self.declare_parameter('concert_port', 20002)
        self.declare_parameter('login_id', 'GC250-02')
        self.declare_parameter('api_key', '')
        self.declare_parameter('action_name', '')

        # Compose-job parameters
        self.declare_parameter('task_name', 'Gocart250 Delivery2')
        self.declare_parameter('worker_name', '')
        self.declare_parameter('default_distance', 0.6)
        self.declare_parameter('default_direction', 'forward')
        self.declare_parameter('default_adjust_property', True)
        self.declare_parameter('default_finishing_timeout', -1)
        self.declare_parameter('priority', -1)
        self.declare_parameter('title_prefix', 'unpark_action')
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
            self.action_name = '/unpark'

        self.task_name = self.get_parameter('task_name').value
        worker_name_param = self.get_parameter('worker_name').value
        self.worker_name = worker_name_param if worker_name_param else self.login_id
        self.default_distance = float(self.get_parameter('default_distance').value)
        self.default_direction = _as_text(self.get_parameter('default_direction').value) or 'forward'
        self.default_adjust_property = _as_bool(self.get_parameter('default_adjust_property').value)
        self.default_finishing_timeout = _as_int(self.get_parameter('default_finishing_timeout').value)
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
            Unpark,
            self.action_name,
            execute_callback=self.execute_callback,
            goal_callback=self.goal_callback,
            cancel_callback=self.cancel_callback,
            callback_group=ReentrantCallbackGroup(),
        )

        self.get_logger().info(
            f'Unpark Action Server started (compose mode). concert={self.concert_ip}:{self.concert_port}, '
            f'action={self.action_name}'
        )
        self.get_logger().info(
            f'Defaults: task={self.task_name}, worker={self.worker_name}, '
            f'distance={self.default_distance}, direction={self.default_direction}, '
            f'adjust_property={self.default_adjust_property}, '
            f'finishing_timeout={self.default_finishing_timeout}, '
            f'wait_for_idle={self.wait_for_idle}, idle_wait_timeout={self.idle_wait_timeout}s, '
            f'require_non_idle_before_success={self.require_non_idle_before_success}'
        )

    def goal_callback(self, goal_request):
        distance = goal_request.distance if goal_request.distance > 0 else self.default_distance
        direction = _as_text(goal_request.direction) or self.default_direction
        if direction not in ('forward', 'backward'):
            direction = self.default_direction if self.default_direction in ('forward', 'backward') else 'forward'
        self.get_logger().info(f'Received unpark goal: distance={distance}, direction={direction}')
        return GoalResponse.ACCEPT

    def cancel_callback(self, goal_handle):
        self.get_logger().info('Received unpark cancel request')
        return CancelResponse.ACCEPT

    @staticmethod
    def _pick_unpark_action(task_payload: Dict) -> Dict:
        actions = task_payload.get('actions') or []
        for action in actions:
            if action.get('func_name') == 'unpark':
                return action
        raise RuntimeError('No unpark action found in task')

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
    def _report_sort_key(report_payload: Dict) -> str:
        # Prefer real completion time; fallback to updated/created order.
        return str(
            report_payload.get('finished_at')
            or report_payload.get('updated_at')
            or report_payload.get('created_at')
            or ''
        )

    @staticmethod
    def _extract_last_instruction_func(report_payload: Dict) -> str:
        instructions = report_payload.get('instructions') or []
        if not isinstance(instructions, list) or not instructions:
            return ''

        last = instructions[-1]
        if not isinstance(last, dict):
            return ''

        action = last.get('action') or {}
        if not isinstance(action, dict):
            return ''

        return str(action.get('func_name') or '').strip().lower()

    def _infer_now_parking_from_today_reports(
        self, client: ConcertComposeClient, worker_id: str
    ) -> tuple[Optional[bool], str]:
        yyyymmdd = time.strftime('%Y%m%d')
        reports = client.get_reports(yyyymmdd)

        finished_for_worker = [
            report
            for report in reports
            if str(report.get('worker') or '') == str(worker_id)
            and str(report.get('status') or '').strip().lower() == 'finished'
        ]
        if not finished_for_worker:
            return None, f'no finished report today (yyyymmdd={yyyymmdd})'

        latest = max(finished_for_worker, key=self._report_sort_key)
        latest_report_id = latest.get('id') or latest.get('_id')
        latest_report_title = str(latest.get('title') or '').strip()
        latest_report_finished_at = str(latest.get('finished_at') or '').strip()
        if not latest_report_id:
            return None, (
                f'latest finished report has no id '
                f'(title={latest_report_title or "-"}, finished_at={latest_report_finished_at or "-"})'
            )

        report_detail = client.get_report(str(latest_report_id))
        last_func_name = self._extract_last_instruction_func(report_detail)
        if last_func_name == 'park':
            return True, (
                f'inferred from latest finished report={latest_report_id} '
                f'(func=park, finished_at={latest_report_finished_at or "-"})'
            )
        if last_func_name == 'unpark':
            # req_get_reports visibility can be partial depending on account scope.
            # Do not force False from list inference; only use this path to assert True.
            return None, (
                f'latest visible finished report={latest_report_id} is unpark '
                f'(func=unpark, finished_at={latest_report_finished_at or "-"}), '
                'do not infer now_parking=False from reports-only view'
            )

        return None, (
            f'latest finished report={latest_report_id} func_name is unknown '
            f'({last_func_name or "-"}, title={latest_report_title or "-"})'
        )

    @staticmethod
    def _pick_first_from_dict(payload: Dict[str, object], keys) -> Optional[object]:
        for key in keys:
            if key in payload:
                return payload.get(key)
        return None

    @staticmethod
    def _normalize_key(key: str) -> str:
        return ''.join(ch for ch in str(key).lower() if ch.isalnum())

    @staticmethod
    def _bool_from_value(value) -> Optional[bool]:
        if isinstance(value, bool):
            return value
        if isinstance(value, (int, float)):
            return value != 0
        if isinstance(value, str):
            normalized = value.strip().lower()
            if normalized in ('1', 'true', 'yes', 'y', 'on'):
                return True
            if normalized in ('0', 'false', 'no', 'n', 'off'):
                return False
            return None
        return None

    @classmethod
    def _find_values_by_keys(cls, payload: object, candidate_keys) -> list[object]:
        targets = {cls._normalize_key(k) for k in candidate_keys}
        found: list[object] = []

        def walk(node: object) -> None:
            if isinstance(node, dict):
                for key, value in node.items():
                    if cls._normalize_key(key) in targets:
                        found.append(value)
                    walk(value)
                return
            if isinstance(node, list):
                for item in node:
                    walk(item)

        walk(payload)
        return found

    @classmethod
    def _resolve_flag(cls, candidates: list[object]) -> Optional[bool]:
        seen_false = False
        for value in candidates:
            parsed = cls._bool_from_value(value)
            if parsed is True:
                return True
            if parsed is False:
                seen_false = True
        if seen_false:
            return False
        return None

    @classmethod
    def _extract_charge_park_flags(cls, worker_payload: Dict) -> tuple[Optional[bool], Optional[bool]]:
        status = cls._normalize_key(_as_text(worker_payload.get('status')))
        status_p = cls._normalize_key(_as_text(worker_payload.get('status_p')))

        now_charging = cls._resolve_flag(
            cls._find_values_by_keys(
                worker_payload,
                ('now_charging', 'is_charging', 'charging', 'nowCharging', 'isCharging'),
            )
        )
        if status in ('nowcharging', 'charging') or status_p in ('nowcharging', 'charging'):
            now_charging = True

        now_parking = cls._resolve_flag(
            cls._find_values_by_keys(
                worker_payload,
                ('now_parking', 'is_parking', 'parking', 'nowParking', 'isParking'),
            )
        )
        if status in ('nowparking', 'parking') or status_p in ('nowparking', 'parking'):
            now_parking = True

        return now_charging, now_parking

    @classmethod
    def _debug_charge_park_flags(cls, worker_payload: Dict) -> Dict[str, object]:
        charge_candidates = cls._find_values_by_keys(
            worker_payload,
            ('now_charging', 'is_charging', 'charging', 'nowCharging', 'isCharging'),
        )
        park_candidates = cls._find_values_by_keys(
            worker_payload,
            ('now_parking', 'is_parking', 'parking', 'nowParking', 'isParking'),
        )

        status_raw = _as_text(worker_payload.get('status'))
        status_p_raw = _as_text(worker_payload.get('status_p'))
        status_norm = cls._normalize_key(status_raw)
        status_p_norm = cls._normalize_key(status_p_raw)

        charge_from_fields = cls._resolve_flag(charge_candidates)
        park_from_fields = cls._resolve_flag(park_candidates)

        now_charging, now_parking = cls._extract_charge_park_flags(worker_payload)

        return {
            'status_raw': status_raw,
            'status_p_raw': status_p_raw,
            'status_norm': status_norm,
            'status_p_norm': status_p_norm,
            'charge_candidates': charge_candidates,
            'park_candidates': park_candidates,
            'charge_from_fields': charge_from_fields,
            'park_from_fields': park_from_fields,
            'now_charging': now_charging,
            'now_parking': now_parking,
        }

    async def execute_callback(self, goal_handle):
        result = Unpark.Result()
        feedback = Unpark.Feedback()

        distance = goal_handle.request.distance if goal_handle.request.distance > 0 else self.default_distance
        direction = _as_text(goal_handle.request.direction) or self.default_direction
        if direction not in ('forward', 'backward'):
            direction = self.default_direction if self.default_direction in ('forward', 'backward') else 'forward'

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

            feedback.status = 'Resolving worker/task'
            feedback.progress = 0.3
            goal_handle.publish_feedback(feedback)

            worker_payload = client.get_worker(self.worker_name)
            worker_id = worker_payload.get('id') or worker_payload.get('_id')
            if not worker_id:
                raise RuntimeError(f'Worker not found: {self.worker_name}')
            worker_id = str(worker_id)

            debug_flags = self._debug_charge_park_flags(worker_payload)
            now_charging = debug_flags['now_charging']
            now_parking = debug_flags['now_parking']
            worker_status = _as_text(worker_payload.get('status')) or '-'
            worker_status_p = _as_text(worker_payload.get('status_p')) or '-'
            self.get_logger().info(
                f'Unpark short-distance check: distance={distance}, '
                f'now_charging={now_charging}, now_parking={now_parking}, '
                f'status={worker_status}, '
                f'status_p={worker_status_p}'
            )
            self.get_logger().info(
                'Unpark flag debug: '
                f'charge_candidates={debug_flags["charge_candidates"]}, '
                f'park_candidates={debug_flags["park_candidates"]}, '
                f'charge_from_fields={debug_flags["charge_from_fields"]}, '
                f'park_from_fields={debug_flags["park_from_fields"]}, '
                f'status_norm={debug_flags["status_norm"] or "-"}, '
                f'status_p_norm={debug_flags["status_p_norm"] or "-"}'
            )

            if now_parking is None:
                try:
                    inferred_now_parking, inferred_reason = self._infer_now_parking_from_today_reports(
                        client, worker_id
                    )
                    if inferred_now_parking is not None:
                        now_parking = inferred_now_parking
                    self.get_logger().info(
                        f'Unpark parking inference: now_parking={now_parking} ({inferred_reason})'
                    )
                except Exception as infer_exc:
                    self.get_logger().warning(
                        f'Unpark parking inference failed: {infer_exc}'
                    )

            if float(distance) < 0.5 and (not bool(now_charging)) and (not bool(now_parking)):
                result.success = True
                result.message = (
                    'Skipped unpark: distance<0.5 and worker is neither charging nor parking '
                    f'(now_charging={now_charging}, now_parking={now_parking}, '
                    f'status={worker_status}, status_p={worker_status_p})'
                )
                feedback.status = (
                    'Unpark skipped '
                    f'(now_charging={now_charging}, now_parking={now_parking})'
                )
                feedback.progress = 1.0
                goal_handle.publish_feedback(feedback)
                goal_handle.succeed()
                self.get_logger().info(result.message)
                return result

            task_payload = client.get_task(self.task_name)
            unpark_action = self._pick_unpark_action(task_payload)
            unpark_arg_defaults = self._extract_action_arg_defaults(unpark_action)
            unpark_success_message = self._resolve_action_message(
                unpark_action,
                unpark_arg_defaults,
                ('success_message', 'success_msg', 'on_success_message'),
            )
            unpark_failure_message = self._resolve_action_message(
                unpark_action,
                unpark_arg_defaults,
                ('failure_message', 'failure_msg', 'on_failure_message'),
            )

            raw_adjust = self._pick_first_from_dict(
                unpark_arg_defaults,
                ('adjust_property', 'adjustProperty', 'adjust'),
            )
            effective_adjust_property = (
                self.default_adjust_property
                if raw_adjust is None
                else _as_bool(raw_adjust)
            )

            raw_finishing_timeout = self._pick_first_from_dict(
                unpark_arg_defaults,
                ('finishing_timeout', 'finishing_timeout_min', 'finishing_timeout(min)'),
            )
            try:
                effective_finishing_timeout = (
                    self.default_finishing_timeout
                    if raw_finishing_timeout is None
                    else _as_int(raw_finishing_timeout)
                )
            except Exception:
                effective_finishing_timeout = self.default_finishing_timeout

            task_arg_keys = {
                arg.get('key')
                for arg in (unpark_action.get('args') or [])
                if isinstance(arg, dict) and arg.get('key')
            }

            if task_arg_keys:
                final_args = {
                    key: unpark_arg_defaults.get(key)
                    for key in task_arg_keys
                    if key in unpark_arg_defaults
                }

                def _override_aliases(aliases, value):
                    for key in aliases:
                        if key in task_arg_keys:
                            final_args[key] = value

                _override_aliases(('unpark_distance', 'distance', 'dist_meter'), distance)
                _override_aliases(('unpark_direction', 'direction'), direction)
                _override_aliases(('adjust_property', 'adjustProperty', 'adjust'), effective_adjust_property)
                _override_aliases(
                    ('finishing_timeout', 'finishing_timeout_min', 'finishing_timeout(min)'),
                    effective_finishing_timeout,
                )
                if unpark_success_message:
                    _override_aliases(
                        ('success_message', 'success_msg', 'on_success_message'),
                        unpark_success_message,
                    )
                if unpark_failure_message:
                    _override_aliases(
                        ('failure_message', 'failure_msg', 'on_failure_message'),
                        unpark_failure_message,
                    )
            else:
                final_args = {
                    'unpark_distance': distance,
                    'unpark_direction': direction,
                    'adjust_property': effective_adjust_property,
                    'finishing_timeout': effective_finishing_timeout,
                }
                if unpark_success_message:
                    final_args['success_message'] = unpark_success_message
                if unpark_failure_message:
                    final_args['failure_message'] = unpark_failure_message

            compose_title = f'{self.title_prefix}_{int(time.time())}'

            def make_compose_params(args_dict: Dict) -> Dict:
                return {
                    'title': compose_title,
                    'worker': worker_id,
                    'task': self.task_name,
                    'instructions': [
                        {
                            'id': str(uuid.uuid4()),
                            'func_name': 'unpark',
                            'args': args_dict,
                        }
                    ],
                    'priority': self.priority,
                }

            self.get_logger().info(
                f'Compose unpark job: task={self.task_name}, '
                f'worker={self.worker_name}({worker_id}), args={final_args}'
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
                feedback.status = 'Unpark job composed'
                feedback.progress = 1.0
                goal_handle.publish_feedback(feedback)
                goal_handle.succeed()
                self.get_logger().info(result.message)
                return result

            feedback.status = 'Unpark job composed, waiting execution status'
            feedback.progress = 0.7
            goal_handle.publish_feedback(feedback)

            wait_start = time.time()
            last_poll_error = ''
            last_report_status = ''

            if report_id:
                report_success_observed = False
                last_status = ''
                last_status_p = ''
                while rclpy.ok():
                    if goal_handle.is_cancel_requested:
                        result.success = False
                        result.message = 'Cancelled'
                        goal_handle.canceled()
                        return result

                    if not report_success_observed:
                        try:
                            report_payload = client.get_report(str(report_id))
                            last_report_status = str(report_payload.get('status', '')).strip().lower()

                            if self._is_report_success(last_report_status):
                                report_success_observed = True
                                last_poll_error = ''
                                self.get_logger().info(
                                    f'Unpark report finished (status={last_report_status}), '
                                    'waiting worker idle'
                                )
                            elif self._is_report_failure(last_report_status):
                                result.success = False
                                fallback_failure = f'Unpark report failed (status={last_report_status})'
                                result.message = unpark_failure_message or fallback_failure
                                if unpark_failure_message:
                                    self.get_logger().error(fallback_failure)
                                goal_handle.abort()
                                self.get_logger().error(result.message)
                                return result
                            else:
                                feedback.status = (
                                    f'Waiting report completion (status={last_report_status or "-"})'
                                )
                                elapsed = time.time() - wait_start
                                if self.idle_wait_timeout > 0.0:
                                    ratio = min(elapsed / self.idle_wait_timeout, 1.0)
                                    feedback.progress = 0.7 + (0.24 * ratio)
                                else:
                                    feedback.progress = 0.8
                                goal_handle.publish_feedback(feedback)
                        except Exception as poll_exc:
                            last_poll_error = str(poll_exc)
                            feedback.status = (
                                f'Waiting report completion (poll error: {last_poll_error})'
                            )
                            goal_handle.publish_feedback(feedback)
                    else:
                        try:
                            worker_payload = client.get_worker(self.worker_name)
                            last_status = str(worker_payload.get('status', '')).strip().lower()
                            last_status_p = str(worker_payload.get('status_p', '')).strip().lower()
                            if self._is_idle_worker(worker_payload):
                                result.success = True
                                result.message = unpark_success_message or (
                                    f'{compose_message}, report finished (status={last_report_status}), worker idle'
                                )
                                feedback.status = 'Report finished, worker idle'
                                feedback.progress = 1.0
                                goal_handle.publish_feedback(feedback)
                                goal_handle.succeed()
                                self.get_logger().info(result.message)
                                return result

                            feedback.status = (
                                f'Report finished ({last_report_status}), waiting worker idle '
                                f'(status={last_status or "-"}, status_p={last_status_p or "-"})'
                            )
                            elapsed = time.time() - wait_start
                            if self.idle_wait_timeout > 0.0:
                                ratio = min(elapsed / self.idle_wait_timeout, 1.0)
                                feedback.progress = 0.85 + (0.14 * ratio)
                            else:
                                feedback.progress = 0.9
                            goal_handle.publish_feedback(feedback)
                        except Exception as poll_exc:
                            last_poll_error = str(poll_exc)
                            feedback.status = (
                                f'Report finished, waiting worker idle (poll error: {last_poll_error})'
                            )
                            goal_handle.publish_feedback(feedback)

                    if self.idle_wait_timeout > 0.0 and (time.time() - wait_start) >= self.idle_wait_timeout:
                        result.success = False
                        if not report_success_observed:
                            if last_poll_error:
                                fallback_failure = (
                                    'Unpark job composed but report wait timeout. '
                                    f'Last poll error: {last_poll_error}'
                                )
                            else:
                                fallback_failure = (
                                    'Unpark job composed but report wait timeout '
                                    f'(status={last_report_status or "-"})'
                                )
                        else:
                            if last_poll_error:
                                fallback_failure = (
                                    'Unpark report succeeded but worker idle wait timeout. '
                                    f'Last poll error: {last_poll_error}'
                                )
                            else:
                                fallback_failure = (
                                    'Unpark report succeeded but worker never became idle '
                                    f'(status={last_status or "-"}, status_p={last_status_p or "-"})'
                                )
                        result.message = unpark_failure_message or fallback_failure
                        if unpark_failure_message:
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
                        result.message = unpark_success_message or f'{compose_message}, worker is idle'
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
                            f'Unpark job composed but idle wait timeout. '
                            f'Last poll error: {last_poll_error}'
                        )
                    else:
                        if self.require_non_idle_before_success and not seen_non_idle:
                            fallback_failure = (
                                f'Unpark job composed but worker never left idle '
                                f'(status={last_status or "-"}, status_p={last_status_p or "-"})'
                            )
                        else:
                            fallback_failure = (
                                f'Unpark job composed but idle wait timeout '
                                f'(status={last_status or "-"}, status_p={last_status_p or "-"})'
                            )
                    result.message = unpark_failure_message or fallback_failure
                    if unpark_failure_message:
                        self.get_logger().error(fallback_failure)
                    goal_handle.abort()
                    self.get_logger().error(result.message)
                    return result

                time.sleep(max(0.05, self.idle_poll_interval))

        except Exception as exc:
            result.success = False
            result.message = str(exc)
            self.get_logger().error(f'Unpark compose exception: {exc}')
            goal_handle.abort()
            return result
        finally:
            client.close()


def main(args=None):
    rclpy.init(args=args)
    node = UnparkActionServer()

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
