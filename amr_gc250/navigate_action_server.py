#!/usr/bin/env python3
"""
Move Action Server - Navigate to waypoint using FMS
"""

import rclpy
from rclpy.node import Node
from rclpy.action import ActionServer, CancelResponse, GoalResponse
from rclpy.callback_groups import ReentrantCallbackGroup
from rclpy.executors import MultiThreadedExecutor
import uuid

from navigation_interfaces.action import NavigateToWaypoint
from amr_gc250.fms_client import FMSClient

import asyncio
from typing import Optional


class MoveActionServer(Node):
    """Action Server for Move command"""

    def __init__(self):
        super().__init__('move_action_server')

        # Declare parameters
        self.declare_parameter('robot_ip', '192.168.0.181')
        self.declare_parameter('robot_port', 10900)
        self.declare_parameter('concert_ip', '192.168.0.134')
        self.declare_parameter('concert_port', 20002)
        self.declare_parameter('map_id', '')
        self.declare_parameter('login_id', 'Gocart250_v3_10')
        self.declare_parameter('login_pwd', '')
        self.declare_parameter('api_key', '')
        self.declare_parameter('action_name', '')

        # Default waypoint
        self.declare_parameter('default_waypoint', 'CNC_Dock_approach')

        # Move parameters
        self.declare_parameter('move_speed', 1.0)
        self.declare_parameter('move_accel', 0.7)
        self.declare_parameter('move_rspeed', 0.5)
        self.declare_parameter('move_raccel', 0.5)
        self.declare_parameter('move_stop_distance', 1.0)
        self.declare_parameter('move_avoidance', 'active')
        self.declare_parameter('move_tolerance_radius', 0.1)
        self.declare_parameter('move_tolerance_max_trial', 3)
        self.declare_parameter('move_tolerance_timeout', 10.0)
        self.declare_parameter('move_just_in_goal', True)
        self.declare_parameter('move_seamless', False)
        self.declare_parameter('move_direction', '')
        self.declare_parameter('move_result_timeout', 300.0)

        # Get parameters
        self.robot_ip = self.get_parameter('robot_ip').value
        self.robot_port = self.get_parameter('robot_port').value
        self.concert_ip = self.get_parameter('concert_ip').value
        self.concert_port = self.get_parameter('concert_port').value
        self.map_id = str(self.get_parameter('map_id').value).strip()
        self.login_id = self.get_parameter('login_id').value
        self.login_pwd = self.get_parameter('login_pwd').value
        self.api_key = self.get_parameter('api_key').value
        configured_action_name = str(self.get_parameter('action_name').value).strip()
        if configured_action_name:
            self.action_name = (
                configured_action_name
                if configured_action_name.startswith('/')
                else f'/{configured_action_name}'
            )
        else:
            self.action_name = '/navigate'

        self.default_waypoint = self.get_parameter('default_waypoint').value

        self.move_speed = self.get_parameter('move_speed').value
        self.move_accel = self.get_parameter('move_accel').value
        self.move_rspeed = self.get_parameter('move_rspeed').value
        self.move_raccel = self.get_parameter('move_raccel').value
        self.move_stop_distance = self.get_parameter('move_stop_distance').value
        self.move_avoidance = self.get_parameter('move_avoidance').value
        self.move_tolerance_radius = self.get_parameter('move_tolerance_radius').value
        self.move_tolerance_max_trial = self.get_parameter('move_tolerance_max_trial').value
        self.move_tolerance_timeout = self.get_parameter('move_tolerance_timeout').value
        self.move_just_in_goal = self._as_bool(self.get_parameter('move_just_in_goal').value)
        self.move_seamless = self._as_bool(self.get_parameter('move_seamless').value)
        self.move_direction = str(self.get_parameter('move_direction').value).strip().lower()
        self.move_result_timeout = self.get_parameter('move_result_timeout').value

        # Create action server
        self._action_server = ActionServer(
            self,
            NavigateToWaypoint,
            self.action_name,
            execute_callback=self.execute_callback,
            goal_callback=self.goal_callback,
            cancel_callback=self.cancel_callback,
            callback_group=ReentrantCallbackGroup()
        )

        self.fms_client: Optional[FMSClient] = None
        self._current_goal_handle = None

        self.get_logger().info(
            f'Move Action Server started. '
            f'Robot: {self.robot_ip}:{self.robot_port}, '
            f'Default waypoint: {self.default_waypoint}, '
            f'Action: {self.action_name}'
        )

    def goal_callback(self, goal_request):
        """Accept or reject goal"""
        self.get_logger().info(f'Received move goal: waypoint={goal_request.waypoint_name}')
        return GoalResponse.ACCEPT

    def cancel_callback(self, goal_handle):
        """Accept cancel request"""
        self.get_logger().info('Received cancel request')
        return CancelResponse.ACCEPT

    async def execute_callback(self, goal_handle):
        """Execute move action"""
        self._current_goal_handle = goal_handle
        result = NavigateToWaypoint.Result()

        goal_request = goal_handle.request
        requested_waypoint_name = (goal_request.waypoint_name or '').strip()
        waypoint_name = requested_waypoint_name
        if not waypoint_name:
            waypoint_name = self.default_waypoint
        speed = float(self.move_speed)
        accel = float(self.move_accel)
        rspeed = float(self.move_rspeed)
        raccel = float(self.move_raccel)
        stop_distance = float(self.move_stop_distance)
        avoidance = self._goal_or_default_str('', self.move_avoidance, {'active', 'passive'})
        tolerance_radius = float(self.move_tolerance_radius)
        tolerance_max_trial = int(self.move_tolerance_max_trial)
        tolerance_timeout = float(self.move_tolerance_timeout)
        just_in_goal = bool(self.move_just_in_goal)
        seamless = bool(self.move_seamless)
        direction = self._goal_or_default_str('', self.move_direction, {'forward', 'backward'})
        result_timeout = float(self.move_result_timeout)

        effective_map_id = self.map_id

        result.requested_waypoint_name = requested_waypoint_name

        self.get_logger().info(f'Executing move to waypoint: {waypoint_name}')
        self.get_logger().info(
            f'Using move params: speed={speed}, accel={accel}, '
            f'rspeed={rspeed}, raccel={raccel}, stop_distance={stop_distance}, '
            f'avoidance={avoidance}, tolerance_radius={tolerance_radius}, '
            f'tolerance_max_trial={tolerance_max_trial}, tolerance_timeout={tolerance_timeout}, '
            f'just_in_goal={just_in_goal}, seamless={seamless}, '
            f'direction={direction or "-"}, result_timeout={result_timeout}'
        )
        self.get_logger().info(f'Concert: {self.concert_ip}:{self.concert_port}, map_id: {self.map_id or "auto"}')
        self.get_logger().info(f'API key: {self.api_key[:20]}...')

        # Create FMS client
        self.fms_client = FMSClient(
            robot_ip=self.robot_ip,
            robot_port=self.robot_port,
            concert_ip=self.concert_ip,
            concert_port=self.concert_port,
            login_id=self.login_id,
            login_pwd=self.login_pwd,
            api_key=self.api_key
        )

        try:
            # Get waypoint pose from Concert API
            feedback_msg = NavigateToWaypoint.Feedback()
            feedback_msg.status = 'Getting waypoint pose...'
            feedback_msg.progress = 0.1
            goal_handle.publish_feedback(feedback_msg)

            if not effective_map_id:
                feedback_msg.status = 'Resolving current map id...'
                feedback_msg.progress = 0.12
                goal_handle.publish_feedback(feedback_msg)
                resolved_map_id = await self.fms_client.get_current_map_id(self.login_id)
                if resolved_map_id:
                    effective_map_id = resolved_map_id
                    self.get_logger().info(f'Auto-resolved map_id from worker({self.login_id}): {effective_map_id}')
                else:
                    self.get_logger().warning(
                        f'Failed to auto-resolve map_id from worker({self.login_id}), '
                        'trying resource lookup without map filter.'
                    )

            try:
                self.get_logger().info('Calling get_waypoint_pose...')
                pose = await self.fms_client.get_waypoint_pose(waypoint_name, effective_map_id)
                self.get_logger().info(f'get_waypoint_pose returned: {pose}')
            except Exception as e:
                self.get_logger().error(f'get_waypoint_pose exception: {e}')
                import traceback
                self.get_logger().error(traceback.format_exc())
                pose = None

            if pose is None:
                result.success = False
                result.message = f'Failed to get waypoint pose: {waypoint_name}'
                self.get_logger().error(result.message)
                goal_handle.abort()
                return result

            self.get_logger().info(
                f'Waypoint pose: x={pose["x"]}, y={pose["y"]}, theta={pose["theta"]}'
            )

            # Connect to robot
            feedback_msg.status = 'Connecting to robot...'
            feedback_msg.progress = 0.2
            goal_handle.publish_feedback(feedback_msg)

            if not await self.fms_client.connect_robot():
                result.success = False
                result.message = 'Failed to connect to robot'
                self.get_logger().error(result.message)
                goal_handle.abort()
                return result

            # Send move command
            feedback_msg.status = 'Sending move command...'
            feedback_msg.progress = 0.3
            goal_handle.publish_feedback(feedback_msg)

            move_uuid = f'move_action_{uuid.uuid4().hex[:8]}'
            send_ok = await self.fms_client.send_move_ext_waypoint(
                pose=pose,
                speed=speed,
                accel=accel,
                rspeed=rspeed,
                raccel=raccel,
                stop_distance=stop_distance,
                avoidance=avoidance,
                tolerance_radius=tolerance_radius,
                tolerance_max_trial=tolerance_max_trial,
                tolerance_timeout=tolerance_timeout,
                just_in_goal=just_in_goal,
                seamless=seamless,
                direction=direction or None,
                uuid=move_uuid
            )
            if not send_ok:
                result.success = False
                result.message = 'Failed to send move command'
                self.get_logger().error(result.message)
                goal_handle.abort()
                return result

            # Wait for result with feedback
            def feedback_cb(status, seq):
                if goal_handle.is_cancel_requested:
                    return
                feedback_msg.status = status
                feedback_msg.progress = min(0.3 + (seq * 0.01), 0.95)
                goal_handle.publish_feedback(feedback_msg)

            feedback_msg.status = 'Moving...'
            feedback_msg.progress = 0.4
            goal_handle.publish_feedback(feedback_msg)

            success, message = await self.fms_client.wait_for_move_result(
                uuid=move_uuid,
                timeout=result_timeout,
                feedback_callback=feedback_cb
            )

            # Check for cancel
            if goal_handle.is_cancel_requested:
                await self.fms_client.send_stop()
                result.success = False
                result.message = 'Move cancelled'
                goal_handle.canceled()
                return result

            result.success = success
            result.message = message

            if success:
                feedback_msg.status = 'Completed'
                feedback_msg.progress = 1.0
                goal_handle.publish_feedback(feedback_msg)
                goal_handle.succeed()
                self.get_logger().info('Move completed successfully')
            else:
                goal_handle.abort()
                self.get_logger().error(f'Move failed: {message}')

        except Exception as e:
            result.success = False
            result.message = str(e)
            self.get_logger().error(f'Move exception: {e}')
            goal_handle.abort()

        finally:
            if self.fms_client:
                await self.fms_client.close_all()
                self.fms_client = None

        return result

    @staticmethod
    def _goal_or_default(goal_value: float, default_value: float) -> float:
        """Use goal value when valid (> 0), otherwise keep launch/default value."""
        try:
            value = float(goal_value)
        except (TypeError, ValueError):
            return float(default_value)
        return value if value > 0.0 else float(default_value)

    @staticmethod
    def _safe_float(value) -> float:
        try:
            return float(value)
        except (TypeError, ValueError):
            return 0.0

    @staticmethod
    def _safe_int(value) -> int:
        try:
            return int(value)
        except (TypeError, ValueError):
            return 0

    @staticmethod
    def _goal_source(goal_value: float) -> str:
        return 'goal' if goal_value > 0.0 else 'default'

    @staticmethod
    def _goal_or_default_int(goal_value: int, default_value: int) -> int:
        return int(goal_value) if int(goal_value) > 0 else int(default_value)

    @staticmethod
    def _goal_or_default_bool(goal_value: int, default_value: bool) -> bool:
        if int(goal_value) < 0:
            return bool(default_value)
        return int(goal_value) > 0

    @staticmethod
    def _goal_or_default_str(goal_value: str, default_value: str, allowed_values: set) -> str:
        value = str(goal_value).strip().lower()
        if value and value in allowed_values:
            return value
        default = str(default_value).strip().lower()
        if default in allowed_values:
            return default
        return ''

    @staticmethod
    def _as_bool(value) -> bool:
        if isinstance(value, bool):
            return value
        if isinstance(value, str):
            return value.strip().lower() in ('1', 'true', 'yes', 'y', 'on')
        return bool(value)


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
