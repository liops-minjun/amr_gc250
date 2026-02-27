#!/usr/bin/env python3
"""
Spin Action Server - rotate in place by angle (radians)

현재 위치를 유지하고 지정 각도만큼 회전.
"""

import math
import rclpy
from rclpy.node import Node
from rclpy.action import ActionServer, CancelResponse, GoalResponse
from rclpy.callback_groups import ReentrantCallbackGroup
from rclpy.executors import MultiThreadedExecutor

from navigation_interfaces.action import Spin
from amr_gc250.fms_client import FMSClient

from typing import Optional


class SpinActionServer(Node):

    def __init__(self):
        super().__init__('spin_action_server')

        # Common parameters
        self.declare_parameter('robot_ip', '192.168.0.181')
        self.declare_parameter('robot_port', 10900)
        self.declare_parameter('login_id', 'Gocart250_v3_10')
        self.declare_parameter('login_pwd', '')
        self.declare_parameter('action_name', '')

        # Spin parameters
        self.declare_parameter('default_angle_rad', math.pi)
        self.declare_parameter('move_speed', 0.2)
        self.declare_parameter('move_accel', 0.1)
        self.declare_parameter('move_rspeed', 0.2)
        self.declare_parameter('move_raccel', 0.1)
        self.declare_parameter('move_stop_distance', 0.0)
        self.declare_parameter('move_avoidance', 'passive')
        self.declare_parameter('tolerance_radius', 0.05)

        # Get parameters
        self.robot_ip = self.get_parameter('robot_ip').value
        self.robot_port = self.get_parameter('robot_port').value
        self.login_id = self.get_parameter('login_id').value
        self.login_pwd = self.get_parameter('login_pwd').value
        configured_action_name = str(self.get_parameter('action_name').value).strip()
        if configured_action_name:
            self.action_name = (
                configured_action_name
                if configured_action_name.startswith('/')
                else f'/{configured_action_name}'
            )
        else:
            self.action_name = '/spin'

        self.default_angle_rad = self.get_parameter('default_angle_rad').value
        self.move_speed = self.get_parameter('move_speed').value
        self.move_accel = self.get_parameter('move_accel').value
        self.move_rspeed = self.get_parameter('move_rspeed').value
        self.move_raccel = self.get_parameter('move_raccel').value
        self.move_stop_distance = self.get_parameter('move_stop_distance').value
        self.move_avoidance = self.get_parameter('move_avoidance').value
        self.tolerance_radius = self.get_parameter('tolerance_radius').value

        self._action_server = ActionServer(
            self,
            Spin,
            self.action_name,
            execute_callback=self.execute_callback,
            goal_callback=self.goal_callback,
            cancel_callback=self.cancel_callback,
            callback_group=ReentrantCallbackGroup()
        )

        self.fms_client: Optional[FMSClient] = None

        self.get_logger().info(
            f'Spin Action Server started. '
            f'Robot: {self.robot_ip}:{self.robot_port}, '
            f'Default angle: {self.default_angle_rad} rad, '
            f'Action: {self.action_name}'
        )

    def goal_callback(self, goal_request):
        angle = goal_request.angle_rad if abs(goal_request.angle_rad) > 1e-6 else self.default_angle_rad
        direction = goal_request.direction if goal_request.direction else 'ccw'
        self.get_logger().info(
            f'Received spin goal: angle={angle} rad, direction={direction}'
        )
        return GoalResponse.ACCEPT

    def cancel_callback(self, goal_handle):
        self.get_logger().info('Received cancel request')
        return CancelResponse.ACCEPT

    async def execute_callback(self, goal_handle):
        result = Spin.Result()

        angle = goal_handle.request.angle_rad
        if abs(angle) < 1e-6:
            angle = self.default_angle_rad

        direction = goal_handle.request.direction
        if direction not in ('cw', 'ccw'):
            direction = 'ccw'

        self.get_logger().info(
            f'Executing spin: angle={angle} rad, direction={direction}'
        )

        self.fms_client = FMSClient(
            robot_ip=self.robot_ip,
            robot_port=self.robot_port,
            login_id=self.login_id,
            login_pwd=self.login_pwd
        )

        try:
            feedback = Spin.Feedback()
            feedback.status = 'Connecting to robot...'
            feedback.progress = 0.1
            goal_handle.publish_feedback(feedback)

            if not await self.fms_client.connect_robot():
                result.success = False
                result.message = 'Failed to connect to robot'
                self.get_logger().error(result.message)
                goal_handle.abort()
                return result

            feedback.status = 'Getting current robot pose...'
            feedback.progress = 0.2
            goal_handle.publish_feedback(feedback)

            current_pose = self.fms_client.get_robot_pose_sync(timeout=5.0)
            if current_pose is None:
                result.success = False
                result.message = 'Failed to get robot pose'
                self.get_logger().error(result.message)
                goal_handle.abort()
                return result

            theta = current_pose['theta']
            delta = angle if direction == 'ccw' else -angle
            target_theta = theta + delta

            target_pose = {
                'x': current_pose['x'],
                'y': current_pose['y'],
                'theta': target_theta,
            }

            self.get_logger().info(
                f'Spin target: x={target_pose["x"]:.4f}, '
                f'y={target_pose["y"]:.4f}, theta={target_pose["theta"]:.4f}'
            )

            if goal_handle.is_cancel_requested:
                return self._handle_cancel(goal_handle, result)

            feedback.status = f'Spinning {angle} rad {direction}...'
            feedback.progress = 0.3
            goal_handle.publish_feedback(feedback)

            self.fms_client.send_move_ext_waypoint_sync(
                pose=target_pose,
                speed=self.move_speed,
                accel=self.move_accel,
                rspeed=self.move_rspeed,
                raccel=self.move_raccel,
                stop_distance=self.move_stop_distance,
                avoidance=self.move_avoidance,
                tolerance_radius=self.tolerance_radius,
                just_in_goal=True,
                uuid='spin_1'
            )

            def move_feedback_cb(status, seq):
                if goal_handle.is_cancel_requested:
                    return
                feedback.status = f'Spin: {status}'
                feedback.progress = min(0.3 + (seq * 0.01), 0.95)
                goal_handle.publish_feedback(feedback)

            success, message = self.fms_client.wait_for_move_result_sync(
                uuid='spin_1',
                timeout=60.0,
                feedback_callback=move_feedback_cb
            )

            if goal_handle.is_cancel_requested:
                return self._handle_cancel(goal_handle, result)

            result.success = success
            result.message = message

            if success:
                feedback.status = 'Spin completed'
                feedback.progress = 1.0
                goal_handle.publish_feedback(feedback)
                goal_handle.succeed()
                self.get_logger().info('Spin completed successfully')
            else:
                goal_handle.abort()
                self.get_logger().error(f'Spin failed: {message}')

        except Exception as e:
            result.success = False
            result.message = str(e)
            self.get_logger().error(f'Spin exception: {e}')
            goal_handle.abort()

        finally:
            if self.fms_client:
                await self.fms_client.close_all()
                self.fms_client = None

        return result

    def _handle_cancel(self, goal_handle, result):
        if self.fms_client:
            self.fms_client.send_stop_sync()
        result.success = False
        result.message = 'Cancelled'
        goal_handle.canceled()
        self.get_logger().info('Spin cancelled')
        return result


def main(args=None):
    rclpy.init(args=args)

    node = SpinActionServer()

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
