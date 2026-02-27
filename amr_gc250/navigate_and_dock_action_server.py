#!/usr/bin/env python3
"""
Dock Action Server - Dock to charging station

1. Concert API에서 충전기 웨이포인트 좌표 조회
2. approach_distance만큼 후방에 접근점 계산
3. 접근점으로 이동 (simple move)
4. dock 명령 전송 (전진, 마커인식, 정밀도킹, 충전시작)
"""

import math
import rclpy
from rclpy.node import Node
from rclpy.action import ActionServer, CancelResponse, GoalResponse
from rclpy.callback_groups import ReentrantCallbackGroup
from rclpy.executors import MultiThreadedExecutor

from navigation_interfaces.action import Dock
from amr_gc250.fms_client import FMSClient

from typing import Optional


class DockActionServer(Node):

    def __init__(self):
        super().__init__('dock_action_server')

        # Common parameters
        self.declare_parameter('robot_ip', '192.168.0.181')
        self.declare_parameter('robot_port', 10900)
        self.declare_parameter('concert_ip', '192.168.0.134')
        self.declare_parameter('concert_port', 20002)
        self.declare_parameter('map_id', '')
        self.declare_parameter('login_id', 'Gocart250_v3_10')
        self.declare_parameter('login_pwd', '')
        self.declare_parameter('api_key', '')
        self.declare_parameter('action_name', '')

        # Charger waypoint & approach
        self.declare_parameter('default_marker', 'charge_510')
        self.declare_parameter('default_marker_id', 36)
        self.declare_parameter('default_direction', 'forward')
        self.declare_parameter('approach_distance', 0.6)

        # Marker geometry (charger marker physical properties)
        self.declare_parameter('marker_rid', 4)
        self.declare_parameter('marker_z', 0.37)
        self.declare_parameter('marker_rx', -1.5707963267948966)
        self.declare_parameter('marker_ry', 0.0)
        self.declare_parameter('marker_rz', -1.5707963267948966)

        # Dock behavior
        self.declare_parameter('barrier_x', -0.2)
        self.declare_parameter('parking_type', 'Front')
        self.declare_parameter('use_full_format', True)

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
            self.action_name = '/navigate_and_dock'

        self.default_marker = self.get_parameter('default_marker').value
        self.default_marker_id = str(self.get_parameter('default_marker_id').value)
        self.default_direction = self.get_parameter('default_direction').value
        self.approach_distance = self.get_parameter('approach_distance').value

        self.marker_rid = self.get_parameter('marker_rid').value
        self.marker_z = self.get_parameter('marker_z').value
        self.marker_rx = self.get_parameter('marker_rx').value
        self.marker_ry = self.get_parameter('marker_ry').value
        self.marker_rz = self.get_parameter('marker_rz').value

        self.barrier_x = self.get_parameter('barrier_x').value
        self.parking_type = self.get_parameter('parking_type').value
        self.use_full_format = self.get_parameter('use_full_format').value

        # Action server
        self._action_server = ActionServer(
            self,
            Dock,
            self.action_name,
            execute_callback=self.execute_callback,
            goal_callback=self.goal_callback,
            cancel_callback=self.cancel_callback,
            callback_group=ReentrantCallbackGroup()
        )

        self.fms_client: Optional[FMSClient] = None

        self.get_logger().info(
            f'Dock Action Server started. '
            f'Robot: {self.robot_ip}:{self.robot_port}, '
            f'Action: {self.action_name}'
        )
        self.get_logger().info(
            f'Default marker: {self.default_marker} (id: {self.default_marker_id}), '
            f'Approach distance: {self.approach_distance}m, '
            f'Full format: {self.use_full_format}'
        )

    def goal_callback(self, goal_request):
        marker = goal_request.marker_name or self.default_marker
        self.get_logger().info(f'Received dock goal: marker={marker}')
        return GoalResponse.ACCEPT

    def cancel_callback(self, goal_handle):
        self.get_logger().info('Received cancel request')
        return CancelResponse.ACCEPT

    def _calc_approach_pose(self, charger_pose, distance):
        """충전기 전방 approach_distance 위치 계산 (로봇이 충전기를 바라보는 위치)

        충전기 theta 방향(전면)으로 distance만큼 앞에 접근점 배치.
        로봇 heading은 충전기를 바라보도록 theta + π.
        """
        theta = charger_pose['theta']
        # 접근점 위치: 충전기 전방 (theta 방향으로 distance)
        approach_x = charger_pose['x'] + distance * math.cos(theta)
        approach_y = charger_pose['y'] + distance * math.sin(theta)
        # 로봇 heading: 충전기를 바라보도록 반대 방향
        approach_theta = theta + math.pi
        # [-π, π] 범위로 정규화
        if approach_theta > math.pi:
            approach_theta -= 2 * math.pi
        elif approach_theta < -math.pi:
            approach_theta += 2 * math.pi
        return {
            'x': approach_x,
            'y': approach_y,
            'theta': approach_theta
        }

    async def execute_callback(self, goal_handle):
        result = Dock.Result()

        # Determine marker info
        requested_marker_name = (goal_handle.request.marker_name or '').strip()
        marker_name = requested_marker_name or self.default_marker
        direction = self.default_direction
        effective_map_id = self.map_id

        result.requested_marker_name = requested_marker_name

        self.get_logger().info(f'Executing dock: marker={marker_name}')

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
            feedback = Dock.Feedback()

            # ========================================
            # Step 1: Get charger waypoint pose + marker_id
            # ========================================
            feedback.status = 'Getting charger marker info...'
            feedback.progress = 0.05
            goal_handle.publish_feedback(feedback)

            if not effective_map_id:
                feedback.status = 'Resolving current map id...'
                feedback.progress = 0.08
                goal_handle.publish_feedback(feedback)
                resolved_map_id = await self.fms_client.get_current_map_id(self.login_id)
                if resolved_map_id:
                    effective_map_id = resolved_map_id
                    self.get_logger().info(
                        f'Auto-resolved map_id from worker({self.login_id}): {effective_map_id}'
                    )
                else:
                    self.get_logger().warning(
                        f'Failed to auto-resolve map_id from worker({self.login_id}), '
                        'trying resource lookup without map filter.'
                    )

            marker_info = await self.fms_client.get_marker_info(
                marker_name, effective_map_id
            )

            if marker_info is None:
                result.success = False
                result.message = f'Failed to get marker info: {marker_name}'
                self.get_logger().error(result.message)
                goal_handle.abort()
                return result

            charger_pose = marker_info['pose']
            marker_id = str(marker_info['marker_id'])

            self.get_logger().info(
                f'Charger pose: x={charger_pose["x"]:.4f}, '
                f'y={charger_pose["y"]:.4f}, theta={charger_pose["theta"]:.4f}, '
                f'marker_id={marker_id}'
            )

            # ========================================
            # Step 2: Calculate approach point (charger 전방)
            # ========================================
            approach_pose = self._calc_approach_pose(
                charger_pose, self.approach_distance
            )

            self.get_logger().info(
                f'Approach pose: x={approach_pose["x"]:.4f}, '
                f'y={approach_pose["y"]:.4f}, theta={approach_pose["theta"]:.4f}'
            )

            # ========================================
            # Step 3: Connect to robot
            # ========================================
            feedback.status = 'Connecting to robot...'
            feedback.progress = 0.1
            goal_handle.publish_feedback(feedback)

            if not await self.fms_client.connect_robot():
                result.success = False
                result.message = 'Failed to connect to robot'
                self.get_logger().error(result.message)
                goal_handle.abort()
                return result

            # ========================================
            # Step 4: Move to approach point
            # ========================================
            if goal_handle.is_cancel_requested:
                return self._handle_cancel(goal_handle, result)

            feedback.status = 'Moving to charger approach point...'
            feedback.progress = 0.15
            goal_handle.publish_feedback(feedback)

            self.get_logger().info('Step 1/2: Moving to approach point')

            self.fms_client.send_move_ext_sync(
                pose=approach_pose,
                uuid='dock_approach_1'
            )

            def approach_feedback_cb(status, seq):
                if goal_handle.is_cancel_requested:
                    return
                feedback.status = f'Approaching charger: {status}'
                feedback.progress = min(0.15 + (seq * 0.005), 0.4)
                goal_handle.publish_feedback(feedback)

            success, message = self.fms_client.wait_for_move_result_sync(
                uuid='dock_approach_1',
                timeout=120.0,
                feedback_callback=approach_feedback_cb
            )

            if goal_handle.is_cancel_requested:
                return self._handle_cancel(goal_handle, result)

            if not success:
                result.success = False
                result.message = f'Approach failed: {message}'
                self.get_logger().error(result.message)
                goal_handle.abort()
                return result

            self.get_logger().info('Step 1/2 complete: Arrived at approach point')

            # ========================================
            # Step 5: Send dock command (forward, marker, charge)
            # ========================================
            if goal_handle.is_cancel_requested:
                return self._handle_cancel(goal_handle, result)

            feedback.status = 'Sending dock command...'
            feedback.progress = 0.45
            goal_handle.publish_feedback(feedback)

            self.get_logger().info(
                f'Step 2/2: Sending dock command (marker_id={marker_id}, '
                f'direction={direction}, full_format={self.use_full_format})'
            )

            self.fms_client.send_dock_sync(
                marker_id=marker_id,
                direction=direction,
                uuid='dock_action_1',
                pose=charger_pose,
                marker_rid=self.marker_rid,
                marker_z=self.marker_z,
                marker_rx=self.marker_rx,
                marker_ry=self.marker_ry,
                marker_rz=self.marker_rz,
                barrier_x=self.barrier_x,
                parking_type=self.parking_type,
                full_format=self.use_full_format
            )

            # Wait for dock result
            def dock_feedback_cb(status, seq):
                if goal_handle.is_cancel_requested:
                    return
                feedback.status = f'Docking: {status}'
                feedback.progress = min(0.45 + (seq * 0.005), 0.95)
                goal_handle.publish_feedback(feedback)

            feedback.status = 'Docking in progress...'
            feedback.progress = 0.5
            goal_handle.publish_feedback(feedback)

            success, message = self.fms_client.wait_for_dock_result_sync(
                uuid='dock_action_1',
                timeout=300.0,
                feedback_callback=dock_feedback_cb
            )

            if goal_handle.is_cancel_requested:
                return self._handle_cancel(goal_handle, result)

            result.success = success
            result.message = message

            if success:
                feedback.status = 'Dock & charging started'
                feedback.progress = 1.0
                goal_handle.publish_feedback(feedback)
                goal_handle.succeed()
                self.get_logger().info('Dock completed successfully - charging started')
            else:
                goal_handle.abort()
                self.get_logger().error(f'Dock failed: {message}')

        except Exception as e:
            result.success = False
            result.message = str(e)
            self.get_logger().error(f'Dock exception: {e}')
            import traceback
            self.get_logger().error(traceback.format_exc())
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
        self.get_logger().info('Dock cancelled')
        return result


def main(args=None):
    rclpy.init(args=args)

    node = DockActionServer()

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
