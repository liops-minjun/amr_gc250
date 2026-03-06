#!/usr/bin/env python3
"""
Stop Action Server - send robot stop command via Robot API (10900).
"""

import uuid
from typing import Optional

import rclpy
from rclpy.action import ActionServer, CancelResponse, GoalResponse
from rclpy.callback_groups import ReentrantCallbackGroup
from rclpy.executors import MultiThreadedExecutor
from rclpy.node import Node

from navigation_interfaces.action import Stop

from amr_gc250.fms_client import FMSClient


class StopActionServer(Node):
    def __init__(self):
        super().__init__('stop_action_server')

        self.declare_parameter('robot_ip', '192.168.0.181')
        self.declare_parameter('robot_port', 10900)
        self.declare_parameter('login_id', 'Gocart250_v3_10')
        self.declare_parameter('login_pwd', '')
        self.declare_parameter('action_name', '')
        self.declare_parameter('result_timeout', 10.0)

        self.robot_ip = self.get_parameter('robot_ip').value
        self.robot_port = int(self.get_parameter('robot_port').value)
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
            self.action_name = '/stop'
        self.result_timeout = float(self.get_parameter('result_timeout').value)

        self.fms_client: Optional[FMSClient] = None

        self._action_server = ActionServer(
            self,
            Stop,
            self.action_name,
            execute_callback=self.execute_callback,
            goal_callback=self.goal_callback,
            cancel_callback=self.cancel_callback,
            callback_group=ReentrantCallbackGroup(),
        )

        self.get_logger().info(
            f'Stop Action Server started. Robot={self.robot_ip}:{self.robot_port}, '
            f'Action={self.action_name}'
        )

    def goal_callback(self, goal_request):
        self.get_logger().info(f'Received stop goal. reason="{goal_request.reason}"')
        return GoalResponse.ACCEPT

    def cancel_callback(self, goal_handle):
        self.get_logger().info('Received stop cancel request')
        return CancelResponse.ACCEPT

    async def execute_callback(self, goal_handle):
        result = Stop.Result()
        feedback = Stop.Feedback()

        self.fms_client = FMSClient(
            robot_ip=self.robot_ip,
            robot_port=self.robot_port,
            login_id=self.login_id,
            login_pwd=self.login_pwd,
        )

        stop_uuid = f'stop_action_{uuid.uuid4().hex[:8]}'

        try:
            feedback.status = 'Connecting to robot'
            feedback.progress = 0.2
            goal_handle.publish_feedback(feedback)

            if not await self.fms_client.connect_robot():
                result.success = False
                result.message = 'Failed to connect to robot'
                goal_handle.abort()
                return result

            if goal_handle.is_cancel_requested:
                result.success = False
                result.message = 'Stop action cancelled before command send'
                goal_handle.canceled()
                return result

            feedback.status = 'Sending stop command'
            feedback.progress = 0.5
            goal_handle.publish_feedback(feedback)

            sent = self.fms_client.send_stop_sync(uuid=stop_uuid)
            if not sent:
                result.success = False
                result.message = 'Failed to send stop command'
                goal_handle.abort()
                return result

            feedback.status = 'Waiting stop result'
            feedback.progress = 0.8
            goal_handle.publish_feedback(feedback)

            success, message = self.fms_client.wait_for_stop_result_sync(
                uuid=stop_uuid,
                timeout=self.result_timeout,
            )

            result.success = bool(success)
            result.message = message

            if success:
                feedback.status = 'Stop completed'
                feedback.progress = 1.0
                goal_handle.publish_feedback(feedback)
                goal_handle.succeed()
            else:
                goal_handle.abort()

            return result

        except Exception as exc:
            result.success = False
            result.message = str(exc)
            self.get_logger().error(f'Stop action exception: {exc}')
            goal_handle.abort()
            return result
        finally:
            if self.fms_client is not None:
                await self.fms_client.close_all()
                self.fms_client = None


def main(args=None):
    rclpy.init(args=args)
    node = StopActionServer()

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
