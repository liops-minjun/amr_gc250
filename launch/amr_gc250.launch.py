#!/usr/bin/env python3
"""
Launch file for AMR GC250 action servers.

Parameter precedence:
1) launch overrides (only when non-empty)
2) params_file (YAML)
3) node-side declare_parameter defaults
"""

from launch import LaunchDescription
from launch.actions import DeclareLaunchArgument, OpaqueFunction
from launch.substitutions import LaunchConfiguration, PathJoinSubstitution
from launch_ros.actions import Node
from launch_ros.substitutions import FindPackageShare


def _parse_value(raw: str):
    text = str(raw).strip()
    lower = text.lower()

    if lower == 'true':
        return True
    if lower == 'false':
        return False

    try:
        return int(text)
    except ValueError:
        pass

    try:
        return float(text)
    except ValueError:
        return text


def _read_optional_override(context, arg_name: str):
    value = LaunchConfiguration(arg_name).perform(context)
    if value is None:
        return None

    stripped = str(value).strip()
    if stripped == '':
        return None

    return _parse_value(stripped)


def _collect_overrides(context, mapping):
    overrides = {}
    for arg_name, param_name in mapping.items():
        value = _read_optional_override(context, arg_name)
        if value is not None:
            overrides[param_name] = value
    return overrides


def _launch_setup(context, *args, **kwargs):
    params_file = LaunchConfiguration('params_file').perform(context)

    common_mapping = {
        'robot_ip': 'robot_ip',
        'robot_port': 'robot_port',
        'concert_ip': 'concert_ip',
        'concert_port': 'concert_port',
        'map_id': 'map_id',
        'login_id': 'login_id',
        'login_pwd': 'login_pwd',
        'api_key': 'api_key',
    }

    move_mapping = {
        'move_action_name': 'action_name',
        'move_task_name': 'task_name',
        'move_worker_name': 'worker_name',
        'default_waypoint': 'default_waypoint',
        'move_speed': 'move_speed',
        'move_accel': 'move_accel',
        'move_rspeed': 'move_rspeed',
        'move_raccel': 'move_raccel',
        'move_stop_distance': 'move_stop_distance',
        'move_avoidance': 'move_avoidance',
        'move_tolerance_radius': 'move_tolerance_radius',
        'move_tolerance_max_trial': 'move_tolerance_max_trial',
        'move_tolerance_timeout': 'move_tolerance_timeout',
        'move_just_in_goal': 'move_just_in_goal',
        'move_seamless': 'move_seamless',
        'move_direction': 'move_direction',
        'move_result_timeout': 'move_result_timeout',
        'move_priority': 'priority',
        'move_title_prefix': 'title_prefix',
        'move_request_timeout': 'request_timeout',
        'move_wait_for_idle': 'wait_for_idle',
        'move_finish_on_report_success': 'finish_on_report_success',
        'move_idle_wait_timeout': 'idle_wait_timeout',
        'move_idle_poll_interval': 'idle_poll_interval',
        'move_require_non_idle_before_success': 'require_non_idle_before_success',
        'move_worker_state_topic': 'worker_state_topic',
        'move_worker_state_stale_sec': 'worker_state_stale_sec',
        'move_worker_state_wait_timeout': 'worker_state_wait_timeout',
        'move_retry_interval': 'retry_interval',
    }

    dock_mapping = {
        'dock_action_name': 'action_name',
        'dock_task_name': 'task_name',
        'dock_worker_name': 'worker_name',
        'dock_marker': 'default_marker',
        'dock_method': 'method',
        'dock_direction': 'direction',
        'dock_move_direction': 'move_direction',
        'dock_charge_switch': 'charge_switch',
        'dock_finishing_timeout': 'finishing_timeout',
        'dock_do_move': 'do_move',
        'dock_working_percent': 'working_percent',
        'dock_priority': 'priority',
        'dock_title_prefix': 'title_prefix',
        'dock_request_timeout': 'request_timeout',
        'dock_wait_for_idle': 'wait_for_idle',
        'dock_finish_on_report_success': 'finish_on_report_success',
        'dock_idle_wait_timeout': 'idle_wait_timeout',
        'dock_idle_poll_interval': 'idle_poll_interval',
        'dock_require_non_idle_before_success': 'require_non_idle_before_success',
        'dock_worker_state_topic': 'worker_state_topic',
        'dock_worker_state_stale_sec': 'worker_state_stale_sec',
        'dock_worker_state_wait_timeout': 'worker_state_wait_timeout',
        'dock_retry_interval': 'retry_interval',
    }

    park_mapping = {
        'park_action_name': 'action_name',
        'park_task_name': 'task_name',
        'park_worker_name': 'worker_name',
        'park_resource': 'default_resource',
        'park_method': 'method',
        'park_direction': 'direction',
        'park_move_direction': 'move_direction',
        'park_finishing_timeout': 'finishing_timeout',
        'park_do_move': 'do_move',
        'park_priority': 'priority',
        'park_title_prefix': 'title_prefix',
        'park_request_timeout': 'request_timeout',
        'park_wait_for_idle': 'wait_for_idle',
        'park_finish_on_report_success': 'finish_on_report_success',
        'park_idle_wait_timeout': 'idle_wait_timeout',
        'park_idle_poll_interval': 'idle_poll_interval',
        'park_require_non_idle_before_success': 'require_non_idle_before_success',
        'park_worker_state_topic': 'worker_state_topic',
        'park_worker_state_wait_timeout': 'worker_state_wait_timeout',
        'park_worker_state_stale_sec': 'worker_state_stale_sec',
        'park_worker_state_allow_api_fallback': 'worker_state_allow_api_fallback',
        'park_compose_retry_interval': 'compose_retry_interval',
        'park_compose_retry_timeout': 'compose_retry_timeout',
        'park_compose_retry_max_attempts': 'compose_retry_max_attempts',
    }

    unpark_mapping = {
        'unpark_action_name': 'action_name',
        'unpark_task_name': 'task_name',
        'unpark_worker_name': 'worker_name',
        'unpark_distance': 'default_distance',
        'unpark_direction': 'default_direction',
        'unpark_adjust_property': 'default_adjust_property',
        'unpark_finishing_timeout': 'default_finishing_timeout',
        'unpark_priority': 'priority',
        'unpark_title_prefix': 'title_prefix',
        'unpark_request_timeout': 'request_timeout',
        'unpark_wait_for_idle': 'wait_for_idle',
        'unpark_finish_on_report_success': 'finish_on_report_success',
        'unpark_idle_wait_timeout': 'idle_wait_timeout',
        'unpark_idle_poll_interval': 'idle_poll_interval',
        'unpark_require_non_idle_before_success': 'require_non_idle_before_success',
        'unpark_worker_state_topic': 'worker_state_topic',
        'unpark_worker_state_wait_timeout': 'worker_state_wait_timeout',
        'unpark_worker_state_stale_sec': 'worker_state_stale_sec',
        'unpark_worker_state_allow_api_fallback': 'worker_state_allow_api_fallback',
        'unpark_compose_retry_interval': 'compose_retry_interval',
        'unpark_compose_retry_timeout': 'compose_retry_timeout',
        'unpark_compose_retry_max_attempts': 'compose_retry_max_attempts',
    }

    spin_mapping = {
        'spin_action_name': 'action_name',
        'spin_angle_rad': 'default_angle_rad',
        'spin_speed': 'move_speed',
        'spin_accel': 'move_accel',
        'spin_rspeed': 'move_rspeed',
        'spin_raccel': 'move_raccel',
        'spin_stop_distance': 'move_stop_distance',
        'spin_avoidance': 'move_avoidance',
        'spin_tolerance': 'tolerance_radius',
    }

    stop_mapping = {
        'stop_action_name': 'action_name',
        'stop_result_timeout': 'result_timeout',
    }

    wait_for_charging_mapping = {
        'wait_for_charging_action_name': 'action_name',
        'wait_for_charging_battery_topic': 'battery_topic',
        'wait_for_charging_target_percent': 'target_percent',
        'wait_for_charging_feedback_interval': 'feedback_interval',
        'wait_for_charging_battery_stale_sec': 'battery_stale_sec',
        'wait_for_charging_max_wait_sec': 'max_wait_sec',
    }

    worker_state_mapping = {
        'worker_state_worker_name': 'worker_name',
        'worker_state_topic': 'topic_name',
        'worker_state_poll_interval': 'poll_interval',
    }

    battery_mapping = {
        'battery_worker_name': 'worker_name',
        'battery_topic': 'topic_name',
        'battery_poll_interval': 'poll_interval',
        'battery_worker_state_topic': 'worker_state_topic',
        'battery_worker_state_max_age_sec': 'worker_state_max_age_sec',
        'battery_allow_api_fallback': 'allow_api_fallback',
    }

    location_mapping = {
        'location_worker_name': 'worker_name',
        'location_topic': 'topic_name',
        'location_poll_interval': 'poll_interval',
        'location_nearest_max_distance': 'nearest_max_distance',
        'location_resource_refresh_sec': 'resource_refresh_sec',
        'location_resource_types': 'resource_types',
        'location_default': 'default_location',
        'location_worker_state_topic': 'worker_state_topic',
        'location_worker_state_max_age_sec': 'worker_state_max_age_sec',
        'location_allow_api_fallback': 'allow_api_fallback',
    }

    common_overrides = _collect_overrides(context, common_mapping)

    move_action_server = Node(
        package='amr_gc250',
        executable='move_action_server',
        name='move_action_server',
        output='screen',
        parameters=[
            params_file,
            common_overrides,
            _collect_overrides(context, move_mapping),
        ],
    )

    dock_action_server = Node(
        package='amr_gc250',
        executable='dock_action_server',
        name='dock_action_server',
        output='screen',
        parameters=[
            params_file,
            common_overrides,
            _collect_overrides(context, dock_mapping),
        ],
    )

    park_action_server = Node(
        package='amr_gc250',
        executable='park_action_server',
        name='park_action_server',
        output='screen',
        parameters=[
            params_file,
            _collect_overrides(context, {
                'concert_ip': 'concert_ip',
                'concert_port': 'concert_port',
                'login_id': 'login_id',
                'api_key': 'api_key',
            }),
            _collect_overrides(context, park_mapping),
        ],
    )

    unpark_action_server = Node(
        package='amr_gc250',
        executable='unpark_action_server',
        name='unpark_action_server',
        output='screen',
        parameters=[
            params_file,
            _collect_overrides(context, {
                'concert_ip': 'concert_ip',
                'concert_port': 'concert_port',
                'login_id': 'login_id',
                'api_key': 'api_key',
            }),
            _collect_overrides(context, unpark_mapping),
        ],
    )

    spin_action_server = Node(
        package='amr_gc250',
        executable='spin_action_server',
        name='spin_action_server',
        output='screen',
        parameters=[
            params_file,
            _collect_overrides(context, {
                'robot_ip': 'robot_ip',
                'robot_port': 'robot_port',
                'login_id': 'login_id',
                'login_pwd': 'login_pwd',
            }),
            _collect_overrides(context, spin_mapping),
        ],
    )

    stop_action_server = Node(
        package='amr_gc250',
        executable='stop_action_server',
        name='stop_action_server',
        output='screen',
        parameters=[
            params_file,
            _collect_overrides(context, {
                'robot_ip': 'robot_ip',
                'robot_port': 'robot_port',
                'login_id': 'login_id',
                'login_pwd': 'login_pwd',
            }),
            _collect_overrides(context, stop_mapping),
        ],
    )

    wait_for_charging_action_server = Node(
        package='amr_gc250',
        executable='wait_for_charging_action_server',
        name='wait_for_charging_action_server',
        output='screen',
        parameters=[
            params_file,
            _collect_overrides(context, wait_for_charging_mapping),
        ],
    )

    worker_state_publisher = Node(
        package='amr_gc250',
        executable='worker_state_publisher',
        name='worker_state_publisher',
        output='screen',
        parameters=[
            params_file,
            _collect_overrides(context, {
                'concert_ip': 'concert_ip',
                'concert_port': 'concert_port',
                'login_id': 'login_id',
                'api_key': 'api_key',
            }),
            _collect_overrides(context, worker_state_mapping),
        ],
    )

    battery_state_publisher = Node(
        package='amr_gc250',
        executable='battery_state_publisher',
        name='battery_state_publisher',
        output='screen',
        parameters=[
            params_file,
            _collect_overrides(context, {
                'concert_ip': 'concert_ip',
                'concert_port': 'concert_port',
                'login_id': 'login_id',
                'api_key': 'api_key',
            }),
            _collect_overrides(context, battery_mapping),
        ],
    )

    location_state_publisher = Node(
        package='amr_gc250',
        executable='location_state_publisher',
        name='location_state_publisher',
        output='screen',
        parameters=[
            params_file,
            _collect_overrides(context, {
                'concert_ip': 'concert_ip',
                'concert_port': 'concert_port',
                'map_id': 'map_id',
                'login_id': 'login_id',
                'api_key': 'api_key',
            }),
            _collect_overrides(context, location_mapping),
        ],
    )

    return [
        move_action_server,
        dock_action_server,
        park_action_server,
        unpark_action_server,
        spin_action_server,
        stop_action_server,
        wait_for_charging_action_server,
        worker_state_publisher,
        battery_state_publisher,
        location_state_publisher,
    ]


def generate_launch_description():
    params_file_arg = DeclareLaunchArgument(
        'params_file',
        default_value=PathJoinSubstitution([
            FindPackageShare('amr_gc250'),
            'config',
            'amr_gc250.yaml',
        ]),
        description='Path to YAML parameter file',
    )

    optional_override_args = [
        # Common
        'robot_ip', 'robot_port', 'concert_ip', 'concert_port', 'map_id',
        'login_id', 'login_pwd', 'api_key',
        # Move
        'move_action_name', 'move_task_name', 'move_worker_name', 'default_waypoint',
        'move_speed', 'move_accel', 'move_rspeed', 'move_raccel',
        'move_stop_distance', 'move_avoidance',
        'move_tolerance_radius', 'move_tolerance_max_trial',
        'move_tolerance_timeout', 'move_just_in_goal', 'move_seamless',
        'move_direction', 'move_result_timeout',
        'move_priority', 'move_title_prefix', 'move_request_timeout',
        'move_wait_for_idle', 'move_finish_on_report_success',
        'move_idle_wait_timeout', 'move_idle_poll_interval',
        'move_require_non_idle_before_success',
        'move_worker_state_topic', 'move_worker_state_stale_sec',
        'move_worker_state_wait_timeout', 'move_retry_interval',
        # Dock
        'dock_action_name', 'dock_task_name', 'dock_worker_name',
        'dock_marker', 'dock_method', 'dock_direction',
        'dock_move_direction', 'dock_charge_switch',
        'dock_finishing_timeout', 'dock_do_move',
        'dock_working_percent',
        'dock_priority', 'dock_title_prefix', 'dock_request_timeout',
        'dock_wait_for_idle', 'dock_finish_on_report_success',
        'dock_idle_wait_timeout', 'dock_idle_poll_interval',
        'dock_require_non_idle_before_success',
        'dock_worker_state_topic', 'dock_worker_state_stale_sec',
        'dock_worker_state_wait_timeout', 'dock_retry_interval',
        # Park
        'park_action_name', 'park_task_name', 'park_worker_name',
        'park_resource', 'park_method', 'park_direction',
        'park_move_direction', 'park_finishing_timeout', 'park_do_move',
        'park_priority', 'park_title_prefix', 'park_request_timeout',
        'park_wait_for_idle', 'park_finish_on_report_success',
        'park_idle_wait_timeout',
        'park_idle_poll_interval', 'park_require_non_idle_before_success',
        'park_worker_state_topic', 'park_worker_state_wait_timeout',
        'park_worker_state_stale_sec', 'park_worker_state_allow_api_fallback',
        'park_compose_retry_interval', 'park_compose_retry_timeout',
        'park_compose_retry_max_attempts',
        # Unpark
        'unpark_action_name', 'unpark_task_name', 'unpark_worker_name',
        'unpark_distance', 'unpark_direction', 'unpark_adjust_property',
        'unpark_finishing_timeout', 'unpark_priority',
        'unpark_title_prefix', 'unpark_request_timeout',
        'unpark_wait_for_idle', 'unpark_finish_on_report_success',
        'unpark_idle_wait_timeout',
        'unpark_idle_poll_interval', 'unpark_require_non_idle_before_success',
        'unpark_worker_state_topic', 'unpark_worker_state_wait_timeout',
        'unpark_worker_state_stale_sec', 'unpark_worker_state_allow_api_fallback',
        'unpark_compose_retry_interval', 'unpark_compose_retry_timeout',
        'unpark_compose_retry_max_attempts',
        # Spin
        'spin_action_name', 'spin_angle_rad', 'spin_speed', 'spin_accel',
        'spin_rspeed', 'spin_raccel', 'spin_stop_distance',
        'spin_avoidance', 'spin_tolerance',
        # Stop
        'stop_action_name', 'stop_result_timeout',
        # Wait for charging
        'wait_for_charging_action_name', 'wait_for_charging_battery_topic',
        'wait_for_charging_target_percent', 'wait_for_charging_feedback_interval',
        'wait_for_charging_battery_stale_sec', 'wait_for_charging_max_wait_sec',
        # Worker state publisher
        'worker_state_worker_name', 'worker_state_topic', 'worker_state_poll_interval',
        # Battery publisher
        'battery_worker_name', 'battery_topic', 'battery_poll_interval',
        'battery_worker_state_topic', 'battery_worker_state_max_age_sec',
        'battery_allow_api_fallback',
        # Location publisher
        'location_worker_name', 'location_topic', 'location_poll_interval',
        'location_nearest_max_distance', 'location_resource_refresh_sec',
        'location_resource_types', 'location_default',
        'location_worker_state_topic', 'location_worker_state_max_age_sec',
        'location_allow_api_fallback',
    ]

    launch_args = [params_file_arg]
    for name in optional_override_args:
        launch_args.append(
            DeclareLaunchArgument(
                name,
                default_value='',
                description=f'Optional override for parameter: {name}',
            )
        )

    return LaunchDescription([
        *launch_args,
        OpaqueFunction(function=_launch_setup),
    ])
