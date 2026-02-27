#!/usr/bin/env python3
"""
Launch file for FMS Robot Control Action Servers
"""

from launch import LaunchDescription
from launch.actions import DeclareLaunchArgument
from launch.substitutions import LaunchConfiguration
from launch_ros.actions import Node


def generate_launch_description():
    # ========================================
    # Common Parameters
    # ========================================
    robot_ip_arg = DeclareLaunchArgument(
        'robot_ip',
        default_value='192.168.0.180',
        description='Robot IP address'
    )

    robot_port_arg = DeclareLaunchArgument(
        'robot_port',
        default_value='10900',
        description='Robot Client Service API port'
    )

    concert_ip_arg = DeclareLaunchArgument(
        'concert_ip',
        default_value='192.168.0.134',
        description='Concert Balcony server IP address'
    )

    concert_port_arg = DeclareLaunchArgument(
        'concert_port',
        default_value='20002',
        description='Concert WebSocket API port'
    )

    map_id_arg = DeclareLaunchArgument(
        'map_id',
        default_value='6985a6081340ab5fe68ce4e2',
        description='Concert map ID for resource filtering'
    )

    # map_id_arg = DeclareLaunchArgument(
    #     'map_id',
    #     default_value='698aee03167d497d13d26147',
    #     description='Concert map ID for resource filtering'
    # )

    login_id_arg = DeclareLaunchArgument(
        'login_id',
        default_value='GC250-02',
        description='Robot login ID'
    )

    login_pwd_arg = DeclareLaunchArgument(
        'login_pwd',
        default_value='',
        description='Robot login password'
    )

    api_key_arg = DeclareLaunchArgument(
        'api_key',
        default_value='45ca91a197964f9b2c61c48f29b7311405ec2784bf830d2df0114be63c8113c8',
        description='Concert API key for waypoint lookup'
    )

    # ========================================
    # Move Action Server Parameters
    # ========================================
    move_waypoint_arg = DeclareLaunchArgument(
        'move_waypoint',
        default_value='CNC_Dock_approach',
        description='Default waypoint name for move action'
    )

    move_speed_arg = DeclareLaunchArgument(
        'move_speed',
        default_value='1.0',
        description='Move max speed (m/s)'
    )

    move_accel_arg = DeclareLaunchArgument(
        'move_accel',
        default_value='0.7',
        description='Move max acceleration (m/s^2)'
    )

    move_rspeed_arg = DeclareLaunchArgument(
        'move_rspeed',
        default_value='20.0',
        description='Move max rotation speed (deg/s)'
    )

    move_raccel_arg = DeclareLaunchArgument(
        'move_raccel',
        default_value='40.0',
        description='Move max rotation acceleration (deg/s^2)'
    )

    move_stop_distance_arg = DeclareLaunchArgument(
        'move_stop_distance',
        default_value='1.0',
        description='Move obstacle stop distance (m)'
    )

    move_avoidance_arg = DeclareLaunchArgument(
        'move_avoidance',
        default_value='active',
        description='Move avoidance mode (active/passive)'
    )

    # ========================================
    # CNC Dock Action Server Parameters
    # ========================================
    cnc_dock_waypoint_arg = DeclareLaunchArgument(
        'cnc_dock_waypoint',
        default_value='CNC_Dock',
        description='Default waypoint name for CNC dock action'
    )

    # ========================================
    # Dock (Charging) Action Server Parameters
    # ========================================
    dock_marker_arg = DeclareLaunchArgument(
        'dock_marker',
        default_value='charge_01',
        description='Default marker name for charging dock'
    )

    dock_marker_id_arg = DeclareLaunchArgument(
        'dock_marker_id',
        default_value='50',
        description='Default marker ID for charging dock'
    )

    dock_direction_arg = DeclareLaunchArgument(
        'dock_direction',
        default_value='forward',
        description='Dock direction (forward/backward)'
    )

    dock_approach_distance_arg = DeclareLaunchArgument(
        'dock_approach_distance',
        default_value='0.6',
        description='Dock approach distance from charger (m)'
    )

    # ========================================
    # Park Action Server Parameters
    # ========================================
    park_task_name_arg = DeclareLaunchArgument(
        'park_task_name',
        default_value='Gocart250 Delivery2',
        description='Task name used for req_compose_job'
    )

    park_worker_name_arg = DeclareLaunchArgument(
        'park_worker_name',
        default_value='GC250-02',
        description='Worker name used for req_compose_job'
    )

    park_resource_arg = DeclareLaunchArgument(
        'park_resource',
        default_value='CNC_01',
        description='Default target resource name for park action'
    )

    park_method_arg = DeclareLaunchArgument(
        'park_method',
        default_value='station',
        description='Park method (marker/station)'
    )

    park_direction_arg = DeclareLaunchArgument(
        'park_direction',
        default_value='backward',
        description='Park direction (forward/backward)'
    )

    park_move_direction_arg = DeclareLaunchArgument(
        'park_move_direction',
        default_value='backward',
        description='Park move_direction (forward/backward)'
    )

    park_finishing_timeout_arg = DeclareLaunchArgument(
        'park_finishing_timeout',
        default_value='-1',
        description='Park finishing_timeout(min) for compose args'
    )

    park_do_move_arg = DeclareLaunchArgument(
        'park_do_move',
        default_value='true',
        description='Park do_move flag'
    )

    park_priority_arg = DeclareLaunchArgument(
        'park_priority',
        default_value='-1',
        description='req_compose_job priority'
    )

    park_title_prefix_arg = DeclareLaunchArgument(
        'park_title_prefix',
        default_value='park_action',
        description='req_compose_job title prefix'
    )

    park_request_timeout_arg = DeclareLaunchArgument(
        'park_request_timeout',
        default_value='10.0',
        description='Concert request timeout (s)'
    )

    park_wait_for_idle_arg = DeclareLaunchArgument(
        'park_wait_for_idle',
        default_value='true',
        description='Wait action completion until worker status becomes idle'
    )

    park_idle_wait_timeout_arg = DeclareLaunchArgument(
        'park_idle_wait_timeout',
        default_value='600.0',
        description='Timeout waiting worker idle (s), <=0 means no timeout'
    )

    park_idle_poll_interval_arg = DeclareLaunchArgument(
        'park_idle_poll_interval',
        default_value='0.1',
        description='Polling interval for worker status (s)'
    )

    park_require_non_idle_before_success_arg = DeclareLaunchArgument(
        'park_require_non_idle_before_success',
        default_value='true',
        description='Require worker to become non-idle at least once before marking success'
    )

    cnc_dock_speed_arg = DeclareLaunchArgument(
        'cnc_dock_speed',
        default_value='0.3',
        description='CNC Dock max speed (m/s) - slower for precision'
    )

    cnc_dock_accel_arg = DeclareLaunchArgument(
        'cnc_dock_accel',
        default_value='0.1',
        description='CNC Dock max acceleration (m/s^2)'
    )

    cnc_dock_rspeed_arg = DeclareLaunchArgument(
        'cnc_dock_rspeed',
        default_value='0.3',
        description='CNC Dock max rotation speed (deg/s)'
    )

    cnc_dock_raccel_arg = DeclareLaunchArgument(
        'cnc_dock_raccel',
        default_value='0.1',
        description='CNC Dock max rotation acceleration (deg/s^2)'
    )

    cnc_dock_stop_distance_arg = DeclareLaunchArgument(
        'cnc_dock_stop_distance',
        default_value='0.0',
        description='CNC Dock obstacle stop distance (m) - 0 for tight approach'
    )

    cnc_dock_avoidance_arg = DeclareLaunchArgument(
        'cnc_dock_avoidance',
        default_value='active',
        description='CNC Dock avoidance mode (active/passive)'
    )

    # ========================================
    # CNC Dock V2 Parameters
    # ========================================
    cnc_dock_v2_approach_distance_arg = DeclareLaunchArgument(
        'cnc_dock_v2_approach_distance',
        default_value='1.2',
        description='CNC Dock V2: approach distance from dock point (m)'
    )

    # ========================================
    # Simple Traction Parameters
    # ========================================
    simple_traction_distance_arg = DeclareLaunchArgument(
        'simple_traction_distance',
        default_value='0.5',
        description='Simple traction default distance (m)'
    )

    simple_traction_speed_arg = DeclareLaunchArgument(
        'simple_traction_speed',
        default_value='0.5',
        description='Simple traction max speed (m/s)'
    )

    simple_traction_accel_arg = DeclareLaunchArgument(
        'simple_traction_accel',
        default_value='0.2',
        description='Simple traction max acceleration (m/s^2)'
    )

    simple_traction_rspeed_arg = DeclareLaunchArgument(
        'simple_traction_rspeed',
        default_value='0.5',
        description='Simple traction max rotation speed (deg/s)'
    )

    simple_traction_raccel_arg = DeclareLaunchArgument(
        'simple_traction_raccel',
        default_value='0.2',
        description='Simple traction max rotation acceleration (deg/s^2)'
    )

    simple_traction_stop_distance_arg = DeclareLaunchArgument(
        'simple_traction_stop_distance',
        default_value='0.0',
        description='Simple traction obstacle stop distance (m)'
    )

    simple_traction_avoidance_arg = DeclareLaunchArgument(
        'simple_traction_avoidance',
        default_value='active',
        description='Simple traction avoidance mode (active/passive)'
    )

    simple_traction_tolerance_arg = DeclareLaunchArgument(
        'simple_traction_tolerance',
        default_value='0.1',
        description='Simple traction tolerance radius (m)'
    )

    # ========================================
    # Spin Parameters
    # ========================================
    spin_angle_arg = DeclareLaunchArgument(
        'spin_angle_rad',
        default_value=str(3.141592653589793),
        description='Spin default angle (radians)'
    )

    spin_speed_arg = DeclareLaunchArgument(
        'spin_speed',
        default_value='0.2',
        description='Spin max speed (m/s)'
    )

    spin_accel_arg = DeclareLaunchArgument(
        'spin_accel',
        default_value='0.1',
        description='Spin max acceleration (m/s^2)'
    )

    spin_rspeed_arg = DeclareLaunchArgument(
        'spin_rspeed',
        default_value='0.2',
        description='Spin max rotation speed (deg/s)'
    )

    spin_raccel_arg = DeclareLaunchArgument(
        'spin_raccel',
        default_value='0.1',
        description='Spin max rotation acceleration (deg/s^2)'
    )

    spin_stop_distance_arg = DeclareLaunchArgument(
        'spin_stop_distance',
        default_value='0.0',
        description='Spin obstacle stop distance (m)'
    )

    spin_avoidance_arg = DeclareLaunchArgument(
        'spin_avoidance',
        default_value='passive',
        description='Spin avoidance mode (active/passive)'
    )

    spin_tolerance_arg = DeclareLaunchArgument(
        'spin_tolerance',
        default_value='0.05',
        description='Spin tolerance radius (m)'
    )

    # ========================================
    # Nodes
    # ========================================
    move_action_server = Node(
        package='amr_gc250',
        executable='move_action_server',
        name='move_action_server',
        output='screen',
        parameters=[{
            'robot_ip': LaunchConfiguration('robot_ip'),
            'robot_port': LaunchConfiguration('robot_port'),
            'concert_ip': LaunchConfiguration('concert_ip'),
            'concert_port': LaunchConfiguration('concert_port'),
            'map_id': LaunchConfiguration('map_id'),
            'login_id': LaunchConfiguration('login_id'),
            'login_pwd': LaunchConfiguration('login_pwd'),
            'api_key': LaunchConfiguration('api_key'),
            'default_waypoint': LaunchConfiguration('move_waypoint'),
            'move_speed': LaunchConfiguration('move_speed'),
            'move_accel': LaunchConfiguration('move_accel'),
            'move_rspeed': LaunchConfiguration('move_rspeed'),
            'move_raccel': LaunchConfiguration('move_raccel'),
            'move_stop_distance': LaunchConfiguration('move_stop_distance'),
            'move_avoidance': LaunchConfiguration('move_avoidance'),
        }]
    )

    cnc_dock_action_server = Node(
        package='amr_gc250',
        executable='cnc_dock_action_server',
        name='cnc_dock_action_server',
        output='screen',
        parameters=[{
            'robot_ip': LaunchConfiguration('robot_ip'),
            'robot_port': LaunchConfiguration('robot_port'),
            'concert_ip': LaunchConfiguration('concert_ip'),
            'concert_port': LaunchConfiguration('concert_port'),
            'map_id': LaunchConfiguration('map_id'),
            'login_id': LaunchConfiguration('login_id'),
            'login_pwd': LaunchConfiguration('login_pwd'),
            'api_key': LaunchConfiguration('api_key'),
            'dock_waypoint': LaunchConfiguration('cnc_dock_waypoint'),
            'dock_speed': LaunchConfiguration('cnc_dock_speed'),
            'dock_accel': LaunchConfiguration('cnc_dock_accel'),
            'dock_rspeed': LaunchConfiguration('cnc_dock_rspeed'),
            'dock_raccel': LaunchConfiguration('cnc_dock_raccel'),
            'dock_stop_distance': LaunchConfiguration('cnc_dock_stop_distance'),
            'dock_avoidance': LaunchConfiguration('cnc_dock_avoidance'),
        }]
    )

    cnc_dock_v2_action_server = Node(
        package='amr_gc250',
        executable='cnc_dock_v2_action_server',
        name='cnc_dock_v2_action_server',
        output='screen',
        parameters=[{
            'robot_ip': LaunchConfiguration('robot_ip'),
            'robot_port': LaunchConfiguration('robot_port'),
            'concert_ip': LaunchConfiguration('concert_ip'),
            'concert_port': LaunchConfiguration('concert_port'),
            'map_id': LaunchConfiguration('map_id'),
            'login_id': LaunchConfiguration('login_id'),
            'login_pwd': LaunchConfiguration('login_pwd'),
            'api_key': LaunchConfiguration('api_key'),
            'dock_waypoint': LaunchConfiguration('cnc_dock_waypoint'),
            'approach_distance': LaunchConfiguration('cnc_dock_v2_approach_distance'),
        }]
    )

    unpark_action_server = Node(
        package='amr_gc250',
        executable='unpark_action_server',
        name='unpark_action_server',
        output='screen',
        parameters=[{
            'concert_ip': LaunchConfiguration('concert_ip'),
            'concert_port': LaunchConfiguration('concert_port'),
            'login_id': LaunchConfiguration('login_id'),
            'api_key': LaunchConfiguration('api_key'),
            'task_name': LaunchConfiguration('park_task_name'),
            'worker_name': LaunchConfiguration('park_worker_name'),
            'default_distance': 0.6,
            'default_direction': 'forward',
            'default_finishing_timeout': LaunchConfiguration('park_finishing_timeout'),
            'priority': LaunchConfiguration('park_priority'),
            'title_prefix': 'unpark_action',
            'request_timeout': LaunchConfiguration('park_request_timeout'),
            'wait_for_idle': LaunchConfiguration('park_wait_for_idle'),
            'idle_wait_timeout': LaunchConfiguration('park_idle_wait_timeout'),
            'idle_poll_interval': LaunchConfiguration('park_idle_poll_interval'),
            'require_non_idle_before_success': LaunchConfiguration(
                'park_require_non_idle_before_success'
            ),
        }]
    )

    simple_traction_action_server = Node(
        package='amr_gc250',
        executable='simple_traction_action_server',
        name='simple_traction_action_server',
        output='screen',
        parameters=[{
            'robot_ip': LaunchConfiguration('robot_ip'),
            'robot_port': LaunchConfiguration('robot_port'),
            'login_id': LaunchConfiguration('login_id'),
            'login_pwd': LaunchConfiguration('login_pwd'),
            'default_distance': LaunchConfiguration('simple_traction_distance'),
            'move_speed': LaunchConfiguration('simple_traction_speed'),
            'move_accel': LaunchConfiguration('simple_traction_accel'),
            'move_rspeed': LaunchConfiguration('simple_traction_rspeed'),
            'move_raccel': LaunchConfiguration('simple_traction_raccel'),
            'move_stop_distance': LaunchConfiguration('simple_traction_stop_distance'),
            'move_avoidance': LaunchConfiguration('simple_traction_avoidance'),
            'tolerance_radius': LaunchConfiguration('simple_traction_tolerance'),
        }]
    )

    spin_action_server = Node(
        package='amr_gc250',
        executable='spin_action_server',
        name='spin_action_server',
        output='screen',
        parameters=[{
            'robot_ip': LaunchConfiguration('robot_ip'),
            'robot_port': LaunchConfiguration('robot_port'),
            'login_id': LaunchConfiguration('login_id'),
            'login_pwd': LaunchConfiguration('login_pwd'),
            'default_angle_rad': LaunchConfiguration('spin_angle_rad'),
            'move_speed': LaunchConfiguration('spin_speed'),
            'move_accel': LaunchConfiguration('spin_accel'),
            'move_rspeed': LaunchConfiguration('spin_rspeed'),
            'move_raccel': LaunchConfiguration('spin_raccel'),
            'move_stop_distance': LaunchConfiguration('spin_stop_distance'),
            'move_avoidance': LaunchConfiguration('spin_avoidance'),
            'tolerance_radius': LaunchConfiguration('spin_tolerance'),
        }]
    )

    wait_action_server = Node(
        package='amr_gc250',
        executable='wait_action_server',
        name='wait_action_server',
        output='screen',
    )

    dock_action_server = Node(
        package='amr_gc250',
        executable='dock_action_server',
        name='dock_action_server',
        output='screen',
        parameters=[{
            'robot_ip': LaunchConfiguration('robot_ip'),
            'robot_port': LaunchConfiguration('robot_port'),
            'concert_ip': LaunchConfiguration('concert_ip'),
            'concert_port': LaunchConfiguration('concert_port'),
            'map_id': LaunchConfiguration('map_id'),
            'login_id': LaunchConfiguration('login_id'),
            'login_pwd': LaunchConfiguration('login_pwd'),
            'api_key': LaunchConfiguration('api_key'),
            'default_marker': LaunchConfiguration('dock_marker'),
            'default_marker_id': LaunchConfiguration('dock_marker_id'),
            'default_direction': LaunchConfiguration('dock_direction'),
            'approach_distance': LaunchConfiguration('dock_approach_distance'),
        }]
    )

    park_action_server = Node(
        package='amr_gc250',
        executable='park_action_server',
        name='park_action_server',
        output='screen',
        parameters=[{
            'concert_ip': LaunchConfiguration('concert_ip'),
            'concert_port': LaunchConfiguration('concert_port'),
            'login_id': LaunchConfiguration('login_id'),
            'api_key': LaunchConfiguration('api_key'),
            'task_name': LaunchConfiguration('park_task_name'),
            'worker_name': LaunchConfiguration('park_worker_name'),
            'default_resource': LaunchConfiguration('park_resource'),
            'method': LaunchConfiguration('park_method'),
            'direction': LaunchConfiguration('park_direction'),
            'move_direction': LaunchConfiguration('park_move_direction'),
            'finishing_timeout': LaunchConfiguration('park_finishing_timeout'),
            'do_move': LaunchConfiguration('park_do_move'),
            'priority': LaunchConfiguration('park_priority'),
            'title_prefix': LaunchConfiguration('park_title_prefix'),
            'request_timeout': LaunchConfiguration('park_request_timeout'),
            'wait_for_idle': LaunchConfiguration('park_wait_for_idle'),
            'idle_wait_timeout': LaunchConfiguration('park_idle_wait_timeout'),
            'idle_poll_interval': LaunchConfiguration('park_idle_poll_interval'),
            'require_non_idle_before_success': LaunchConfiguration(
                'park_require_non_idle_before_success'
            ),
        }]
    )

    return LaunchDescription([
        # Common args
        robot_ip_arg,
        robot_port_arg,
        concert_ip_arg,
        concert_port_arg,
        map_id_arg,
        login_id_arg,
        login_pwd_arg,
        api_key_arg,

        # Move args
        move_waypoint_arg,
        move_speed_arg,
        move_accel_arg,
        move_rspeed_arg,
        move_raccel_arg,
        move_stop_distance_arg,
        move_avoidance_arg,

        # CNC Dock args
        cnc_dock_waypoint_arg,
        cnc_dock_speed_arg,
        cnc_dock_accel_arg,
        cnc_dock_rspeed_arg,
        cnc_dock_raccel_arg,
        cnc_dock_stop_distance_arg,
        cnc_dock_avoidance_arg,

        # CNC Dock V2 args
        cnc_dock_v2_approach_distance_arg,

        # Dock (Charging) args
        dock_marker_arg,
        dock_marker_id_arg,
        dock_direction_arg,
        dock_approach_distance_arg,

        # Park args
        park_task_name_arg,
        park_worker_name_arg,
        park_resource_arg,
        park_method_arg,
        park_direction_arg,
        park_move_direction_arg,
        park_finishing_timeout_arg,
        park_do_move_arg,
        park_priority_arg,
        park_title_prefix_arg,
        park_request_timeout_arg,
        park_wait_for_idle_arg,
        park_idle_wait_timeout_arg,
        park_idle_poll_interval_arg,
        park_require_non_idle_before_success_arg,

        # Simple traction args
        simple_traction_distance_arg,
        simple_traction_speed_arg,
        simple_traction_accel_arg,
        simple_traction_rspeed_arg,
        simple_traction_raccel_arg,
        simple_traction_stop_distance_arg,
        simple_traction_avoidance_arg,
        simple_traction_tolerance_arg,

        # Spin args
        spin_angle_arg,
        spin_speed_arg,
        spin_accel_arg,
        spin_rspeed_arg,
        spin_raccel_arg,
        spin_stop_distance_arg,
        spin_avoidance_arg,
        spin_tolerance_arg,

        # Nodes
        wait_action_server,
        move_action_server,
        cnc_dock_action_server,
        cnc_dock_v2_action_server,
        dock_action_server,
        park_action_server,
        unpark_action_server,
        simple_traction_action_server,
        spin_action_server,
    ])
