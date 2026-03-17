#!/usr/bin/env python3
"""
FMS Client - WebSocket communication with Yujin Robot FMS
"""

import asyncio
import websockets
import websocket  # websocket-client (sync)
import json
import sys
import time
from typing import Optional, Dict, Any, Tuple, Callable

def debug_log(msg):
    print(f"[FMSClient] {msg}", file=sys.stderr, flush=True)


class FMSClient:
    """FMS WebSocket Client for Robot Control"""

    def __init__(
        self,
        robot_ip: str,
        robot_port: int = 10900,
        concert_ip: str = "",
        concert_port: int = 10602,
        login_id: str = "",
        login_pwd: str = "",
        api_key: str = ""
    ):
        self.robot_ip = robot_ip
        self.robot_port = robot_port
        self.concert_ip = concert_ip or robot_ip
        self.concert_port = concert_port
        self.login_id = login_id
        self.login_pwd = login_pwd
        self.api_key = api_key

        self.robot_uri = f"ws://{robot_ip}:{robot_port}"
        self.concert_uri = f"ws://{self.concert_ip}:{concert_port}"

        self.robot_ws = None  # websocket-client connection (sync)
        self._last_robot_pose = None  # cached pose from login or feedback

    # ========================================
    # Robot Client API (Port 10900) - Synchronous
    # ========================================

    def connect_robot_sync(self) -> bool:
        """Connect to Robot Client Service API (synchronous)"""
        try:
            debug_log(f"Connecting to Robot: {self.robot_uri}")
            self.robot_ws = websocket.create_connection(self.robot_uri, timeout=10)
            return self._robot_login_sync()
        except Exception as e:
            debug_log(f"Robot connection failed: {e}")
            return False

    def _robot_login_sync(self) -> bool:
        """Login to Robot Client Service API (synchronous)"""
        if not self.robot_ws:
            return False

        login_msg = {
            "msg_type": "command",
            "msg_body": {
                "name": "login",
                "params": {
                    "login_id": self.login_id,
                    "login_pwd": self.login_pwd
                }
            },
            "msg_uuid": "login_1",
            "msg_ver": "1.0"
        }

        self.robot_ws.send(json.dumps(login_msg))

        got_ack = False
        got_result = False

        while not (got_ack and got_result):
            resp = self.robot_ws.recv()
            data = json.loads(resp)
            msg_type = data.get("msg_type")
            msg_uuid = data.get("msg_uuid", "")

            if msg_uuid != "login_1":
                continue

            body = data.get("msg_body", data)
            result = body.get("result")

            if msg_type == "ack":
                got_ack = True
                if result != "success":
                    debug_log(f"Robot login ack failed: {result}")
                    return False

            elif msg_type == "result":
                got_result = True
                if result != "success":
                    debug_log(f"Robot login result failed: {result}")
                    return False
                # Extract robot pose from login result
                pose = self._extract_pose_from_msg(data)
                if pose:
                    self._last_robot_pose = pose
                    debug_log(f"Got initial robot pose from login: {pose}")

        debug_log("Robot login successful")
        return True

    def get_robot_pose_sync(self, timeout: float = 5.0) -> Optional[Dict[str, float]]:
        """Get current robot pose (synchronous)

        Returns cached pose from login result, or scans feedback messages.
        On port 10900, the login result contains worker_info.pose.
        """
        # First: return cached pose from login if available
        if self._last_robot_pose:
            debug_log(f"Using cached robot pose: {self._last_robot_pose}")
            return self._last_robot_pose

        # Fallback: scan incoming messages for pose
        if not self.robot_ws:
            return None

        self.robot_ws.settimeout(timeout)
        msg_count = 0
        try:
            while msg_count < 30:
                resp = self.robot_ws.recv()
                data = json.loads(resp)
                msg_count += 1

                pose = self._extract_pose_from_msg(data)
                if pose:
                    self._last_robot_pose = pose
                    debug_log(f"Found robot pose in msg #{msg_count}: {pose}")
                    return pose

        except websocket.WebSocketTimeoutException:
            debug_log(f"Timeout getting robot pose after {msg_count} messages")
            return None
        except Exception as e:
            debug_log(f"Get robot pose failed: {e}")
            return None

    def _extract_pose_from_msg(self, data: dict) -> Optional[Dict[str, float]]:
        """Try to extract robot pose from a message, checking all known formats.

        Port 10900 (Rocon Client Service API) formats:
        - Login result: msg_body.data_contents.worker_info.pose
        - Periodic feedback (name=common): msg_body.worker_info.pose
        """
        body = data.get("msg_body", {})
        if not isinstance(body, dict):
            return None

        robot_pose = None

        # Format 1: msg_body.worker_info.pose (periodic feedback)
        worker_info = body.get("worker_info", {})
        if isinstance(worker_info, dict) and "pose" in worker_info:
            robot_pose = worker_info["pose"]

        # Format 2: msg_body.data_contents.worker_info.pose (login result)
        if not robot_pose:
            data_contents = body.get("data_contents", {})
            if isinstance(data_contents, dict):
                wi = data_contents.get("worker_info", {})
                if isinstance(wi, dict) and "pose" in wi:
                    robot_pose = wi["pose"]

        if robot_pose and isinstance(robot_pose, dict) and "x" in robot_pose:
            return {
                "x": float(robot_pose.get("x", 0.0)),
                "y": float(robot_pose.get("y", 0.0)),
                "theta": float(robot_pose.get("theta", 0.0))
            }
        return None

    def send_move_ext_sync(
        self,
        pose: Dict[str, float],
        speed: float = 1.0,
        accel: float = 0.7,
        rspeed: float = 0.5,
        raccel: float = 0.5,
        stop_distance: float = 1.0,
        avoidance: str = "active",
        direction: Optional[str] = None,
        uuid: str = "move_1"
    ) -> bool:
        """Send simple move command (synchronous)

        Uses simple move format. Only pose is sent to the robot.
        For speed/avoidance control, use send_move_ext_waypoint_sync instead.
        """
        if not self.robot_ws:
            return False

        params = {
            "pose": pose
        }

        if direction:
            params["direction"] = direction

        msg = {
            "msg_type": "command",
            "msg_body": {
                "name": "move",
                "params": params
            },
            "msg_uuid": uuid,
            "msg_ver": "1.0"
        }

        debug_log(f"Sending move command to {pose}")
        self.robot_ws.send(json.dumps(msg))
        return True

    def send_move_ext_waypoint_sync(
        self,
        pose: Dict[str, float],
        speed: float = 1.0,
        accel: float = 0.7,
        rspeed: float = 0.5,
        raccel: float = 0.5,
        stop_distance: float = 1.0,
        avoidance: str = "active",
        tolerance_radius: float = 0.1,
        tolerance_max_trial: int = 3,
        tolerance_timeout: float = 10.0,
        just_in_goal: bool = True,
        seamless: bool = False,
        direction: Optional[str] = None,
        pose_only: bool = False,
        motion_params_only: bool = False,
        uuid: str = "move_ext_1"
    ) -> bool:
        """Send move_ext command with full waypoint params (synchronous)

        Uses move_ext waypoint format which supports speed, avoidance,
        stop_distance parameters on port 10900.
        """
        if not self.robot_ws:
            return False

        waypoint = {"pose": pose}
        if not pose_only:
            if motion_params_only:
                waypoint["params"] = {
                    "speed": speed,
                    "accel": accel,
                    "rspeed": rspeed,
                    "raccel": raccel,
                }
                if direction:
                    waypoint["params"]["direction"] = direction
            else:
                waypoint.update({
                    "seamless": seamless,
                    "tolerance": {
                        "radius": tolerance_radius,
                        "max_trial": tolerance_max_trial,
                        "timeout": tolerance_timeout,
                        "just_in_goal": just_in_goal
                    },
                    "params": {
                        "avoidance": avoidance,
                        "stop_distance": stop_distance,
                        "speed": speed,
                        "accel": accel,
                        "rspeed": rspeed,
                        "raccel": raccel
                    }
                })
                if direction:
                    waypoint["params"]["direction"] = direction

        msg = {
            "msg_type": "command",
            "msg_body": {
                "name": "move_ext",
                "params": {
                    "waypoints": [waypoint]
                }
            },
            "msg_uuid": uuid,
            "msg_ver": "1.0"
        }

        debug_log(f"Sending move_ext waypoint to {pose}")
        if pose_only:
            debug_log("Params: pose-only mode enabled")
        elif motion_params_only:
            debug_log(
                f"Params: motion-only mode enabled (speed={speed}, accel={accel}, "
                f"rspeed={rspeed}, raccel={raccel}, direction={direction or '-'})"
            )
        else:
            debug_log(
                f"Params: speed={speed}, avoidance={avoidance}, stop_distance={stop_distance}, "
                f"seamless={seamless}, direction={direction or '-'}"
            )
        self.robot_ws.send(json.dumps(msg))
        return True

    def wait_for_move_result_sync(
        self,
        uuid: str = "move_1",
        timeout: float = 300.0,
        feedback_callback=None
    ) -> Tuple[bool, str]:
        """Wait for move command result (synchronous)"""
        if not self.robot_ws:
            return False, "Not connected"

        self.robot_ws.settimeout(timeout)

        try:
            while True:
                resp = self.robot_ws.recv()
                data = json.loads(resp)
                msg_type = data.get("msg_type")
                msg_uuid = data.get("msg_uuid", "")

                if msg_type == "notice":
                    continue

                if msg_uuid != uuid:
                    continue

                body = data.get("msg_body", data)

                if msg_type == "ack":
                    result = body.get("result")
                    debug_log(f"Move ack: {result}")
                    if result != "success":
                        error = body.get("error_info", {}) or {}
                        debug_log(f"Move ack error_info: {error}")
                        return False, error.get("description", result)

                elif msg_type == "cmd_feedback":
                    feedback = body.get("feedback", "")
                    seq = body.get("seq_num", 0)
                    if feedback_callback:
                        feedback_callback(feedback, seq)

                elif msg_type in ["cmd_result", "result"]:
                    result = body.get("result")
                    error = body.get("error_info", {}) or {}
                    desc = error.get("description", "")
                    debug_log(f"Move result: {result}, error_info: {error}")

                    if result == "success":
                        return True, "Move completed"
                    else:
                        return False, desc or result

        except websocket.WebSocketTimeoutException:
            return False, "Timeout"
        except Exception as e:
            return False, str(e)

    def send_stop_sync(self, uuid: str = "stop_1") -> bool:
        """Send stop command (synchronous)"""
        if not self.robot_ws:
            return False

        msg = {
            "msg_type": "command",
            "msg_body": {"name": "stop"},
            "msg_uuid": uuid,
            "msg_ver": "1.0"
        }

        self.robot_ws.send(json.dumps(msg))
        return True

    def wait_for_stop_result_sync(
        self,
        uuid: str = "stop_1",
        timeout: float = 10.0,
    ) -> Tuple[bool, str]:
        """Wait for stop command ack/result (synchronous)."""
        if not self.robot_ws:
            return False, "Not connected"

        self.robot_ws.settimeout(timeout)

        got_ack = False

        try:
            while True:
                resp = self.robot_ws.recv()
                data = json.loads(resp)
                msg_type = data.get("msg_type")
                msg_uuid = data.get("msg_uuid", "")

                if msg_type == "notice":
                    continue

                if msg_uuid != uuid:
                    continue

                body = data.get("msg_body", data)
                result = body.get("result")

                if msg_type == "ack":
                    got_ack = True
                    if result != "success":
                        error = body.get("error_info", {}) or {}
                        return False, error.get("description", result or "stop ack failed")

                elif msg_type in ["cmd_result", "result"]:
                    if result == "success":
                        return True, "Stop completed"
                    error = body.get("error_info", {}) or {}
                    return False, error.get("description", result or "stop failed")

                # Some firmwares may return only ack for stop.
                if got_ack:
                    return True, "Stop acknowledged"

        except websocket.WebSocketTimeoutException:
            if got_ack:
                return True, "Stop acknowledged (result timeout)"
            return False, "Stop timeout"
        except Exception as e:
            return False, str(e)

    def send_dock_sync(
        self,
        marker_id: str,
        direction: str = "forward",
        uuid: str = "dock_1",
        pose: Optional[Dict[str, float]] = None,
        marker_no: int = 0,
        marker_rid: int = 4,
        marker_z: float = 0.37,
        marker_rx: float = -1.5707963267948966,
        marker_ry: float = 0.0,
        marker_rz: float = -1.5707963267948966,
        barrier_x: float = -2.0,
        chargeable: bool = True,
        use_docker: bool = True,
        parking_type: str = "Front",
        charge_switch: bool = True,
        method: str = "marker",
        full_format: bool = True
    ) -> bool:
        """Send dock command (synchronous)

        Args:
            marker_id: Marker ID (e.g. "36")
            direction: "forward" or "backward"
            uuid: Command UUID
            pose: Charger position {x, y, theta} - used in full format
            marker_*: Marker geometry params
            full_format: True=developer dock format, False=simple format
        """
        if not self.robot_ws:
            return False

        if full_format and pose:
            # Full dock command format (developer mode)
            msg = {
                "msg_type": "command",
                "msg_body": {
                    "name": "dock",
                    "params": {
                        "pose": {
                            "x": pose.get("x", 0),
                            "y": pose.get("y", 0),
                            "theta": pose.get("theta", 0)
                        },
                        "direction": direction,
                        "barrier_x": barrier_x,
                        "chargeable": chargeable,
                        "use_docker": use_docker,
                        "parking_offset": {"x": 0, "y": 0, "theta": 0},
                        "parking_type": parking_type,
                        "no_markers": 1,
                        "markers": [
                            {
                                "no": marker_no,
                                "id": int(marker_id),
                                "rid": marker_rid,
                                "x": 0,
                                "y": 0,
                                "z": marker_z,
                                "rx": marker_rx,
                                "ry": marker_ry,
                                "rz": marker_rz
                            }
                        ],
                        "charge_switch": charge_switch,
                        "method": method,
                        "line": None,
                        "station": None
                    }
                },
                "msg_uuid": uuid,
                "msg_ver": "1.0"
            }
        else:
            # Simple dock command format
            msg = {
                "msg_type": "command",
                "msg_body": {
                    "name": "dock",
                    "params": {
                        "marker_id": str(marker_id),
                        "direction": direction
                    }
                },
                "msg_uuid": uuid,
                "msg_ver": "1.0"
            }

        debug_log(f"Sending dock command: marker_id={marker_id}, direction={direction}, full_format={full_format}")
        self.robot_ws.send(json.dumps(msg))
        return True

    def wait_for_dock_result_sync(
        self,
        uuid: str = "dock_1",
        timeout: float = 300.0,
        feedback_callback=None
    ) -> Tuple[bool, str]:
        """Wait for dock command result (synchronous)"""
        if not self.robot_ws:
            return False, "Not connected"

        self.robot_ws.settimeout(timeout)

        try:
            while True:
                resp = self.robot_ws.recv()
                data = json.loads(resp)
                msg_type = data.get("msg_type")
                msg_uuid = data.get("msg_uuid", data.get("uuid", ""))

                if msg_type == "notice":
                    continue

                if msg_uuid != uuid:
                    continue

                # Handle different response formats
                result = data.get("result")
                if result is None:
                    body = data.get("msg_body", {})
                    result = body.get("result")

                if msg_type == "ack":
                    debug_log(f"Dock ack: {result}")
                    if result != "success":
                        error = data.get("error_info", {}) or {}
                        debug_log(f"Dock ack error_info: {error}")
                        return False, error.get("description", result or "ack failed")

                elif msg_type == "cmd_feedback":
                    feedback = data.get("feedback", "")
                    seq = data.get("seq_num", 0)
                    debug_log(f"Dock feedback [{seq}]: {feedback}")
                    if feedback_callback:
                        feedback_callback(feedback, seq)

                elif msg_type in ["cmd_result", "result"]:
                    error = data.get("error_info", {}) or {}
                    desc = error.get("description", "")
                    debug_log(f"Dock result: {result}, error_info: {error}")

                    if result == "success":
                        return True, "Dock completed"
                    else:
                        return False, desc or result or "dock failed"

        except websocket.WebSocketTimeoutException:
            return False, "Timeout"
        except Exception as e:
            return False, str(e)

    def close_robot_sync(self):
        """Close robot connection"""
        if self.robot_ws:
            self.robot_ws.close()
            self.robot_ws = None

    # Async wrappers for compatibility
    async def connect_robot(self) -> bool:
        return self.connect_robot_sync()

    async def send_move_ext(self, **kwargs) -> bool:
        return self.send_move_ext_sync(**kwargs)

    async def send_move_ext_waypoint(self, **kwargs) -> bool:
        return self.send_move_ext_waypoint_sync(**kwargs)

    async def wait_for_move_result(self, **kwargs) -> Tuple[bool, str]:
        return self.wait_for_move_result_sync(**kwargs)

    async def send_stop(self, **kwargs) -> bool:
        return self.send_stop_sync(**kwargs)

    async def wait_for_stop_result(self, **kwargs) -> Tuple[bool, str]:
        return self.wait_for_stop_result_sync(**kwargs)

    async def close_robot(self):
        self.close_robot_sync()

    # ========================================
    # Concert API (Port 20002) - Synchronous
    # ========================================

    @staticmethod
    def _concert_login_error_text(error: object) -> str:
        if isinstance(error, dict):
            code = str(error.get("code", "")).strip()
            msg = str(error.get("message", "")).strip()
            if code and msg:
                return f"{code}: {msg}"
            if msg:
                return msg
            if code:
                return code
            return json.dumps(error, ensure_ascii=False)
        return str(error).strip()

    @staticmethod
    def _is_transient_concert_login_error(error: object) -> bool:
        text = FMSClient._concert_login_error_text(error).lower()
        return (
            "sas0014" in text
            or "not found user info" in text
            or "socket" in text
            or "timeout" in text
            or "connection" in text
        )

    @staticmethod
    def _is_transient_concert_error(error: object) -> bool:
        text = FMSClient._concert_login_error_text(error).lower()
        return (
            "sas0014" in text
            or "sas0008" in text
            or "not found user info" in text
            or "worker-service error" in text
            or "socket" in text
            or "timeout" in text
            or "connection" in text
            or "broken pipe" in text
            or "already closed" in text
            or "reset by peer" in text
        )

    def _concert_login_sync(
        self,
        ws_factory: Callable[[], websocket.WebSocket],
        retries: int = 4,
        retry_delay: float = 0.3,
    ) -> tuple[bool, Optional[websocket.WebSocket]]:
        if not self.api_key:
            debug_log("No api_key!")
            return False, None

        attempts = max(1, int(retries))
        last_error = ""
        ws = None
        for attempt in range(1, attempts + 1):
            try:
                if ws is None:
                    ws = ws_factory()
                login_msg = {
                    "uuid": f"concert_login_{attempt}",
                    "method": "req_login_api",
                    "params": {"apikey": self.api_key},
                    "timestamp": 0
                }
                ws.send(json.dumps(login_msg))
                resp = ws.recv()
                data = json.loads(resp)
                if data.get("isSuccess", False):
                    return True, ws

                error = data.get("error")
                last_error = self._concert_login_error_text(error)
                if not self._is_transient_concert_login_error(error):
                    debug_log(f"Concert login failed: {last_error}")
                    try:
                        ws.close()
                    except Exception:
                        pass
                    return False, None
            except Exception as e:
                last_error = str(e)
                if not self._is_transient_concert_login_error(last_error):
                    debug_log(f"Concert login failed: {last_error}")
                    try:
                        if ws is not None:
                            ws.close()
                    except Exception:
                        pass
                    return False, None

            if attempt < attempts:
                try:
                    if ws is not None:
                        ws.close()
                except Exception:
                    pass
                ws = None
                time.sleep(retry_delay * attempt)

        try:
            if ws is not None:
                ws.close()
        except Exception:
            pass
        debug_log(f"Concert login failed after {attempts} attempts: {last_error}")
        return False, None

    def get_waypoint_pose_sync(
        self,
        waypoint_name: str,
        map_id: Optional[str] = None
    ) -> Optional[Dict[str, float]]:
        """Get waypoint pose from Concert API (synchronous)

        Args:
            waypoint_name: Name of the waypoint/marker
            map_id: Optional map ID to filter resources
        """
        try:
            debug_log(f"Connecting to Concert (sync): {self.concert_uri}")

            # Login (with retry)
            ok, ws = self._concert_login_sync(
                lambda: websocket.create_connection(self.concert_uri, timeout=10)
            )
            if not ok or ws is None:
                return None

            # Get resources
            params = {}
            if map_id:
                params["map_id"] = map_id

            req_msg = {
                "uuid": "get_resources_1",
                "method": "req_get_resources",
                "params": params,
                "timestamp": 0
            }
            debug_log(f"Sending req_get_resources: {params}")
            ws.send(json.dumps(req_msg))

            # Wait for response
            while True:
                resp = ws.recv()
                data = json.loads(resp)

                if data.get("method") == "res_get_resources":
                    payload = data.get("payload", {})
                    # Search in Location (waypoints) and Marker
                    for resource_type in ["Location", "Marker"]:
                        resources = payload.get(resource_type, [])
                        for resource in resources:
                            if resource.get("name") == waypoint_name:
                                debug_log(f"Found resource '{waypoint_name}' in {resource_type}")
                                debug_log(f"Full resource data keys: {list(resource.keys())}")
                                debug_log(f"Full resource data: {json.dumps(resource, indent=2, default=str)}")

                                pose = resource.get("pose", {})
                                debug_log(f"Using pose: {pose}")

                                ws.close()
                                return {
                                    "x": pose.get("x", 0.0),
                                    "y": pose.get("y", 0.0),
                                    "theta": pose.get("theta", 0.0)
                                }
                    ws.close()
                    return None

        except Exception as e:
            debug_log(f"Get waypoint failed: {e}")
            import traceback
            debug_log(traceback.format_exc())
            return None

    def get_resources_sync(
        self,
        map_id: Optional[str] = None
    ) -> Optional[Dict[str, Any]]:
        """Get all resources from Concert API (synchronous)."""
        try:
            ok, ws = self._concert_login_sync(
                lambda: websocket.create_connection(self.concert_uri, timeout=10)
            )
            if not ok or ws is None:
                return None

            params = {}
            if map_id:
                params["map_id"] = map_id

            req_msg = {
                "uuid": "get_resources_all",
                "method": "req_get_resources",
                "params": params,
                "timestamp": 0
            }
            ws.send(json.dumps(req_msg))

            while True:
                resp = ws.recv()
                data = json.loads(resp)
                if data.get("method") != "res_get_resources":
                    continue
                if not data.get("isSuccess", True):
                    ws.close()
                    return None
                payload = data.get("payload") or {}
                ws.close()
                return payload
        except Exception as e:
            debug_log(f"Get resources failed: {e}")
            return None

    def get_marker_info_sync(
        self,
        marker_name: str,
        map_id: Optional[str] = None
    ) -> Optional[Dict[str, Any]]:
        """Get marker info (including marker_id) from Concert API (synchronous)

        Args:
            marker_name: Name of the marker (e.g., "charge_510")
            map_id: Optional map ID to filter resources

        Returns:
            Dict with marker info including 'marker_id', 'pose', etc. or None
        """
        try:
            debug_log(f"Getting marker info for: {marker_name}")

            # Login (with retry)
            ok, ws = self._concert_login_sync(
                lambda: websocket.create_connection(self.concert_uri, timeout=10)
            )
            if not ok or ws is None:
                return None

            # Get resources
            params = {}
            if map_id:
                params["map_id"] = map_id

            req_msg = {
                "uuid": "get_marker_info",
                "method": "req_get_resources",
                "params": params,
                "timestamp": 0
            }
            ws.send(json.dumps(req_msg))

            # Wait for response
            while True:
                resp = ws.recv()
                data = json.loads(resp)

                if data.get("method") == "res_get_resources":
                    payload = data.get("payload", {})
                    # Search in Marker resources
                    markers = payload.get("Marker", [])
                    for marker in markers:
                        if marker.get("name") == marker_name:
                            # marker_id is in marker_value.id
                            marker_value = marker.get("marker_value", {})
                            marker_id = marker_value.get("id")
                            pose = marker.get("pose", {})
                            ws.close()
                            debug_log(f"Found marker: {marker_name}, marker_id={marker_id}")
                            return {
                                "marker_id": marker_id,
                                "name": marker_name,
                                "pose": {
                                    "x": pose.get("x", 0.0),
                                    "y": pose.get("y", 0.0),
                                    "theta": pose.get("theta", 0.0)
                                },
                                "raw": marker  # Include raw data for debugging
                            }
                    debug_log(f"Marker not found: {marker_name}")
                    ws.close()
                    return None

        except Exception as e:
            debug_log(f"Get marker info failed: {e}")
            import traceback
            debug_log(traceback.format_exc())
            return None

    def get_worker_info_sync(self, worker_name: str) -> Optional[Dict[str, Any]]:
        """Get worker detail information from Concert API (synchronous)."""
        max_attempts = 3
        last_error = ""
        for attempt in range(1, max_attempts + 1):
            ws = None
            try:
                debug_log(f"Getting worker info for: {worker_name}")

                # Login (with retry)
                ok, ws = self._concert_login_sync(
                    lambda: websocket.create_connection(self.concert_uri, timeout=10)
                )
                if not ok or ws is None:
                    last_error = "concert login failed"
                    if attempt < max_attempts:
                        time.sleep(0.2 * attempt)
                        continue
                    return None

                req_msg = {
                    "uuid": "get_worker_info",
                    "method": "req_get_worker",
                    "params": {"name": worker_name},
                    "timestamp": 0
                }
                ws.send(json.dumps(req_msg))

                while True:
                    resp = ws.recv()
                    data = json.loads(resp)
                    if data.get("method") == "res_get_worker":
                        if not data.get("isSuccess", False):
                            last_error = self._concert_login_error_text(data.get("error"))
                            break
                        payload = data.get("payload") or {}
                        if payload:
                            return payload
                        last_error = f"worker payload empty: {worker_name}"
                        break

            except Exception as e:
                last_error = str(e)
            finally:
                try:
                    if ws is not None:
                        ws.close()
                except Exception:
                    pass

            debug_log(
                f"Get worker info failed (attempt {attempt}/{max_attempts}): {last_error}"
            )
            if attempt < max_attempts and self._is_transient_concert_error(last_error):
                time.sleep(0.2 * attempt)
                continue
            break

        return None

    def get_current_map_id_sync(self, worker_name: str) -> Optional[str]:
        """Get current map ID from worker location information."""
        worker = self.get_worker_info_sync(worker_name)
        if not worker:
            return None

        type_specific = worker.get("type_specific") or {}
        location = type_specific.get("location") or {}
        map_id = (
            location.get("map")
            or location.get("map_id")
            or worker.get("map_id")
        )
        if map_id is None:
            return None
        return str(map_id)

    # Async wrappers for compatibility
    async def get_marker_info(
        self,
        marker_name: str,
        map_id: Optional[str] = None
    ) -> Optional[Dict[str, Any]]:
        """Get marker info from Concert API (async wrapper)"""
        return self.get_marker_info_sync(marker_name, map_id)

    async def send_dock(self, **kwargs) -> bool:
        return self.send_dock_sync(**kwargs)

    async def wait_for_dock_result(self, **kwargs) -> Tuple[bool, str]:
        return self.wait_for_dock_result_sync(**kwargs)

    async def get_waypoint_pose(
        self,
        waypoint_name: str,
        map_id: Optional[str] = None
    ) -> Optional[Dict[str, float]]:
        """Get waypoint pose from Concert API (async wrapper)"""
        return self.get_waypoint_pose_sync(waypoint_name, map_id)

    async def get_worker_info(self, worker_name: str) -> Optional[Dict[str, Any]]:
        """Get worker detail information from Concert API (async wrapper)."""
        return self.get_worker_info_sync(worker_name)

    async def get_current_map_id(self, worker_name: str) -> Optional[str]:
        """Get current map ID from worker location (async wrapper)."""
        return self.get_current_map_id_sync(worker_name)

    async def get_resources(
        self,
        map_id: Optional[str] = None
    ) -> Optional[Dict[str, Any]]:
        """Get all resources from Concert API (async wrapper)."""
        return self.get_resources_sync(map_id)

    async def close_concert(self):
        """Close concert connection (no-op for sync)"""
        pass

    async def close_all(self):
        """Close all connections"""
        self.close_robot_sync()
