# amr_gc250

GC250 AMR 전용 ROS2 액션 서버 패키지입니다.

현재 액션:
- `/navigate`
- `/navigate_and_dock`
- `/navigate_and_park`
- `/wait_for_charging`
- `/unpark`
- `/spin`
- `/stop`

추가 노드:
- `battery_state_publisher` (`sensor_msgs/BatteryState`를 `battery_state` 토픽으로 publish)
- `location_state_publisher` (`std_msgs/String`을 `agent_location` 토픽으로 publish, FMS marker/resource 기반)

---

## 요구사항

- Ubuntu 22.04
- ROS2 Humble
- Docker Engine + Docker Compose v2 (`docker compose`)
- `navigation_interfaces` 패키지 (별도)

`amr_gc250`는 인터페이스 패키지에 의존합니다:
- `navigation_interfaces`

---

## 워크스페이스 구조

이 레포의 Docker/빌드 기준 워크스페이스 구조:

```text
<ros2_ws>/
  src/
    amr_gc250/
    navigation_interfaces/
```

`docker/docker-compose.yml`의 빌드 컨텍스트가 `../../..`이기 때문에,
`amr_gc250`는 반드시 `src/amr_gc250` 경로에 위치해야 합니다.

`navigation_interfaces`가 다른 경로에 있어도 `.env`에서 경로를 지정하면 빌드 가능합니다.
기본값은 MOMA-LiOps 구조를 따릅니다:
`src/liops-ros-interfaces/navigation/navigation_interfaces`

---

## Docker 빠른 시작 (권장)

### 1) 환경변수 파일 준비

```bash
cd ~/ros2_ws/src/amr_gc250/docker
cp .env.example .env
```

필요 시 `.env`에서 launch 인자 오버라이드:

```env
LAUNCH_FILE=amr_gc250.launch.py
LAUNCH_ARGS=robot_ip:=192.168.0.180 concert_ip:=192.168.0.134 login_id:=GC250-02
ROS_DOMAIN_ID=0
AMR_GC250_SRC_REL=src/amr_gc250
INTERFACES_SRC_REL=src/liops-ros-interfaces/navigation/navigation_interfaces
```

기본값과 다른 레이아웃 예시:

```env
INTERFACES_SRC_REL=src/navigation_interfaces
```

### 2) 실행

```bash
cd ~/ros2_ws/src/amr_gc250/docker
docker compose up --build
```

컨테이너에서 실행되는 명령:

```bash
ros2 launch amr_gc250 amr_gc250.launch.py
```

`battery_state_publisher` 기본 파라미터(`config/amr_gc250.yaml`):
- `worker_name` (비우면 `login_id` 사용)
- `topic_name` (기본: `battery_state`)
- `poll_interval` (기본: `2.0`초)

`wait_for_charging_action_server` 기본 파라미터(`config/amr_gc250.yaml`):
- `action_name` (기본: `/wait_for_charging`)
- `battery_topic` (기본: `battery_state`)
- `target_percent` (기본: `50.0`)
- `feedback_interval` (기본: `0.5`초)
- `battery_stale_sec` (기본: `10.0`초)
- `max_wait_sec` (기본: `-1.0`, 음수면 무제한 대기)

`location_state_publisher` 기본 파라미터(`config/amr_gc250.yaml`):
- `worker_name` (비우면 `login_id` 사용)
- `topic_name` (기본: `agent_location`)
- `poll_interval` (기본: `1.0`초)
- `nearest_max_distance` (기본: `1.0`m)
- `resource_types` (기본: `Marker,Location`)
- 동작:
  1) worker payload에서 현재 location 이름 추출 시 우선 사용
  2) 없으면 worker pose + `req_get_resources`로 가장 가까운 marker/location 추론

`navigate_and_park` / `unpark`의 `task_name` 파라미터는 이제 **선택값**입니다.
- 비우면 worker 정보(`req_get_worker`)에서 task 후보를 자동 추론
- 그래도 못 찾으면 `req_get_tasks(detail=true)`에서 `park/unpark` 액션이 있는 task를 자동 선택
- compose 시에는 가능하면 task `id/_id`를 사용하고, 실패 시 task `name`으로 1회 재시도

### 3) 종료

```bash
cd ~/ros2_ws/src/amr_gc250/docker
docker compose down
```

### 4) 호스트 환경설정 없이 ros2 명령 실행

컨테이너 안에서 `ros2`를 실행하는 래퍼:

```bash
cd ~/ros2_ws/src/amr_gc250/docker
./ros2.sh action list
./ros2.sh action info /navigate_and_park
./ros2.sh action send_goal /navigate_and_park navigation_interfaces/action/Dock "{marker_name: 'CNC_01'}" --feedback
./ros2.sh action send_goal /stop navigation_interfaces/action/Stop "{reason: 'operator_stop'}" --feedback
```

---

## 로컬(비도커) 실행

```bash
source /opt/ros/humble/setup.bash
cd ~/ros2_ws
colcon build --packages-select navigation_interfaces amr_gc250 --symlink-install
source ~/ros2_ws/install/setup.bash
ros2 launch amr_gc250 amr_gc250.launch.py
```

---

## 레포 생성/원격 푸시 절차

아래 절차로 `amr_gc250`를 독립 레포로 관리합니다.

### 1) GitHub에서 빈 레포 생성

예시:
- repo name: `amr_gc250`
- private/public 선택

### 2) 로컬 레포 초기화/커밋

```bash
cd ~/ros2_ws/src/amr_gc250
git init -b main
git add .
git commit -m "Initialize amr_gc250 package repository"
```

### 3) 원격 연결/푸시

```bash
cd ~/ros2_ws/src/amr_gc250
git remote add origin <YOUR_REPO_URL>
git push -u origin main
```

---

## 상위 레포에서 서브모듈로 사용

상위 통합 레포(예: `factory_system`)에서 추천 구조:

```text
factory_system/
  src/
    amr_gc250/               # 이 레포 (submodule)
    navigation_interfaces/   # 인터페이스 레포 (submodule)
    ros2_robot_agent/        # 필요 시
```

### 1) 서브모듈 추가

```bash
cd <factory_system>
git submodule add <AMR_GC250_REPO_URL> src/amr_gc250
git submodule add <NAV_INTERFACES_REPO_URL> src/navigation_interfaces
git submodule update --init --recursive
```

### 2) 빌드

```bash
cd <factory_system>
source /opt/ros/humble/setup.bash
colcon build --packages-select navigation_interfaces amr_gc250 --symlink-install
source install/setup.bash
```

### 3) 실행

```bash
ros2 launch amr_gc250 amr_gc250.launch.py
```

---

## 트러블슈팅

- `Package 'amr_gc250' not found`
  - `source ~/ros2_ws/install/setup.bash` 누락 확인
  - `colcon build` 재실행

- `action type invalid`
  - 인터페이스 타입명이 최신인지 확인
  - `navigation_interfaces` 먼저 빌드했는지 확인

- MCS에서 goal/result 스키마가 안 보임
  - `ros2_robot_agent` 재시작
  - capability 재등록/graph 재배포

---

## 한 PC에서 2번째 AMR/Agent 시뮬레이션 (Docker)

첫 번째 AMR/Agent를 호스트에서 이미 실행 중일 때, 아래 파일로 **두 번째 세트(agent02)** 를 추가 실행할 수 있습니다.

- Compose: `docker/docker-compose.agent02.yml`
- Env 예시: `docker/.env.agent02.example`
- AMR 설정: `config/amr_gc250_agent02.yaml`
- Agent 설정: `docker/config/agent_agent02.yaml`

`docker-compose.agent02.yml`에는 아래 3개가 함께 올라옵니다.
- `amr_gc250_agent02` (AMR 액션 서버들)
- `test_actions_wait_agent02` (`test_actions/Wait`, action name: `/test_action`)
- `ros2_robot_agent_agent02` (MCS 연결)

### 1) 로봇별 값 수정

`config/amr_gc250_agent02.yaml`에서 최소 아래 값 수정:
- `robot_ip`
- `login_id`
- `api_key`

### 2) env 파일 준비

```bash
cd ~/ros2_ws/src/amr_gc250/docker
cp .env.agent02.example .env.agent02
```

필요 시 `.env.agent02`에서 아래 수정:
- `ROBOT_AGENT_SERVER_IP` (MCS 서버 IP)
- `ROBOT_AGENT_ID`, `ROBOT_AGENT_NAME`, `ROBOT_AGENT_STATE_PREFIX` (고유값)
- `ROS_DOMAIN_ID_AGENT02` (기본 11, 기존 AMR과 분리 권장)
- `ROS_LOCALHOST_ONLY_AGENT02` (기본 1)

### 3) 실행

```bash
cd ~/ros2_ws/src/amr_gc250/docker
docker compose --env-file .env.agent02 -f docker-compose.agent02.yml up -d --build
```

### 4) 종료

```bash
cd ~/ros2_ws/src/amr_gc250/docker
docker compose --env-file .env.agent02 -f docker-compose.agent02.yml down
```

### 참고

- `ROS_DOMAIN_ID_AGENT02`를 기존 로봇과 다르게 두면 액션 토픽 충돌을 방지할 수 있습니다.
- `ROBOT_AGENT_ID/NAME`은 반드시 고유하게 유지하세요(예: `agent002`).

---

## Update Note (2026-03-16)

- `park_action_server`, `unpark_action_server` 기본 `task_name`을
  `MOMA_liops`로 변경
  - 파일:
    - `config/amr_gc250.yaml`
    - `config/amr_gc250_agent02.yaml`

- Concert 로그인(`req_login_api`) 간헐 실패(SAS0014) 대응 retry 추가
  - 적용:
    - `amr_gc250/navigate_and_park_action_server.py`
    - `amr_gc250/unpark_action_server.py`
    - `amr_gc250/fms_client.py` (Concert 로그인 공통 retry)
  - 동작:
    - 로그인 실패 시 재시도 + 재연결(backoff) 후 재로그인
    - 비일시 오류는 즉시 실패 처리
