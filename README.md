# amr_gc250

GC250 AMR 전용 ROS2 액션 서버 패키지입니다.

현재 액션:
- `/navigate`
- `/navigate_and_dock`
- `/navigate_and_park`
- `/unpark`
- `/spin`
- `/stop`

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
