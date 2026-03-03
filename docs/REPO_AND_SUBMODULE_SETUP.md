# Repo And Submodule Setup

`amr_gc250`를 독립 레포로 관리하고, 상위 통합 레포에서 서브모듈로 붙이는 절차입니다.

## 1) amr_gc250 레포 초기화

```bash
cd ~/ros2_ws/src/amr_gc250
git init -b main
git add .
git commit -m "Initialize amr_gc250 repository"
```

## 2) 원격 연결

```bash
cd ~/ros2_ws/src/amr_gc250
git remote add origin <AMR_GC250_REPO_URL>
git push -u origin main
```

## 3) 상위 레포 준비

```bash
mkdir -p ~/factory_system/src
cd ~/factory_system
git init -b main
```

## 4) 서브모듈 추가

```bash
cd ~/factory_system
git submodule add <AMR_GC250_REPO_URL> src/amr_gc250
git submodule add <NAV_INTERFACES_REPO_URL> src/navigation_interfaces
git submodule update --init --recursive
```

## 5) 빌드/실행

```bash
cd ~/factory_system
source /opt/ros/humble/setup.bash
colcon build --packages-select navigation_interfaces amr_gc250 --symlink-install
source install/setup.bash
ros2 launch amr_gc250 amr_gc250.launch.py
```

## 6) 도커 실행 (amr_gc250 서브모듈 기준)

```bash
cd ~/factory_system/src/amr_gc250/docker
cp .env.example .env
docker compose up --build
```
