from setuptools import find_packages, setup
import os
from glob import glob

package_name = 'amr_gc250'

setup(
    name=package_name,
    version='0.0.1',
    packages=find_packages(exclude=['test']),
    data_files=[
        ('share/ament_index/resource_index/packages',
            ['resource/' + package_name]),
        ('share/' + package_name, ['package.xml']),
        (os.path.join('share', package_name, 'launch'), glob('launch/*.py')),
        (os.path.join('share', package_name, 'config'), glob('config/*.yaml')),
    ],
    install_requires=['setuptools', 'websockets', 'websocket-client'],
    zip_safe=True,
    maintainer='minjoon',
    maintainer_email='minjoon@todo.todo',
    description='FMS Robot Control Action Servers',
    license='Apache-2.0',
    entry_points={
        'console_scripts': [
            'move_action_server = amr_gc250.navigate_action_server:main',
            'dock_action_server = amr_gc250.navigate_and_dock_action_server:main',
            'park_action_server = amr_gc250.navigate_and_park_action_server:main',
            'unpark_action_server = amr_gc250.unpark_action_server:main',
            'spin_action_server = amr_gc250.spin_action_server:main',
            'stop_action_server = amr_gc250.stop_action_server:main',
            'wait_for_charging_action_server = amr_gc250.wait_for_charging_action_server:main',
            'worker_state_publisher = amr_gc250.worker_state_publisher:main',
            'battery_state_publisher = amr_gc250.battery_state_publisher:main',
            'location_state_publisher = amr_gc250.location_state_publisher:main',
        ],
    },
)
