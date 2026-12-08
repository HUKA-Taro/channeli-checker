import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import runtime_supervisor as supervisor
import runtime_control as control


class WorkerWatchdogTests(unittest.TestCase):
    def exercise_stalls(self, admin_restart=False, advance_once=False):
        clock = [0]
        workers = []
        with tempfile.TemporaryDirectory() as directory:
            runtime = Path(directory)

            class Event:
                def is_set(self):
                    return False

                def wait(self, seconds):
                    # Land exactly on the 300-second freshness boundary, where
                    # elapsed time alone must not erase prior stall failures.
                    clock[0] += 30
                    if clock[0] > 5000:
                        raise AssertionError('Repeated stalls never reached bootstrap recovery')
                    return False

            def start_worker(*args, **kwargs):
                worker = SimpleNamespace(pid=len(workers) + 1, poll=lambda: None,
                                         first_cycle_at=clock[0])
                workers.append(worker)
                if admin_restart and len(workers) == 1:
                    (runtime / 'restart-worker').touch()
                return worker

            def read_state(name):
                if name == 'worker-health.json':
                    first = workers[-1].first_cycle_at
                    advanced = advance_once and clock[0] - first >= 30
                    return {'pid': workers[-1].pid, 'cycles': 2 if advanced else 1,
                            'last_cycle_at': first + (30 if advanced else 0)}
                return {}

            class ActivePowerController:
                mode = 'active'
                config_sync_pending = False
                client = None
                cleanup_pending = False
                cleanup_generation = 0
                def __init__(self, *_args): pass
                def poll(self, **_kwargs): return {'transition': None}
                def cleanup_state(self): return self.cleanup_pending, self.cleanup_generation

            with (
                patch.object(supervisor, 'RUNTIME', runtime),
                patch.object(control, 'RUNTIME', runtime),
                patch.object(supervisor, 'configure_logging'),
                patch.object(supervisor.signal, 'signal'),
                patch.object(supervisor.threading, 'Event', Event),
                patch.object(supervisor.time, 'monotonic', side_effect=lambda: clock[0]),
                patch.object(supervisor.time, 'time', side_effect=lambda: clock[0]),
                patch.object(supervisor, 'scheduler_interval', return_value=5),
                patch.object(supervisor, 'python_for', return_value=Path('python')),
                patch.object(supervisor, 'git', return_value='commit'),
                patch.object(supervisor, 'release_metadata', return_value={'version': 'v1.1.7', 'commit': 'commit'}),
                patch.object(supervisor, 'bootstrap_metadata', return_value={'version': 'v1.1.7', 'commit': 'commit'}),
                patch.object(supervisor, 'PowerController', ActivePowerController),
                patch.object(supervisor, 'read_json', side_effect=read_state),
                patch.object(supervisor, 'write_json'),
                patch.object(supervisor, 'stage_update', return_value=None),
                patch.object(supervisor, 'stop_worker'),
                patch.object(supervisor.subprocess, 'Popen', side_effect=start_worker),
                patch.object(supervisor.sys, 'argv', ['supervisor', 'key.json']),
            ):
                self.assertEqual(supervisor.main(), 1)
        return len(workers)

    def test_repeated_stalls_reach_bootstrap_recovery_despite_brief_readiness(self):
        self.assertEqual(self.exercise_stalls(), 5)

    def test_administrator_restart_does_not_consume_failure_budget(self):
        self.assertEqual(self.exercise_stalls(admin_restart=True), 6)

    def test_one_early_cycle_advance_does_not_clear_later_stall_history(self):
        self.assertEqual(self.exercise_stalls(advance_once=True), 5)


if __name__ == '__main__':
    unittest.main()
