# SPDX-License-Identifier: LGPL-3.0-or-later
"""Public native SIGINT and competing-writer checks on genuine CASA Multi-MS."""

import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time
from contextlib import contextmanager

import casatasks
from casatools import table
import numpy as np

from applycal_mms_oracle import history_messages, referenced_tables
from calibration_lifecycle_oracle import contents, equal, snapshot


def store(path):
    return Path(str(path) + '.flagversions')


def create(root, source, name):
    path = root/f'{name}.mms'
    casatasks.partition(vis=str(source), outputvis=str(path), separationaxis='scan',
                        numsubms=2, disableparallel=True, flagbackup=False)
    parts = referenced_tables(path)
    assert len(parts) == 2
    assert all(contents(part)['FLAG_ROW'].size > 1 for part in parts)
    assert all('CORRECTED_DATA' not in contents(part) for part in parts)
    return path, parts


def log_messages(trace):
    return [str(message) for message in contents(trace)['MESSAGE']]


def history_counts(parts):
    return [history_messages(part, part.parent.parent.name).count('taskname=applycal')
            for part in parts]


def set_trace(root, name):
    trace = root/f'{name}.logtable'
    os.environ.update(CASA_RS_LOG_TABLE=str(trace), CASA_RS_LOG_STDERR_PRIORITY='off',
                      CASA_RS_LOG_TABLE_PRIORITY='DEBUG')
    return trace


def applied(parts, expected_parts):
    for part, expected in zip(parts, expected_parts, strict=True):
        assert contents(part).keys() == contents(expected).keys()
        equal(part, expected)
        assert not store(part).exists()


def backup(path, expected, version):
    output = store(path)/f'flags.applycal_{version}'
    assert contents(output).keys() == {'FLAG', 'FLAG_ROW'}
    equal(output, expected, ['FLAG', 'FLAG_ROW'])
    assert not list(store(path).glob('.flag-version-*'))


def signal_case(root, source, gain, native, expected, name, stage, member):
    from casars import _core

    path, parts = create(root, source, name)
    before = [snapshot(part) for part in parts]
    histories = history_counts(parts)
    trace = set_trace(root, name)
    accepted = stage == 'apply-mms-main-committed'
    trial = name == 'mms-trial'
    existing = name == 'mms-final-member'
    expected_backup = store(root/'default-casa.mms')/'flags.applycal_1'
    if existing:
        store(path).mkdir()
        shutil.copytree(expected_backup, store(path)/'flags.applycal_1')
        (store(path)/'FLAG_VERSION_LIST').write_text('applycal_1 : earlier flag version\n')
    backup_before = snapshot(store(path)) if existing else None
    arguments = dict(vis=str(path), gaintable=[str(gain)],
                     applymode='trial' if trial else 'calflag')
    sent = []

    def interrupt(signum, frame):
        sent.append(time.perf_counter())
        signal.default_int_handler(signum, frame)

    _core._arm_solve_test(stage, member)
    previous = signal.signal(signal.SIGINT, interrupt)
    try:
        native.applycal(**arguments)
    except KeyboardInterrupt:
        assert len(sent) == 1
        interrupt_ms = (time.perf_counter() - sent[0]) * 1000
    else:
        raise AssertionError(f'{name} did not report KeyboardInterrupt')
    finally:
        signal.signal(signal.SIGINT, previous)
    log = log_messages(trace)
    events = [line.removeprefix('solve test checkpoint ') for line in log
              if line.startswith('solve test checkpoint Mms')]
    if accepted:
        assert events[-2:] == ['MmsBeforeCommit', 'MmsMainCommitted'], events
        assert 'applycal completed task=applycal' in log
        assert history_counts(parts) == [count+1 for count in histories]
        applied(parts, expected)
        backup(path, expected_backup, 1)
        # A second accepted invocation records history in both members again.
        prior = contents(path)
        assert native.applycal(**arguments) is None
        newest = contents(store(path)/'flags.applycal_2')
        for column in newest:
            np.testing.assert_array_equal(newest[column], prior[column])
    else:
        assert 'applycal interrupted task=applycal reason=applycal interrupted' in log
        if stage == 'apply-mms-partition':
            expected_events = [event for index in range(member+1) for event in
                               (f'MmsPartitionStarted({index})', f'MmsPartitionPrepared({index})')]
            if member:
                expected_events.append('MmsBeforeCommit')
            assert events == expected_events, events
            calculated = 'ApplyTrialBatchFinished(0)' if trial else 'ApplyBatchFinished(0, 0)'
            assert log.index('solve test checkpoint '+calculated) < log.index(
                f'solve test checkpoint MmsPartitionPrepared({member})'
            )
        else:
            assert events[-1] == 'MmsBeforeCommit', events
        assert [snapshot(part) for part in parts] == before
        assert history_counts(parts) == histories
        assert (snapshot(store(path)) if store(path).exists() else None) == backup_before
        assert native.applycal(**arguments) is None
        if trial:
            assert all('CORRECTED_DATA' not in contents(part) for part in parts)
            assert not store(path).exists()
        else:
            backup(path, expected_backup, 2 if existing else 1)
    assert history_counts(parts) == [count+1+int(accepted) for count in histories]
    if not trial:
        applied(parts, expected)
    return dict(checkpoints=events, accepted=accepted, trial=trial, retried=True,
                interrupt_to_return_ms=interrupt_ms)


@contextmanager
def external_reader(path):
    import casars

    env = os.environ | {
        'CASA_RS_LOG_STDERR_PRIORITY': 'WARN',
        'PYTHONPATH': str(Path(casars.__file__).resolve().parents[1]),
    }
    hold = '''
import sys
from casars import tools
reader = tools.table()
assert reader.open(sys.argv[1], lockoptions={"option": "user"})
assert reader.lock(write=False)
print("held", flush=True)
sys.stdin.readline()
assert reader.done()
'''
    with subprocess.Popen(
        [sys.executable, '-c', hold, str(path)], stdin=subprocess.PIPE,
        stdout=subprocess.PIPE, text=True, env=env,
    ) as holder:
        try:
            assert holder.stdout.readline().strip() == 'held'
            yield holder, env
        finally:
            if holder.poll() is None:
                holder.communicate(input='release\n', timeout=8)
        assert holder.returncode == 0


def interrupted_lock(root, source, gain, native, expected):
    name = 'mms-lock-wait'
    path, parts = create(root, source, name)
    before = [snapshot(part) for part in parts]
    histories = history_counts(parts)
    trace = set_trace(root, name)
    apply = '''
import os
import signal
import sys
from casars import tasks

class InterruptOnWait:
    sent = False
    def write(self, line):
        if not self.sent and "waiting for the write lock" in line:
            assert sys.argv[3] in line, line
            self.sent = True
            os.kill(os.getpid(), signal.SIGINT)
        return sys.__stderr__.write(line)
    def flush(self):
        sys.__stderr__.flush()

sys.stderr = terminal = InterruptOnWait()
try:
    tasks.applycal(vis=sys.argv[1], gaintable=[sys.argv[2]])
except KeyboardInterrupt:
    assert terminal.sent
else:
    raise AssertionError("Multi-MS applycal returned successfully after SIGINT")
'''
    held = max(parts)
    with external_reader(held) as (holder, env):
        worker = subprocess.run(
            [sys.executable, '-c', apply, str(path), str(gain), str(held)],
            capture_output=True, text=True, env=env, timeout=15,
        )
        assert worker.returncode == 0, worker.stderr
        assert holder.poll() is None
        assert 'applycal interrupted task=applycal reason=applycal interrupted' in log_messages(trace)
        assert [snapshot(part) for part in parts] == before
        assert not store(path).exists()
    assert native.applycal(vis=str(path), gaintable=[str(gain)]) is None
    assert history_counts(parts) == [count+1 for count in histories]
    applied(parts, expected)
    backup(path, store(root/'default-casa.mms')/'flags.applycal_1', 1)
    return dict(holder_alive_at_interrupt=True, retried=True)


def replaced_member(root, source, gain, native, expected):
    path, parts = create(root, source, 'mms-replaced')
    first, last = sorted(parts)
    before = [snapshot(first), snapshot(last)]
    displaced = first.with_suffix('.displaced')
    replacement = first.with_suffix('.replacement')
    shutil.copytree(first, replacement, symlinks=True)
    replacement_before = snapshot(replacement)
    os.environ['CASA_RS_LOG_STDERR_PRIORITY'] = 'WARN'
    original_stderr = sys.stderr
    with external_reader(last) as (holder, _env):
        class ReplaceOnWait:
            changed = False

            def write(self, line):
                if not self.changed and str(last) in line and 'waiting for the write lock' in line:
                    try:
                        first.rename(displaced)
                        replacement.rename(first)
                        self.changed = True
                    finally:
                        holder.communicate(input='release\n', timeout=8)
                return original_stderr.write(line)

            def flush(self):
                original_stderr.flush()

        sys.stderr = terminal = ReplaceOnWait()
        try:
            native.applycal(vis=str(path), gaintable=[str(gain)])
        except RuntimeError as error:
            assert 'Multi-MS table path changed during applycal calculation' in str(error), error
        else:
            raise AssertionError('published after an already-locked member was replaced')
        finally:
            sys.stderr = original_stderr
        assert terminal.changed
    assert not store(path).exists()
    assert [snapshot(displaced), snapshot(last)] == before
    assert snapshot(first) == replacement_before
    first.rename(replacement)
    displaced.rename(first)
    assert native.applycal(vis=str(path), gaintable=[str(gain)]) is None
    assert history_counts(parts) == [1, 1]
    applied(parts, expected)
    backup(path, store(root/'default-casa.mms')/'flags.applycal_1', 1)
    return dict(replaced_member_rejected=True, retried=True)


def retargeted_member(root, source, gain, native, expected):
    from casars import _core

    path, parts = create(root, source, 'mms-retargeted')
    alias, second = parts
    physical = alias.with_suffix('.physical')
    replacement = alias.with_suffix('.replacement')
    shutil.copytree(alias, replacement, symlinks=True)
    before = snapshot(replacement)
    alias.rename(physical)
    alias.symlink_to(physical.name, target_is_directory=True)
    retargeted = []

    def retarget(_signum, _frame):
        alias.unlink()
        alias.symlink_to(replacement.name, target_is_directory=True)
        retargeted.append(True)

    previous = signal.signal(signal.SIGINT, retarget)
    try:
        _core._arm_solve_test('apply-mms-main-committed', 0)
        assert native.applycal(vis=str(path), gaintable=[str(gain)]) is None
    finally:
        signal.signal(signal.SIGINT, previous)
    assert retargeted == [True]
    assert snapshot(replacement) == before, 'HISTORY followed the retargeted alias'
    assert history_counts([physical, second]) == [1, 1]
    assert f'vis         = "{alias}"' in contents(physical/'HISTORY')['MESSAGE']
    applied([physical, second], expected)
    backup(path, store(root/'default-casa.mms')/'flags.applycal_1', 1)
    return dict(history_kept_physical_member=True)


def stale_member(root, source, gain, native, expected):
    from casars import _core, tools

    path, parts = create(root, source, 'mms-stale')
    histories = history_counts(parts)
    before = snapshot(parts[0])
    table_path = parts[1]
    old_value = contents(table_path)['FLAG_ROW'][0]
    changed = []

    def update(_signum, _frame):
        writer = tools.table()
        assert writer.open(str(table_path), nomodify=False)
        try:
            assert writer.putcell('FLAG_ROW', 0, bool(not old_value))
        finally:
            assert writer.done()
        changed.append(snapshot(table_path))

    previous = signal.signal(signal.SIGINT, update)
    try:
        _core._arm_solve_test('apply-mms-before-commit', 0)
        try:
            native.applycal(vis=str(path), gaintable=[str(gain)])
        except RuntimeError as error:
            assert 'MAIN changed during applycal calculation' in str(error), error
        else:
            raise AssertionError('accepted a partition changed after staging')
    finally:
        signal.signal(signal.SIGINT, previous)
    assert snapshot(parts[0]) == before
    assert changed == [snapshot(table_path)]
    assert not store(path).exists()
    assert history_counts(parts) == histories
    writer = tools.table()
    assert writer.open(str(table_path), nomodify=False)
    try:
        assert writer.putcell('FLAG_ROW', 0, bool(old_value))
    finally:
        assert writer.done()
    assert native.applycal(vis=str(path), gaintable=[str(gain)]) is None
    applied(parts, expected)
    return dict(stale_member_rejected=True, retried=True)


def orphan_version(root, source, gain, native, expected):
    path, parts = create(root, source, 'mms-orphan')
    directory = store(path)
    directory.mkdir()
    orphan = directory/'flags.applycal_1'
    expected_backup = store(root/'default-casa.mms')/'flags.applycal_1'
    shutil.copytree(expected_backup, orphan)
    (directory/'FLAG_VERSION_LIST').write_text('')
    before = snapshot(orphan)
    from casars import tools

    holder = tools.table()
    assert holder.open(str(orphan), lockoptions={'option': 'user'})
    try:
        assert holder.lock(write=False)
        assert native.applycal(vis=str(path), gaintable=[str(gain)]) is None
    finally:
        assert holder.done()
    assert snapshot(orphan) == before
    assert (directory/'FLAG_VERSION_LIST').read_text().split(' : ')[0] == 'applycal_2'
    applied(parts, expected)
    backup(path, expected_backup, 2)
    return dict(orphan_preserved=True, new_version='applycal_2')


def check_interruptions(root, source, gain, native):
    expected = referenced_tables(root/'default-casa.mms')
    results = {}
    for name, stage, member in [
        ('mms-pre-second', 'apply-mms-partition', 0),
        ('mms-final-member', 'apply-mms-partition', 1),
        ('mms-before-commit', 'apply-mms-before-commit', 0),
        ('mms-trial', 'apply-mms-partition', 0),
        ('mms-accepted', 'apply-mms-main-committed', 0),
    ]:
        results[name] = signal_case(root, source, gain, native, expected, name, stage, member)
        print(name, 'passed', flush=True)
    for check in (interrupted_lock, stale_member, orphan_version, replaced_member, retargeted_member):
        results[check.__name__] = check(root, source, gain, native, expected)
        print(check.__name__, 'passed', flush=True)
    return results
