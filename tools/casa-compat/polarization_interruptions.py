#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Interrupt installed polarization tasks at real gather, fit and publication boundaries."""

import argparse
import os
from pathlib import Path
import shutil

import casatasks as casa
import numpy as np

from calibration_smoothcal_oracle import opened
from gaincal_cross_hand_oracle import compare_record
from polcal_cross_hand_oracle import plant_cross_hand
from polcal_leakage_solve_oracle import plant, put_observations
from polcal_standard_leakage_oracle import compare


CASES = {
    'xy-gather': ('XY+QU', 'polarization-batch', 'create'),
    'xyf-gather': ('XYf+QU', 'polarization-batch', 'replace'),
    'polcal-prior': ('D', 'polarization-prior', 'create'),
    'polcal-iteration': ('Df', 'leakage-iteration', 'replace'),
    'polcal-replace': ('Df', 'before-publication', 'replace'),
    'xyf-append': ('XYf+QU', 'before-publication', 'append'),
    'polcal-accepted': ('Df', 'publication-accepted', 'append'),
}

CHECKPOINTS = {
    'polarization-batch': ('PolarizationBatch', ['PolarizationBatchRead(0, 256)',
                                                'PolarizationBatchFinished(0)']),
    'polarization-prior': ('DeferredPriorBatch', ['DeferredPriorBatchStarted(0)',
                                                 'DeferredPriorBatchPrepared(0)']),
    'leakage-iteration': ('LeakageIteration', ['LeakageIterationEvaluated(0)',
                                              'LeakageIterationFinished(0)']),
}


def snapshot(path):
    return {file.relative_to(path): file.read_bytes() for file in path.rglob('*')
            if file.is_file() and file.name != 'table.lock'}


def prepare(root, mode, stage):
    cross_hand = mode.startswith('XY')
    vis, leak, gains, stokes, sky = plant(
        root, 'XX XY YX YY', integration_seconds=100 if cross_hand else 600,
    )
    options = dict(field='0', refant='A0', solint='inf')
    prior = None
    if cross_hand:
        with opened(vis) as table:
            fields = table.getcol('FIELD_ID')
            chosen = (fields == 0) & (table.getcol('ANTENNA1') != table.getcol('ANTENNA2'))
            assert np.count_nonzero(chosen) == 720
            assert len(set(table.getcol('SCAN_NUMBER')[chosen])) == 1
            assert len(set(table.getcol('DATA_DESC_ID')[chosen])) == 1
            epoch = table.getcol('TIME').min()
        phase = root/'phase.cal'
        plant_cross_hand(vis, phase, 5, epoch)
        put_observations(vis, sky, [phase])
        options.update(gaintype=mode, refant='A3', smodel=[1.6, 0., 0., 0.], preavg=300.)
    else:
        injected = [leak]
        if stage == 'polarization-prior':
            injected.insert(0, gains)
            options['gaintable'] = [str(gains)]
            prior = gains
        data = put_observations(vis, sky, injected)
        rng = np.random.default_rng(1522)
        noise = (.002 * (rng.normal(size=data.shape) + 1j*rng.normal(size=data.shape))).astype(np.complex64)
        with opened(vis, True) as table:
            table.putcol('DATA', data + noise)
        options.update(poltype=mode, smodel=stokes)
    return vis, prior, options


def compare_product(reference, destination, cross_hand):
    error = compare(reference, destination, gain_tolerance=3e-4 if cross_hand else 1e-3,
                    time_tolerance=1e-4 if cross_hand else 2e-5)
    if cross_hand:
        with opened(reference) as expected, opened(destination) as actual:
            np.testing.assert_allclose(actual.getkeyword('QU')['QU'], expected.getkeyword('QU')['QU'],
                                       atol=1e-4, rtol=0.)
    return error


def run_case(root, case, native, arm):
    root.mkdir()
    mode, stage, policy = CASES[case]
    vis, prior, options = prepare(root, mode, stage)
    surface = 'gaincal' if mode.startswith('XY') else 'polcal'
    cross_hand = surface == 'gaincal'
    casa_task, task = getattr(casa, surface), getattr(native, surface)
    reference, destination = root/'reference.cal', root/'output.cal'

    def solve(engine, path, append=False):
        return engine(str(vis), str(path), append=append, **options)

    result = solve(casa_task, reference)
    old = None
    if policy != 'create':
        shutil.copytree(reference, destination, ignore=shutil.ignore_patterns('table.lock'))
        old = snapshot(destination)
    source = snapshot(vis)
    prior_state = snapshot(prior) if prior else None
    log = root/'signal.logtable'
    os.environ['CASA_RS_LOG_TABLE'] = str(log)
    try:
        arm(stage, 0)
        try:
            solve(task, destination, append=policy == 'append')
        except KeyboardInterrupt:
            pass
        else:
            raise AssertionError(f'{case} returned without SIGINT')
    finally:
        os.environ.pop('CASA_RS_LOG_TABLE')
    assert snapshot(vis) == source
    if prior is not None:
        assert snapshot(prior) == prior_state
    assert not list(root.glob('.output.cal.casa-rs-*'))
    with opened(log) as reader:
        messages = list(reader.getcol('MESSAGE'))
    prefix = 'solve test checkpoint '
    checkpoints = [line.removeprefix(prefix) for line in messages if line.startswith(prefix)]
    if stage == 'publication-accepted':
        assert checkpoints[-2:] == ['BeforePublication', 'PublicationAccepted'], checkpoints
        assert f'{surface} completed task={surface}' in messages
        solve(casa_task, reference, append=True)
        compare_product(reference, destination, cross_hand)
    else:
        if stage in CHECKPOINTS:
            name, expected = CHECKPOINTS[stage]
            observed = [value for value in checkpoints if value.startswith(name)]
            assert observed == expected, (case, observed)
        else:
            assert checkpoints[-1:] == ['BeforePublication'], checkpoints
        assert 'PublicationAccepted' not in checkpoints
        assert f'{surface} interrupted task={surface} reason={surface} interrupted' in messages
        if old is None:
            assert not destination.exists()
        else:
            assert snapshot(destination) == old

    retry = solve(task, destination, append=policy == 'append')
    if policy == 'append':
        result = solve(casa_task, reference, append=True)
    if cross_hand:
        compare_record(result, retry)
    error = compare_product(reference, destination, cross_hand)
    assert not list(root.glob('.output.cal.casa-rs-*'))
    assert snapshot(vis) == source
    print(case, 'SIGINT and independent CASA retry', error, flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', type=Path, required=True)
    parser.add_argument('--case', choices=CASES, action='append')
    args = parser.parse_args()
    assert casa.version_string() == '6.7.6.14'
    from casars import _core, tasks

    assert 'site-packages' in Path(_core.__file__).resolve().parts, _core.__file__
    os.environ['CASA_RS_LOG_STDERR_PRIORITY'] = 'off'
    os.environ['CASA_RS_LOG_TABLE_PRIORITY'] = 'DEBUG'
    root = args.work.resolve()
    root.mkdir()
    for case in args.case or CASES:
        run_case(root/case, case, tasks, _core._arm_solve_test)


if __name__ == '__main__':
    main()
