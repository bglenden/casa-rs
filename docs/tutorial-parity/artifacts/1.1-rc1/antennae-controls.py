# SPDX-License-Identifier: LGPL-3.0-or-later
"""Read paired Antennae flag identities and primary beam edge diagnostics on local working copies."""
import json
from pathlib import Path

import casatools
import numpy as np


def flag_groups(ms):
    tables = [casatools.table() for _ in range(2)]
    for t, name in zip(tables, ('casa', 'native')):
        t.open(str(Path(name)/ms), nomodify=True)
    try:
        cols = {}
        for col in ['TIME', 'OBSERVATION_ID', 'SCAN_NUMBER', 'FIELD_ID', 'ANTENNA1', 'ANTENNA2', 'DATA_DESC_ID']:
            a,b = [t.getcol(col) for t in tables]
            np.testing.assert_array_equal(a,b)
            cols[col] = a
        groups = {}
        total = tables[0].nrows()
        for start in range(0, total, 4096):
            a,b = [t.getcol('FLAG', start, min(total-start,4096)) for t in tables]
            for index in np.flatnonzero(np.any(a != b, axis=(0,1))):
                row = index+start
                key = tuple(int(cols[c][row]) for c in ['OBSERVATION_ID','SCAN_NUMBER'])
                g = groups.setdefault(key,dict(observation=key[0],scan=key[1],fields=set(),antennas=None,rows=0,casa_only=0,native_only=0))
                g['fields'].add(int(cols['FIELD_ID'][row]))
                pair = {int(cols['ANTENNA1'][row]),int(cols['ANTENNA2'][row])}
                g['antennas'] = pair if g['antennas'] is None else g['antennas'] & pair
                g['rows'] += 1
                g['casa_only'] += int(np.count_nonzero(a[:,:,index] & ~b[:,:,index]))
                g['native_only'] += int(np.count_nonzero(b[:,:,index] & ~a[:,:,index]))
        for g in groups.values():
            for col in ('fields','antennas'):
                g[col] = sorted(g[col])
        return list(groups.values())
    finally:
        for t in tables:
            t.close()


def plane_metrics(name):
    tools = [casatools.image() for _ in range(4)]
    for t,(engine,suffix) in zip(tools,[(engine,s) for engine in ('casa','native') for s in ('image','pb')]):
        t.open(str(Path(engine)/(name+'.'+suffix)))
    try:
        shape = tools[0].shape()
        for t in tools:
            np.testing.assert_array_equal(t.shape(),shape)
        counts = 0
        margin = 0.
        low = [None,None]
        for chan in range(shape[-1]):
            kw = dict(blc=[0,0,0,chan],trc=[int(shape[0])-1,int(shape[1])-1,0,chan])
            c,cp,n,npb = [t.getchunk(**kw) for t in tools]
            cm,nm = [t.getchunk(getmask=True,**kw) for t in tools[::2]]
            delta = cm != nm
            counts += int(delta.sum())
            if delta.any():
                valid_pb = np.where(cm,cp,npb)[delta]
                margin = max(margin,float(np.max(np.abs(valid_pb-0.2))))
            for i,(im,pb,mask) in enumerate(((c,cp,cm),(n,npb,nm))):
                if not mask.any():
                    continue
                idx = np.unravel_index(np.nanargmin(np.where(mask,im,np.nan)),im.shape)
                val = float(im[idx])
                if low[i] is None or val < low[i]['value']:
                    low[i] = dict(value=val,channel=chan,pb=float(pb[idx]))
        return dict(mask_differences=counts,max_unmasked_distance_to_pb_limit=margin,casa_min=low[0],native_min=low[1])
    finally:
        for t in tools:
            t.done()


if __name__=='__main__':
    result = {}
    for name in ['Antennae_North','Antennae_South']:
        result[name] = dict(flag_groups=flag_groups(name+'.cal.ms.contsub'))
        for suffix in ['.CO3_2Line.Clean','.CO3_2Line.Clean.pcal1']:
            if (Path('casa')/(name+suffix+'.image')).exists():
                result[name][suffix] = plane_metrics(name+suffix)
    Path('antennae-controls.json').write_text(json.dumps(result,indent=2,allow_nan=False)+'\n')
