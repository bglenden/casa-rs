# SPDX-License-Identifier: LGPL-3.0-or-later
"""Compare 3C129 online commands and archived channel flags on local working copies."""
import hashlib
import json
from pathlib import Path

import casatools
import numpy as np

MS = '3C129_pband.ms'
COLUMNS = ['DATA_DESC_ID','TIME','FIELD_ID','ANTENNA1','ANTENNA2']


def key(engine):
    t = casatools.table()
    try:
        t.open(engine+'/'+MS,nomodify=True)
        cols = [t.getcol(c) for c in COLUMNS]
        order = np.lexsort(cols[::-1])
        keys = np.rec.fromarrays([a[order] for a in cols],names=COLUMNS)
        assert not np.any(keys[:-1] == keys[1:])
        return keys,order
    finally:
        t.done()


def packed(engine,step,order):
    t = casatools.table()
    path = MS + '.flagversions/flags.' + step
    try:
        t.open(engine+'/'+path,nomodify=True)
        assert t.nrows()==len(order)
        flags = np.empty((len(order),64),dtype=np.uint8)
        for start in range(0,len(order),8192):
            n = min(8192,len(order)-start)
            block = t.getcol('FLAG',startrow=start,nrow=n)
            assert block.shape==(4,128,n)
            flags[start:start+n] = np.packbits(block.T.reshape(n,-1),axis=1)
        rows = t.getcol('FLAG_ROW')[order] if 'FLAG_ROW' in t.colnames() else None
        return flags[order],rows
    finally:
        t.done()


def compare():
    result = {}
    for engine in ('casa','native'):
        raw = (Path(engine)/'importflags.txt').read_bytes()
        result[engine] = dict(lines=len(raw.splitlines()),sha256=hashlib.sha256(raw).hexdigest())
    first,ci = key('casa')
    second,ni = key('native')
    for c in COLUMNS:
        if c == 'TIME':
            # The importers can round seconds since MJD zero to adjacent doubles.
            delta = np.abs(first[c] - second[c])
            assert np.all(delta <= np.spacing(first[c]))
            np.testing.assert_array_equal(np.rint(first[c]*1000),np.rint(second[c]*1000))
            result['maximum_time_delta_seconds'] = float(delta.max())
            result['adjacent_double_rows'] = int(np.count_nonzero(delta))
        else:
            np.testing.assert_array_equal(first[c],second[c])
    result['rows'] = len(ci)
    result['cells'] = len(ci)*512
    result['columns'] = COLUMNS
    popcount = np.unpackbits(np.arange(256,dtype=np.uint8)[:,None],axis=1).sum(axis=1,dtype=np.uint8)
    for step in ['flagdata_1','flagdata_2','applycal_1','flagdata_3','applycal_2']:
        c,cr = packed('casa',step,ci)
        n,nr = packed('native',step,ni)
        diff = popcount[c^n].sum(axis=1)
        per = {str(i):int(diff[first['DATA_DESC_ID']==i].sum()) for i in np.unique(first['DATA_DESC_ID'])}
        result[step] = dict(different_flags=int(diff.sum()),by_ddid=per,
                            different_row_flags=int((cr!=nr).sum()) if cr is not None and nr is not None else None)
        print(step,int(diff.sum()),flush=True)
        del c,n
    return result


if __name__ == '__main__':
    Path('3c129-flags.json').write_text(json.dumps(compare(),indent=2)+'\n')
