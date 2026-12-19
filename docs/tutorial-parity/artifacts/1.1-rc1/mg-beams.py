# SPDX-License-Identifier: LGPL-3.0-or-later
"""Run from the paired MG0414 directory under CASA Python on local copies."""
from pathlib import Path
import json
import shutil
import tempfile

import casatools
import numpy as np


NAME = 'MG0414_d1_line_sc3ap_vel_R03'


def read(path):
    im = casatools.image()
    try:
        im.open(str(path))
        assert list(im.shape()) == [256,256,1,466]
        params = []
        for chan in range(466):
            b = im.restoringbeam(channel=chan,polarization=0)
            params.append([b[k]['value'] for k in ['major','minor','positionangle']])
            assert [b[k]['unit'] for k in ['major','minor','positionangle']] == ['arcsec','arcsec','deg']
        spectrum = im.getchunk(blc=[131,130,0,0],trc=[131,130,0,465]).ravel().astype(float)
        return np.array(params), spectrum
    finally:
        im.done()


def check():
    result = {}
    with tempfile.TemporaryDirectory(dir='.') as folder:
        stem = str(Path(folder)/'refit')
        shutil.copytree('native/'+NAME+'.psf',stem+'.psf')
        su = casatools.synthesisutils()
        try:
            assert su.fitPsfBeam(imagename=stem,nterms=1,psfcutoff=0.35)
        finally:
            su.done()
        ref,_ = read(stem+'.psf')
    for suffix in ['psf','image','image.pbcor']:
        measured,values = read('native/'+NAME+'.'+suffix)
        equal = np.all(measured.astype('f4') == ref.astype('f4'),axis=1)
        result[suffix] = dict(equal_at_float32=int(equal.sum()),
                              max_absolute_difference_arcsec_arcsec_deg=np.abs(ref-measured).max(axis=0).tolist())
        if suffix=='image':
            _,casa = read('casa/'+NAME+'.image')
            support = []
            for engine in ['native','casa']:
                im = casatools.image()
                try:
                    im.open(engine+'/'+NAME+'.sumwt')
                    weights = im.getchunk().ravel()
                    assert weights.size == 466
                    support.append(weights>0)
                finally:
                    im.done()
            np.testing.assert_array_equal(*support)
            keep = support[0]
            result['spectrum'] = dict(x=131,y=130,blank_channels=np.flatnonzero(~keep).tolist(),
                                      native_minimum_channel=int(np.argmin(np.where(keep,values,np.inf))),
                                      casa_minimum_channel=int(np.argmin(np.where(keep,casa,np.inf))),
                                      nrms=float(np.linalg.norm(values-casa)/np.linalg.norm(casa)))
    return result


if __name__ == '__main__':
    Path('mg-beams.json').write_text(json.dumps(check(),indent=2,allow_nan=False)+'\n')
