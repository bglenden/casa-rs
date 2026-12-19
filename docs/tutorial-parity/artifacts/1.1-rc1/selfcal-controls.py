# SPDX-License-Identifier: LGPL-3.0-or-later
"""Read self-calibration working images with CASA Python after running both engines."""
from pathlib import Path
import json
import casatools
import numpy as np


def plane(prefix, name, mask=False):
    tool = casatools.image()
    try:
        tool.open(prefix + '.' + name)
        return tool.getchunk(getmask=mask).squeeze()
    finally:
        tool.done()


def read_masks():
    report = {}
    for engine in ['casa', 'native']:
        for mask in Path(engine).glob('obj.*.alpha'):
            stem = str(mask)[:-6]
            residual = plane(stem,'residual.tt0')
            # The files hold the gridded residuals. Alpha uses the principal solution.
            psfs = [plane(stem, 'psf.tt'+str(i)) for i in range(3)]
            center = np.unravel_index(np.argmax(psfs[0]), psfs[0].shape)
            h = np.array([[psfs[i+j][center] for j in range(2)] for i in range(2)],dtype=float)
            a,b = np.linalg.inv(h/h[0,0])[0]
            principal = (a*residual + b*plane(stem,'residual.tt1')).astype(np.float32)
            peak = principal[plane(stem,'residual.tt0',True)].max()
            valid = plane(stem,'image.tt0') > (peak * 0.1)
            report[stem] = dict(peak=float(peak), hessian=h.tolist(),
                                min_valid=float(plane(stem,'image.tt0')[plane(stem,'alpha',True)].min()), valid=int(valid.sum()),
                                alpha_mismatches=int(np.count_nonzero(valid != plane(stem,'alpha',True))),
                                error_mismatches=int(np.count_nonzero(valid != plane(stem,'alpha.error',True))))
    for key in list(report):
        if not key.startswith('casa/'):
            continue
        other = 'native/'+key[5:]
        delta = plane(key,'alpha',True) != plane(other,'alpha',True)
        for path in (key,other):
            report[path]['different'] = int(delta.sum())
            if delta.any():
                dist = np.abs(plane(path,'image.tt0')[delta]-report[path]['peak']*0.1)
                report[path]['furthest_jy'] = float(np.max(dist))
    return report


if __name__ == '__main__':
    Path('selfcal-controls.json').write_text(json.dumps(read_masks(),indent=2)+'\n')
