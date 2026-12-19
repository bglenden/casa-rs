# SPDX-License-Identifier: LGPL-3.0-or-later
"""Verify the 3C75 primary-beam and polarization masks using paired local products."""
from pathlib import Path
import json
import runpy

import numpy as np

plane = runpy.run_path(str(Path(__file__).with_name('pb-controls.py')))['plane']


def nrms(a,b,valid):
    return float(np.linalg.norm((b-a)[valid].astype(float))/np.linalg.norm(a[valid].astype(float)))


def index_check(name):
    report = {}
    records = []
    for engine in ('casa','native'):
        stem = engine+'/'+name
        i,j = (plane(stem,'image.tt'+str(k)).astype(float) for k in range(2))
        a = plane(stem,'alpha')
        e = plane(stem,'alpha.error')
        mask = plane(stem,'alpha',True)
        psfs = [plane(stem,'psf.tt'+str(k)) for k in range(3)]
        center = np.unravel_index(np.argmax(psfs[0]),psfs[0].shape)
        h = np.array([[psfs[x+y][center] for y in range(2)] for x in range(2)],dtype=float)
        r = np.stack([plane(stem,'residual.tt'+str(k)) for k in range(2)]).astype(float)
        u,v = np.einsum('ij,jxy->ixy',np.linalg.inv(h/h[0,0]),r).astype(np.float32)
        pred = i > u[plane(stem,'residual.tt0',True)].max()*0.1
        before = i > u.max()*0.1
        err = np.hypot(j[mask]*u[mask]/i[mask]**2,v[mask]/i[mask])
        report[engine] = dict(alpha_formula_nrms=float(np.linalg.norm(j[mask]/i[mask]-a[mask])/np.linalg.norm(a[mask])),
                              error_formula_nrms=float(np.linalg.norm(err-e[mask])/np.linalg.norm(e[mask])),
                              mask_differences=int(np.count_nonzero(pred!=mask)),
                              error_mask_differences=int(np.count_nonzero(pred!=plane(stem,'alpha.error',True))))
        records.append((mask,before,a,e))
    x,y = records
    common = x[0]&y[0]
    earlier = common&y[1]
    report.update(independent_mask_difference=int((x[0]!=y[0]).sum()),common_pixels=int(common.sum()),
                  earlier_cutoff_pixels=int(earlier.sum()),common_alpha_nrms=nrms(x[2],y[2],common),
                  earlier_cutoff_alpha_nrms=nrms(x[2],y[2],earlier),common_error_nrms=nrms(x[3],y[3],common),
                  earlier_cutoff_error_nrms=nrms(x[3],y[3],earlier))
    return report


def angles():
    report = {}
    records = []
    for engine in ('casa','native'):
        stem = engine+'/3C75_final'
        q,u = (plane(stem,k+'.image').astype(float) for k in ('Q','U'))
        a = plane(stem,'pola')
        m = plane(stem,'pola.masked')
        mask = plane(stem,'pola.masked',True)
        pol = plane(stem,'poli')
        expected = pol > 5e-4
        report[engine] = dict(angle_max_error_deg=float(np.abs(a-np.rad2deg(np.arctan2(u,q))/2).max()),
                              masks={k:int((plane(stem,k,True)!=expected).sum()) for k in ('Q.image','U.image','pola.masked')})
        records.append((a,m,mask,pol))
    x,y = records
    diff = x[2]!=y[2]
    common = x[2]&y[2]
    delta = np.abs((x[1]-y[1])[common])
    report.update(mask_differences=int(diff.sum()),max_cutoff_distance_jy=float(max(np.abs(t[3][diff]-5e-4).max() for t in records)),
                  wraps=int((np.abs(x[0]-y[0])>90).sum()),common_pixels=int(common.sum()),masked_wraps=int((delta>90).sum()),
                  masked_nrms=nrms(x[1],y[1],common),median_angle_difference_deg=float(np.median(delta)))
    return report


if __name__=='__main__':
    result = {k:index_check(k) for k in ['3C75_initial_I','3C75_selfcal_1']}
    result['angle'] = angles()
    Path('polarization.json').write_text(json.dumps(result,indent=2,allow_nan=False)+'\n')
