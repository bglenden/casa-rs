"""Run one continuum CLEAN cycle on a copy of the CASA ngc5921.ms fixture.

    python synthesis_cycle.py /path/to/ngc5921.ms fresh-output-directory

Use --threshold 1Jy to stop on the initial dirty image. The default runs
three charged iterations, saves predicted visibilities and regrids.
"""

import argparse
import shutil
from contextlib import ExitStack
from pathlib import Path


def run(api, source, output, threshold="0Jy"):
    """Keep the input MS unchanged and require a fresh output directory."""
    root = Path(output).absolute()
    source = Path(source).resolve()
    if source in root.resolve().parents:
        raise ValueError("Choose an output directory outside the MS")
    root.mkdir()
    vis = str(shutil.copytree(source, root / "input.ms"))
    prefix = str(root / "sky")
    records = {}
    with ExitStack() as stack:

        def open_tool(factory):
            tool = factory()
            stack.callback(tool.done)
            return tool

        su = open_tool(api.synthesisutils)
        si = open_tool(api.synthesisimager)
        sn = open_tool(api.synthesisnormalizer)
        dc = open_tool(api.synthesisdeconvolver)
        masks = open_tool(api.synthesismaskhandler)
        loop = open_tool(api.iterbotsink)
        sel = {
            "msname": vis,
            "field": "0",
            "spw": "0:3~6",
            "datacolumn": "data",
            "readonly": False,
            "usescratch": True,
        }
        image = {
            "imagename": prefix,
            "imsize": [32, 32],
            "cell": ["10arcsec"] * 2,
            "phasecenter": "",
            "specmode": "mfs",
            "nchan": 1,
            "stokes": "I",
        }
        grid = {"imagename": prefix, "gridder": "standard"}
        su.checkselectionparams(sel)
        su.checkimageparams(image)
        su.checkgridparams(grid)
        si.selectdata(sel)
        si.defineimage(image, grid)
        si.setweighting(type="natural")
        sn.setupnormalizer({"imagename": prefix, "pblimit": 0.2})
        # CASA 6.7.6.14 aborts on releasing the borrowed imager handle.
        # The CASA oracle opens the same store by prefix instead.
        if api.__name__ == "casars.tools":
            handle = si.getimstore()
            try:
                sn.setimstore(handle)
            finally:
                handle.done()
        si.makepsf()
        si.makepb()
        si.unlockimages()
        sn.gatherpsfweight()
        sn.dividepsfbyweight()
        sn.normalizeprimarybeam()
        sn.unlockimages()

        def major():
            si.executemajorcycle({"lastcycle": False})
            si.unlockimages()
            sn.gatherresidual()
            sn.divideresidualbyweight()
            sn.unlockimages()

        major()
        dc.setupdeconvolution(
            {
                "imagename": prefix,
                "deconvolver": "hogbom",
                "nsigma": 0.0,
                "fullsummary": False,
            }
        )
        dc.initminorcycle()
        dc.setupmask()
        records["pruning"] = masks.pruneregions(prefix + ".mask", 2.0, [False])
        loop.setupiteration(
            {
                "allimages": {"0": {"imagename": prefix, "multiterm": False}},
                "fullsummary": False,
                "niter": 3,
                "cycleniter": 3,
                "threshold": threshold,
                "loopgain": 0.1,
                "cyclefactor": 1.0,
            }
        )
        records["initial"] = dc.initminorcycle()
        loop.mergeinitrecord(records["initial"])
        stop = loop.cleanComplete()
        if not stop:
            records["controls"] = loop.getminorcyclecontrols()
            records["execution"] = dc.executeminorcycle(records["controls"])
            loop.mergeexecrecord(records["execution"])
            si.predictmodel()
            major()
            loop.endmajorcycle()
            records["final"] = dc.initminorcycle()
            loop.mergeinitrecord(records["final"])
            stop = loop.cleanComplete()
        records["stop"] = stop
        records["summary"] = loop.getiterationsummary()
        dc.checkrestoringbeam()
        dc.restore()
        dc.pbcor()
    return records


if __name__ == "__main__":
    from casars import tools

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--threshold", default="0Jy")
    args = parser.parse_args()
    result = run(tools, args.source, args.output, args.threshold)
    print("CLEAN stop code", result["stop"])
