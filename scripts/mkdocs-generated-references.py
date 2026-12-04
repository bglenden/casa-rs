# SPDX-License-Identifier: LGPL-3.0-or-later
"""Build task reference pages from the current contract and reviewed evidence."""

import subprocess
import sys
from pathlib import Path

from mkdocs.exceptions import PluginError
from mkdocs.structure.files import File


SCRIPTS = Path(__file__).resolve().parent
REFERENCES = {
    "reference/task-parameters.md": ("generate-parameter-reference.py",),
    "reference/casa-compatibility.md": ("check-casa-inventory.py", "--report"),
}


def on_files(files, *, config, **kwargs):
    for page, (script, *arguments) in REFERENCES.items():
        try:
            result = subprocess.run(
                [sys.executable, str(SCRIPTS / script), *arguments],
                stdout=subprocess.PIPE,
                encoding="utf-8",
                check=True,
            )
        except subprocess.CalledProcessError as error:
            raise PluginError(f"Could not generate {page} with {script}") from error
        files.append(File.generated(config, page, content=result.stdout))
    return files
