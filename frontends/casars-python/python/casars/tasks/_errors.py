# SPDX-License-Identifier: LGPL-3.0-or-later
"""Python errors whose exact class and arguments are part of CASA's API."""


def casa_exception(*args: object) -> Exception:
    """CASA raises plain Exception for some task and calibration failures.

    The split MMS and sdcal oracles check the exact type. Preserve even
    the distinction between an empty argument list and a single None.
    """
    return Exception(*args)


def schema_type_error(name: str, *kinds: str) -> AssertionError:
    """The generated CASA checker reports each rejected type in schema order."""
    return AssertionError(str({name: [f"must be of {kind} type" for kind in kinds]}))
