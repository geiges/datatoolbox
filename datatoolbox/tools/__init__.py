#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Created on Tue Oct 27 11:05:30 2020

@author: ageiges
"""

import time

tt = time.time()
from datatoolbox import config


# %% optional
if config.AVAILABLE_XARRAY:
    # from . import xarray
    import pint_xarray
    from datatoolbox.core import unit_registry

    pint_xarray.accessors.setup_registry(unit_registry.ur)
    pint_xarray.unit_registry = unit_registry.ur
    pint_xarray.accessors.default_registry = unit_registry.ur

if config.AVAILABLE_DOCX:
    pass

# from . import magicc6


if config.DEBUG:
    print("Tools initialised in {:2.4f} seconds".format(time.time() - tt))
