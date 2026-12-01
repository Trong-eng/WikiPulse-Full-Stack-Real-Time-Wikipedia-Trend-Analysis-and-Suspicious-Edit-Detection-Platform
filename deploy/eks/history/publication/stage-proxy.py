import runpy
from pathlib import Path

stage = runpy.run_path('/code/stage.py')
stage['main']()
stage['prepare_scratch'](Path('/proxy-tmp'))
