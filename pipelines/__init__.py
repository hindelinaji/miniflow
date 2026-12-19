"""Modular pipeline package with backward-compatible exports."""
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import sys
import types

_legacy_path = Path(__file__).resolve().parent.parent / "pipelines.py"
_legacy_spec = spec_from_file_location("_miniflow_legacy_pipelines", _legacy_path)
_legacy = module_from_spec(_legacy_spec)
sys.modules[_legacy_spec.name] = _legacy
_legacy_spec.loader.exec_module(_legacy)

for _name in dir(_legacy):
    if not _name.startswith("__"):
        globals()[_name] = getattr(_legacy, _name)


class _CompatibilityModule(types.ModuleType):
    def __setattr__(self, name, value):
        super().__setattr__(name, value)
        if name in globals() and hasattr(_legacy, name):
            setattr(_legacy, name, value)


sys.modules[__name__].__class__ = _CompatibilityModule
