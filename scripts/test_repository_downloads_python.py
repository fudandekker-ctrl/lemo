"""Real Python environment provisioned by the runner from local pinned wheels."""
import importlib.metadata
import unittest

from test_environment import PYTHON_PACKAGES


class RepositoryPython(unittest.TestCase):
    def test_required_python_packages_are_installed(self):
        actual = {name: importlib.metadata.version(name) for name in PYTHON_PACKAGES}
        self.assertEqual(actual, PYTHON_PACKAGES)
