"""Read project-owned CMake registration sources without executing CMake."""
from pathlib import Path
import re
import shutil


def source_files(root, entry='CMakeLists.txt'):
    root = Path(root).resolve()
    result, seen = [], set()

    def visit(path):
        path = path.resolve()
        if path in seen or not path.is_relative_to(root) or not path.is_file():
            return
        seen.add(path)
        result.append(path)
        text = path.read_text()
        for name in re.findall(r'(?m)^\s*include\(\s*["\']?([^\s)"\']+)', text):
            name = name.replace('${CMAKE_CURRENT_LIST_DIR}', str(path.parent))
            name = name.replace('${CMAKE_SOURCE_DIR}', str(root)).replace('${LEMO_ROOT}', str(root))
            if '$' in name or not name.endswith(('.cmake', '.txt')):
                continue
            candidate = Path(name)
            if not candidate.is_absolute():
                candidate = root / candidate if (root / candidate).is_file() else path.parent / candidate
            if not candidate.is_file() and name.startswith(('modules/', 'tests/registration/', 'cmake/')):
                raise ValueError('Missing project CMake registration include: ' + name)
            visit(candidate)

    visit(root / entry)
    return result


def source_text(root, entry='CMakeLists.txt'):
    return '\n'.join(path.read_text() for path in source_files(root, entry))


def copy_sources(root, destination):
    root, destination = Path(root).resolve(), Path(destination)
    for source in source_files(root):
        target = destination / source.relative_to(root)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, target)
