"""What one channel of the standard analysis actually depends on.

A HiggsDNA commit invalidates every channel's plan, but a change to the tau
energy scale cannot alter the mm channel, and a change to a simulation-only
correction cannot alter the data. The dependency sets here let the workflow
say which channel, and which kind of input, a change reaches.

The sets are derived from HiggsDNA itself rather than maintained by hand. The
channel's analysis configuration names the corrections it applies to data and
to simulation; the systematics package's registries say which function each
name is; and the function's source names the payload files it opens. What the
registries do not cover is listed in one small table, and anything still
unknown is reported rather than silently treated as harmless.
"""

from __future__ import annotations

import ast
import hashlib
import json
import re
from pathlib import Path

from workflow_automation.cli import BootstrapError, run_git

#: the package the ditau corrections live in, relative to the checkout
SYSTEMATICS = "higgs_dna/systematics/ditau"

#: the workflow every channel runs; the code it imports is shared by all
WORKFLOW = "higgs_dna/workflows/ditau.py"

#: what every channel reads besides the code: the runner and the golden JSONs
SHARED_PATHS = (
    "scripts/ditau/processing/run.py",
    "scripts/ditau/processing/run_analysis.py",
    "higgs_dna/metaconditions/CAF/certification",
)

#: corrections the workflow applies itself rather than through the registries
UNREGISTERED = {
    "Jet_EnergyCorrection": (
        f"{SYSTEMATICS}/jet_systematics_json.py",
        f"{SYSTEMATICS}/JSONs/JME",
    ),
    "Jet_EnergyResolutionCorrection": (
        f"{SYSTEMATICS}/jet_systematics_json.py",
        f"{SYSTEMATICS}/JSONs/JME",
    ),
    "MET_Recoil": (
        "higgs_dna/tools/ditau/recoil_corrector.py",
        f"{SYSTEMATICS}/JSONs/ZpT_MET_Recoil",
    ),
}

#: the registries a correction name is looked up in
REGISTRIES = ("object_corrections", "weight_corrections")


def blob_id(path: Path) -> str:
    """Git's own identifier for a file's content.

    Using the same identifier as git means a snapshot taken from the working
    tree and one read back from a commit compare directly.
    """
    content = path.read_bytes()
    digest = hashlib.sha1(f"blob {len(content)}\0".encode())
    digest.update(content)
    return digest.hexdigest()


def module_file(checkout: Path, dotted: str) -> str | None:
    """The file a dotted module name refers to inside the checkout, if any."""
    relative = dotted.replace(".", "/")
    for candidate in (f"{relative}.py", f"{relative}/__init__.py"):
        if (checkout / candidate).is_file():
            return candidate
    return None


def imported_modules(checkout: Path, entry: str, stop_under: str) -> list[str]:
    """The checkout's own modules an entry module imports, transitively.

    Only imports of the checkout's own package are followed, and nothing
    under `stop_under` is entered: the systematics modules are attributed to
    the corrections that use them, so following the package's own imports
    into them would make every correction shared by every channel.
    """
    seen: list[str] = []
    pending = [entry]
    while pending:
        current = pending.pop()
        if current in seen:
            continue
        seen.append(current)
        source = checkout / current
        try:
            tree = ast.parse(source.read_text(), filename=str(source))
        except (OSError, SyntaxError):
            continue
        names: list[str] = []
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
                names.append(node.module)
                names.extend(f"{node.module}.{alias.name}" for alias in node.names)
            elif isinstance(node, ast.Import):
                names.extend(alias.name for alias in node.names)
        for name in names:
            found = module_file(checkout, name)
            if found is None or found in seen:
                continue
            if found.startswith(stop_under + "/") and not found.endswith("/__init__.py"):
                continue
            pending.append(found)
    return sorted(seen)


def registered_functions(checkout: Path) -> dict[str, tuple[str, str]]:
    """Correction name -> (module path, function name), from the registries.

    Read from the package's source rather than imported: the controller
    environment has none of the analysis dependencies, and importing the
    package would run it.
    """
    source = checkout / SYSTEMATICS / "__init__.py"
    tree = ast.parse(source.read_text(), filename=str(source))
    imported: dict[str, str] = {}
    for node in tree.body:
        if isinstance(node, ast.ImportFrom) and node.module:
            module_path = node.module.replace(".", "/") + ".py"
            for alias in node.names:
                imported[alias.asname or alias.name] = module_path
    functions: dict[str, tuple[str, str]] = {}
    for node in tree.body:
        if not isinstance(node, ast.Assign) or len(node.targets) != 1:
            continue
        target = node.targets[0]
        if not isinstance(target, ast.Name) or target.id not in REGISTRIES:
            continue
        if not isinstance(node.value, ast.Dict):
            continue
        for key, value in zip(node.value.keys, node.value.values):
            if not isinstance(key, ast.Constant) or not isinstance(key.value, str):
                continue
            callee = value
            if isinstance(value, ast.Call) and value.args:
                callee = value.args[0]
            if isinstance(callee, ast.Name) and callee.id in imported:
                functions.setdefault(key.value, (imported[callee.id], callee.id))
    return functions


def _string_patterns(node: ast.AST) -> list[str]:
    """String literals under a node, with formatted parts replaced by a wildcard."""
    patterns: list[str] = []
    # The constant pieces of an f-string are nodes of their own; they are
    # taken as part of the pattern, not as names in their own right.
    pieces_of_fstrings = {
        id(part)
        for item in ast.walk(node)
        if isinstance(item, ast.JoinedStr)
        for part in item.values
    }
    for item in ast.walk(node):
        if id(item) in pieces_of_fstrings:
            continue
        if isinstance(item, ast.Constant) and isinstance(item.value, str):
            patterns.append(item.value)
        elif isinstance(item, ast.JoinedStr):
            pieces = []
            for part in item.values:
                if isinstance(part, ast.Constant) and isinstance(part.value, str):
                    pieces.append(part.value)
                else:
                    pieces.append("*")
            patterns.append("".join(pieces))
    return patterns


def payload_patterns(checkout: Path, module_path: str, function_name: str) -> list[str]:
    """The payload files a correction function opens, as glob patterns.

    Payloads are named relative to the module's own directory, with the era
    or working point formatted in, so each becomes a pattern with wildcards
    where the function fills something in. When the function itself names no
    payload, the module's own top-level strings are used: some corrections
    keep their file tables at module level.
    """
    source = checkout / module_path
    tree = ast.parse(source.read_text(), filename=str(source))
    function_nodes = [
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name == function_name
    ]
    candidates: list[str] = []
    for node in function_nodes:
        candidates.extend(_string_patterns(node))
    if not any("JSONs/" in item or "ROOT/" in item for item in candidates):
        for node in tree.body:
            if not isinstance(node, ast.FunctionDef):
                candidates.extend(_string_patterns(node))
    return _payload_paths(module_path, candidates)


#: how a payload is named in the code. Every JSONs and ROOT payload the ditau
#: code opens lives in the systematics package, however the code spells the
#: path to it; the analysis configuration is named relative to the checkout.
_PAYLOAD_MARKERS = (("JSONs/", SYSTEMATICS), ("ROOT/", SYSTEMATICS), ("scripts/ditau/config/", ""))


def _payload_paths(module_path: str, candidates: list[str]) -> list[str]:
    patterns = []
    for item in candidates:
        for marker, base in _PAYLOAD_MARKERS:
            index = item.find(marker)
            if index >= 0:
                tail = item[index:]
                patterns.append(f"{base}/{tail}" if base else tail)
                break
    return sorted(set(patterns))


def module_payloads(checkout: Path, module_path: str) -> list[str]:
    """Every payload a module names anywhere, for code shared by all channels."""
    source = checkout / module_path
    try:
        tree = ast.parse(source.read_text(), filename=str(source))
    except (OSError, SyntaxError):
        return []
    return _payload_paths(module_path, _string_patterns(tree))


def expand(checkout: Path, pattern: str) -> list[str]:
    """Files under the checkout matching a path, directory or glob pattern.

    A file name matching nothing is kept as its own name, so a payload the
    code names but the checkout lacks still shows in the dependency set
    instead of disappearing.
    """
    root = checkout.resolve()
    matches: list[str] = []
    for path in root.glob(pattern):
        if path.is_dir():
            matches.extend(
                str(item.relative_to(root))
                for item in path.rglob("*")
                if item.is_file() and "__pycache__" not in item.parts
            )
        elif path.is_file() and "__pycache__" not in path.parts:
            matches.append(str(path.relative_to(root)))
    if matches:
        return sorted(set(matches))
    # A bare prefix, left when the code assembles a name by concatenation,
    # names nothing that could be tracked.
    return [pattern] if Path(pattern).suffix else []


#: version labels that carry a year without meaning one, such as DeepTau2018v2p5
_VERSION_LABELS = re.compile(r"(DeepTau|MVAoldDM)20\d\dv\d+(p\d+)?")
_YEARS = re.compile(r"20[1-3]\d")
_COLLISIONS = re.compile(r"Collisions(\d\d)(?!\d)")
#: names that single out one detector period of a year: 2022_Summer22EE,
#: Run3_2023BPix, 2022_postEE, 2023_preBPix
_PERIOD = re.compile(
    r"(^(Run3_)?20\d\d(_(Summer|Winter)\d\d)?(EE|BPix)?$)|((pre|post)(EE|BPix))"
)


def era_year_and_variant(era: str) -> tuple[str, str]:
    """The year an era belongs to and its detector-period variant, if any."""
    years = _YEARS.findall(era)
    if len(years) != 1:
        raise BootstrapError(f"cannot tell which year era {era!r} belongs to")
    variant = ""
    for candidate in ("EE", "BPix"):
        if era.endswith(candidate):
            variant = candidate
    return years[0], variant


def component_belongs_to_era(component: str, era: str) -> bool:
    """Whether one path component is for the era, or for no era in particular.

    Payloads are filed under period directories such as 2022_Summer22EE or
    named with the period, such as 2022_postEE. A component naming no year is
    taken to belong to every era. One naming years belongs to the era when
    the era's year is among them. When it also singles out one detector
    period of that year, the era's period must be the same: pre-EE files are
    the plain 2022 era, post-EE files the EE one, and likewise for BPix. A
    name such as Run3_2022-2023 singles out no period, so it belongs to both.
    """
    year, variant = era_year_and_variant(era)
    stripped = _VERSION_LABELS.sub("", component)
    years = set(_YEARS.findall(stripped))
    years.update(f"20{item}" for item in _COLLISIONS.findall(stripped))
    if years and year not in years:
        return False
    # A period marker on its own, such as a postEE directory under a 2022
    # one, still names one period of the year.
    if not _PERIOD.search(stripped):
        return True
    for candidate in ("EE", "BPix"):
        present = candidate in stripped.replace(f"pre{candidate}", "")
        if present != (variant == candidate):
            return False
    return True


#: a directory holding one channel's classifier model
_CHANNEL_MODEL = re.compile(r"^model_(ee|et|mm|mt|tt)$")


def belongs_to(path: str, era: str, channel: str) -> bool:
    """Whether a file is for the era and, where it is per channel, the channel."""
    for part in Path(path).parts:
        if not component_belongs_to_era(part, era):
            return False
        model = _CHANNEL_MODEL.match(part)
        if model and model.group(1) != channel:
            return False
    return True


def correction_paths(checkout: Path, name: str) -> tuple[list[str], bool]:
    """The files one named correction depends on, and whether it was mapped."""
    if name in UNREGISTERED:
        return list(UNREGISTERED[name]), True
    functions = registered_functions(checkout)
    if name not in functions:
        return [], False
    module_path, function_name = functions[name]
    return [module_path, *payload_patterns(checkout, module_path, function_name)], True


def dependency_sets(
    checkout: Path, era: str, channel: str, analysis: dict[str, object]
) -> dict[str, object]:
    """The files one channel's standard analysis reads, by the kind of input.

    `shared` reaches both data and simulation; `data` and `mc` hold what only
    that kind reads. `unmapped` lists correction names nothing here could
    place; they are treated as shared so that an unknown name is never taken
    to be harmless.
    """
    modules = imported_modules(checkout, WORKFLOW, SYSTEMATICS)
    shared = [
        *SHARED_PATHS,
        *modules,
        # What the shared code opens is shared too, whichever kind of input
        # it ends up applied to.
        *(item for module in modules for item in module_payloads(checkout, module)),
        f"scripts/ditau/config/ditau_analysis_{channel}.json",
        f"scripts/ditau/config/{era}/Stitching.yaml",
    ]
    metaconditions = analysis.get("metaconditions")
    if metaconditions:
        shared.append(f"higgs_dna/metaconditions/{metaconditions}.json")
    kinds = {"data": list(analysis.get("corrections_data") or []),
             "mc": list(analysis.get("corrections") or [])}
    unmapped: list[str] = []
    per_kind: dict[str, list[str]] = {"data": [], "mc": []}
    for kind, names in kinds.items():
        for name in names:
            paths, mapped = correction_paths(checkout, name)
            if not mapped:
                unmapped.append(name)
                shared.append(f"{SYSTEMATICS}")
                continue
            per_kind[kind].extend(paths)
    shared_files = sorted(
        {
            item
            for pattern in shared
            for item in expand(checkout, pattern)
            if belongs_to(item, era, channel)
        }
    )
    result: dict[str, object] = {"shared": shared_files, "unmapped": sorted(set(unmapped))}
    for kind, patterns in per_kind.items():
        files = {
            item
            for pattern in patterns
            for item in expand(checkout, pattern)
            if belongs_to(item, era, channel)
        }
        result[kind] = sorted(files - set(shared_files))
    return result


def snapshot(checkout: Path, sets: dict[str, object]) -> dict[str, object]:
    """Content identifiers for every file in the dependency sets, from disk."""
    root = checkout.resolve()
    taken: dict[str, object] = {"unmapped": sets["unmapped"]}
    for kind in ("shared", "data", "mc"):
        taken[kind] = {}
        for relative in sets[kind]:
            path = root / relative
            taken[kind][relative] = blob_id(path) if path.is_file() else None
    return taken


def snapshot_at_commit(checkout: Path, commit: str, sets: dict[str, object]) -> dict[str, object]:
    """Content identifiers for the dependency sets as they were at a commit."""
    listing = run_git(["ls-tree", "-r", commit], cwd=checkout)
    blobs: dict[str, str] = {}
    for line in listing.splitlines():
        meta, _, name = line.partition("\t")
        fields = meta.split()
        if len(fields) == 3 and fields[1] == "blob":
            blobs[name] = fields[2]
    taken: dict[str, object] = {"unmapped": sets["unmapped"]}
    for kind in ("shared", "data", "mc"):
        taken[kind] = {relative: blobs.get(relative) for relative in sets[kind]}
    return taken


def commit_before(checkout: Path, timestamp: str) -> str:
    """The newest commit on the current history no later than a timestamp.

    For submissions made before snapshots were recorded. The checkout is kept
    at a pinned commit, so the commit current at the time of submission is
    the best available statement of what ran.
    """
    commit = run_git(["rev-list", "-1", f"--before={timestamp}", "HEAD"], cwd=checkout)
    if not commit:
        raise BootstrapError(f"no commit in the checkout's history precedes {timestamp}")
    return commit


def compare(before: dict[str, object], after: dict[str, object]) -> dict[str, list[str]]:
    """Which files differ between two snapshots, by kind.

    A file present on one side only counts as changed: a payload added for a
    channel is as much a change as one edited.
    """
    differences: dict[str, list[str]] = {}
    for kind in ("shared", "data", "mc"):
        old = before.get(kind, {})
        new = after.get(kind, {})
        differences[kind] = sorted(
            name for name in set(old) | set(new) if old.get(name) != new.get(name)
        )
    return differences


def affected_kinds(differences: dict[str, list[str]]) -> dict[str, list[str]]:
    """What a data run and a simulation run would each see changed."""
    return {
        "data": sorted(set(differences["shared"]) | set(differences["data"])),
        "mc": sorted(set(differences["shared"]) | set(differences["mc"])),
    }


def describe(sets: dict[str, object]) -> str:
    return json.dumps(
        {kind: len(sets[kind]) for kind in ("shared", "data", "mc")}
        | {"unmapped": sets["unmapped"]},
        sort_keys=True,
    )
