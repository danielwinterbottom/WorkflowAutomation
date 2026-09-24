"""Site-aware batch resource resolution and job failure classification.

Nothing here is specific to HiggsDNA or to effective events. Every stage of the
analysis submits Condor jobs, so how a failed job is diagnosed and what it should
be given on a retry belongs in one place.
"""

from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass
from pathlib import Path

from workflow_automation.cli import BootstrapError


# Why a job did not finish. The distinction matters because only some of these
# can be fixed by resubmitting, and resubmitting the rest wastes the farm.
WALLTIME = "walltime"
MEMORY = "memory"
INFRASTRUCTURE = "infrastructure"
APPLICATION = "application"
RACE = "race"
INCOMPLETE = "incomplete"
ATTEMPTS = "attempts"
STALLED = "stalled"
UNKNOWN = "unknown"

# Causes worth resubmitting. Absent on purpose: an application error, because the
# code or configuration is wrong and a retry reproduces it exactly; a job that has
# exhausted the site's run-count limit, because the farm has already tried it
# repeatedly; and a stalled job, which was alive but doing nothing and needs
# looking at rather than running again.
# A race between jobs of one dataset is not a fault in the code either, but
# unlike an application error it does not recur on its own: run alone, the
# same job simply finishes.
RETRYABLE = {WALLTIME, MEMORY, INFRASTRUCTURE, INCOMPLETE, RACE}


@dataclass(frozen=True)
class NodeClass:
    name: str
    max_runtime_seconds: int
    memory_per_slot_mb: int


@dataclass(frozen=True)
class Slot:
    """One concrete way to run a job: a node class and a number of cores."""

    node_class: NodeClass
    cpus: int

    @property
    def runtime_seconds(self) -> int:
        # Stay a second inside the class limit, as the existing submit files do.
        return self.node_class.max_runtime_seconds - 1

    @property
    def memory_mb(self) -> int:
        return self.node_class.memory_per_slot_mb * self.cpus

    @property
    def cost(self) -> tuple[int, int, int]:
        """Cheapest first: fewest cores, then shortest class, then smallest slot.

        Cores lead because a single-threaded job handed two slots wastes one.
        Class length comes next so a job that needs ten hours is not sent to the
        forty-eight hour queue for no reason.
        """
        return (self.cpus, self.node_class.max_runtime_seconds, self.node_class.memory_per_slot_mb)

    def submit_lines(self, runtime_attribute: str) -> list[str]:
        return [
            f"request_cpus = {self.cpus}",
            f"request_memory = {self.memory_mb}",
            f"{runtime_attribute} = {self.runtime_seconds}",
        ]

    def describe(self) -> str:
        return (
            f"{self.node_class.name} x{self.cpus} "
            f"({self.runtime_seconds / 3600:.0f}h, {self.memory_mb}MB)"
        )


@dataclass(frozen=True)
class Demand:
    """What a job has been *shown* to need, from the failures actually seen.

    Only observed failures raise these floors. A job that ran out of time has
    demonstrated nothing about its memory, so escalating its wall clock must not
    drag along whatever memory its previous slot happened to provide.
    """

    minimum_runtime_seconds: int = 0
    minimum_memory_mb: int = 0

    def after(self, cause: str, runtime_seconds: int, memory_mb: int) -> "Demand":
        """Raise the floor on whichever axis the failure demonstrated, and only that one."""
        if cause == WALLTIME:
            return Demand(
                max(self.minimum_runtime_seconds, runtime_seconds + 1), self.minimum_memory_mb
            )
        if cause == MEMORY:
            return Demand(
                self.minimum_runtime_seconds, max(self.minimum_memory_mb, memory_mb + 1)
            )
        return self


@dataclass(frozen=True)
class Site:
    name: str
    runtime_attribute: str
    node_classes: tuple[NodeClass, ...]
    max_cpus_per_job: int
    max_attempts: int

    def slots(self) -> list[Slot]:
        options = [
            Slot(node_class=item, cpus=cpus)
            for item in self.node_classes
            for cpus in range(1, self.max_cpus_per_job + 1)
        ]
        return sorted(options, key=lambda item: item.cost)

    def classes_for(self, runtime_seconds: int) -> list[NodeClass]:
        return [item for item in self.node_classes if item.max_runtime_seconds >= runtime_seconds]

    def select(self, demand: Demand) -> Slot:
        """Cheapest slot that satisfies everything the job has been shown to need."""
        for slot in self.slots():
            if (
                slot.runtime_seconds >= demand.minimum_runtime_seconds
                and slot.memory_mb >= demand.minimum_memory_mb
            ):
                return slot
        raise BootstrapError(
            f"no slot at site {self.name!r} provides at least "
            f"{demand.minimum_runtime_seconds}s and {demand.minimum_memory_mb}MB within "
            f"{self.max_cpus_per_job} core(s). This is a deliberate stop rather than a farm "
            "limit: the work should be split differently instead. Raise max_cpus_per_job in "
            "the batch configuration if you would rather trade that away."
        )

    def next_step(self, cause: str, slot: Slot | None, demand: Demand | None = None) -> tuple[Slot, Demand]:
        """Escalate only what the observed failure actually demonstrated."""
        if slot is None:
            if cause not in RETRYABLE:
                raise BootstrapError(f"failure cause {cause!r} is not resubmittable")
            current = demand or Demand()
            return self.select(current), current
        return self.escalate(cause, slot.runtime_seconds, slot.memory_mb, demand)

    def escalate(
        self,
        cause: str,
        runtime_seconds: int,
        memory_mb: int,
        demand: Demand | None = None,
    ) -> tuple[Slot, Demand]:
        """Escalate from whatever the job actually ran with.

        Taking plain numbers rather than a Slot matters for the first retry: the
        job's original submit file is the truth about what it ran with, and that
        need not correspond to any slot this policy would have chosen.
        """
        if cause not in RETRYABLE:
            raise BootstrapError(f"failure cause {cause!r} is not resubmittable")
        updated = (demand or Demand()).after(cause, runtime_seconds, memory_mb)
        return self.select(updated), updated


SUBMIT_VALUE = re.compile(r"^\s*([+]?\w+)\s*=\s*(.+?)\s*$")


def read_submit_resources(submit_file: Path, runtime_attribute: str) -> tuple[int, int, int]:
    """Read cores, memory and wall clock back out of an existing submit file."""
    values: dict[str, str] = {}
    for line in submit_file.read_text().splitlines():
        matched = SUBMIT_VALUE.match(line)
        if matched:
            values[matched.group(1).lower()] = matched.group(2)

    def number(key: str, default: int) -> int:
        try:
            return int(float(values.get(key.lower(), default)))
        except (TypeError, ValueError):
            return default

    return (
        number("request_cpus", 1),
        number("request_memory", 0),
        number(runtime_attribute, 0),
    )


def load_site(config_path: Path, name: str) -> Site:
    try:
        data = json.loads(Path(config_path).read_text())
    except FileNotFoundError as exc:
        raise BootstrapError(f"batch configuration not found: {config_path}") from exc
    except json.JSONDecodeError as exc:
        raise BootstrapError(f"invalid JSON in {config_path}: {exc}") from exc
    try:
        site = data["sites"][name]
    except KeyError as exc:
        known = ", ".join(sorted(data.get("sites", {})))
        raise BootstrapError(f"unknown batch site {name!r}; configured: {known}") from exc
    classes = tuple(
        NodeClass(
            name=item["name"],
            max_runtime_seconds=int(item["max_runtime_seconds"]),
            memory_per_slot_mb=int(item["memory_per_slot_mb"]),
        )
        for item in site["node_classes"]
    )
    if not classes:
        raise BootstrapError(f"batch site {name!r} declares no node classes")
    escalation = site.get("escalation", {})
    return Site(
        name=name,
        runtime_attribute=site.get("runtime_attribute", "+MaxRuntime"),
        node_classes=classes,
        max_cpus_per_job=int(site.get("max_cpus_per_job", 1)),
        max_attempts=int(escalation.get("max_attempts", 3)),
    )


# Condor states its own reasons in the job log; the application states its in
# stderr. These patterns are matched against what this farm actually writes, not
# against what the manual suggests it might. Imperial enforces limits by holding
# jobs through SYSTEM_PERIODIC_HOLD, so the reason line is what carries the cause
# and the words "MaxRuntime" and "maximum" never appear.
_WALLTIME_PATTERNS = (
    re.compile(r"wall\s*time\s+exceeded", re.IGNORECASE),
    re.compile(r"MaxRuntime", re.IGNORECASE),
    re.compile(r"max(imum)?\s+(wall\s*)?(clock|runtime|time)\s+exceeded", re.IGNORECASE),
    re.compile(r"job\s+ran\s+for\s+too\s+long", re.IGNORECASE),
)
_MEMORY_PATTERNS = (
    re.compile(r"memory\s+usage\s+exceeded", re.IGNORECASE),
    re.compile(r"exceeded\s+memory", re.IGNORECASE),
    re.compile(r"out\s+of\s+memory", re.IGNORECASE),
    re.compile(r"\bOOM\b"),
    re.compile(r"MemoryError"),
    re.compile(r"Killed\s*$", re.MULTILINE),
    re.compile(r"std::bad_alloc"),
    re.compile(r"Cannot allocate memory", re.IGNORECASE),
    # How this farm actually reports it. Memory is not in the schedd's
    # SYSTEM_PERIODIC_HOLD policy at all; the startd enforces it through cgroups
    # and holds the job with this message, which says neither "exceeded" nor
    # "out of memory".
    re.compile(r"over\s+cgroup\s+memory\s+limit", re.IGNORECASE),
    re.compile(r"cgroup\s+memory\s+limit", re.IGNORECASE),
    re.compile(r"higher\s+request_memory", re.IGNORECASE),
)
# Jobs of one dataset write into one directory; the first to create it wins and
# the rest, having checked a moment earlier, fail. Nothing was wrong with the
# input or the code path that matters, so this is read before the traceback is.
_RACE_PATTERNS = (
    re.compile(r"FileExistsError: \[Errno 17\] File exists"),
)
_APPLICATION_PATTERNS = (
    re.compile(r"^Traceback \(most recent call last\)", re.MULTILINE),
    re.compile(r"ModuleNotFoundError"),
    re.compile(r"ImportError"),
    re.compile(r"SyntaxError"),
)
_INFRASTRUCTURE_PATTERNS = (
    re.compile(r"was evicted", re.IGNORECASE),
    re.compile(r"shadow exception", re.IGNORECASE),
    re.compile(r"failed to execute", re.IGNORECASE),
    re.compile(r"transfer\s+.*fail", re.IGNORECASE),
)
# The schedd holds a job when it exceeds MaxRuntime, when it has started more
# than three times, or when it has run over an hour below 2% CPU. Memory is
# absent from that policy, but it is not unenforced: the startd applies a cgroup
# limit and holds the job with its own message. Both places have to be read.
_ATTEMPTS_PATTERNS = (
    re.compile(r"exceeding\s+max\s+run\s+count", re.IGNORECASE),
    re.compile(r"JobRunCount", re.IGNORECASE),
)
_STALLED_PATTERNS = (
    re.compile(r"RemoteSysCpu.*RemoteUserCpu", re.IGNORECASE),
    re.compile(r"low\s+cpu\s+efficiency", re.IGNORECASE),
)
_HELD_PATTERN = re.compile(
    r"Job was held|Job held by|SYSTEM_PERIODIC_HOLD|OnExitHold", re.IGNORECASE
)


def events_for_proc(log_text: str, proc: int) -> str:
    """Extract one proc's events from a shared cluster log.

    Condor writes a single log per cluster covering every proc in it, so reading
    the whole file would attribute one proc's hold to all of its siblings. Each
    event begins `NNN (cluster.proc.subproc)` and continues, indented, until the
    terminating `...` line.
    """
    wanted = re.compile(rf"^\d{{3}} \(\d+\.{proc:03d}\.\d+\)")
    header = re.compile(r"^\d{3} \(\d+\.\d+\.\d+\)")
    kept: list[str] = []
    keeping = False
    for line in log_text.splitlines():
        if header.match(line):
            keeping = bool(wanted.match(line))
        if keeping:
            kept.append(line)
        if line.strip() == "..." and keeping:
            keeping = False
    return "\n".join(kept)


def classify_failure(log_text: str = "", stderr_text: str = "", stdout_text: str = "") -> str:
    """Say why a job did not finish, from what Condor and the job itself recorded.

    The order reflects where each cause is actually observable at this site.
    Condor's hold reasons carry wall clock, run count and stalls. Memory is not
    among them: the schedd has no memory condition, so an over-large job is
    killed inside its slot and only its own output shows it.
    """
    condor = log_text or ""
    combined = f"{stderr_text}\n{stdout_text}"

    if any(pattern.search(condor) for pattern in _ATTEMPTS_PATTERNS):
        return ATTEMPTS
    if any(pattern.search(condor) for pattern in _WALLTIME_PATTERNS):
        return WALLTIME
    if any(pattern.search(condor) for pattern in _MEMORY_PATTERNS):
        return MEMORY
    if any(pattern.search(condor) for pattern in _STALLED_PATTERNS):
        return STALLED
    if any(pattern.search(condor) for pattern in _INFRASTRUCTURE_PATTERNS):
        return INFRASTRUCTURE
    if _HELD_PATTERN.search(condor):
        # A hold we cannot read is a site limit we have not learned. Retrying it
        # unchanged would simply meet the same limit again.
        return UNKNOWN

    # Nothing in Condor's account explains it, so ask the job. Memory is checked
    # before application errors because an out-of-memory kill often lands
    # mid-traceback, and reading that as a code fault would stop us retrying
    # something a larger slot would finish.
    if any(pattern.search(combined) for pattern in _MEMORY_PATTERNS):
        return MEMORY
    if any(pattern.search(combined) for pattern in _RACE_PATTERNS):
        return RACE
    if any(pattern.search(combined) for pattern in _APPLICATION_PATTERNS):
        return APPLICATION
    if condor.strip() or combined.strip():
        return INCOMPLETE
    return UNKNOWN
