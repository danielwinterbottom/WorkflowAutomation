"""Walk one era of a production through every stage, waiting on the farm.

Each stage of the ditau production is its own gated task: a plan, a
submission with a receipt, a status probe, a resubmission, a derived file. That
keeps every step inspectable and refusable on its own, but it leaves the
sequence itself to whoever is at the keyboard: submit, look at the status,
wait, resubmit what failed, sum the counts, submit the next thing. This task
does the walking. It performs whatever the era is ready for, reports what it is
waiting on, and with `--wait` keeps going until the era's plots are submitted or
something needs a person.

It adds no new way to submit anything. Every submission still goes through the
task that owns it, with that task's own refusals, so `--allow-submission` here
means exactly what it means on each of them. What stops the walk is what would
have stopped a person: a missing proxy, a submission attempt that left an
unresolved intent, jobs that failed in the code, a file the workflow did not
write.
"""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path

import law
import luigi

from workflow_automation import batch
from workflow_automation.cli import BootstrapError
from workflow_automation.tasks import (
    DEFAULT_CONFIG,
    DEFAULT_PRODUCTIONS,
    DEFAULT_WORKSPACE,
    DitauEffectiveEventReadiness,
    DitauEffectiveEventResubmission,
    DitauEffectiveEventStatus,
    DitauEffectiveEventSubmission,
    DitauMergeParquet,
    DitauParquetToRoot,
    DitauStandardAnalysisReadiness,
    DitauStandardAnalysisResubmission,
    DitauStandardAnalysisStatus,
    DitauStandardAnalysisSubmission,
    DitauStitchingAndParams,
    TidalControlPlotPlan,
    TidalControlPlotSubmission,
)

TREES = ("Events", "EventsNotSelected")


def receipted(submission: law.Task) -> bool:
    """Whether a submission has happened, whatever the plan says since.

    A submission's own completeness is tied to the plan's fingerprint, so a
    later HiggsDNA commit makes every receipt look stale. That is the right
    signal for "might this need redoing", which the change report answers per
    channel and `--supersede` acts on. It is the wrong signal for "has this
    been submitted": the walk must never submit a channel a second time on
    its own because the code moved on.
    """
    return Path(submission.output().path).is_file()


def satisfy(task: law.Task) -> None:
    """Run a task after its requirements, the way the scheduler would.

    Requirements are met first, depth first, and a task that is already
    complete is left alone. Nothing here decides whether a task may run: each
    one carries its own refusals, and those are what stop the walk.
    """
    for requirement in luigi.task.flatten(task.requires()):
        satisfy(requirement)
    if not task.complete():
        task.run()


class DitauAdvance(law.Task):
    """Advance one era of a production as far as the farm allows right now."""

    production = luigi.Parameter(default="cp_2022_test")
    era = luigi.Parameter(default="Run3_2022")
    allow_submission = luigi.BoolParameter(
        default=False,
        significant=False,
        description="let every stage submit to the farm; without it the walk stops at the "
        "first submission the era needs",
    )
    allow_overwrite = luigi.BoolParameter(
        default=False,
        significant=False,
        description="let the derived counts, stitching and params files replace committed "
        "ones that carry no workflow provenance",
    )
    wait = luigi.BoolParameter(
        default=False,
        significant=False,
        description="keep polling until the era's plots are submitted or something needs a "
        "person; without it one pass is made and what is being waited on is reported",
    )
    poll_seconds = luigi.IntParameter(default=600, significant=False)
    config = luigi.Parameter(default=str(DEFAULT_CONFIG), significant=False)
    productions_config = luigi.Parameter(default=str(DEFAULT_PRODUCTIONS), significant=False)
    workspace = luigi.Parameter(default=str(DEFAULT_WORKSPACE), significant=False)
    environment_root = luigi.OptionalParameter(default=None, significant=False)

    def complete(self) -> bool:
        # The era's state is on disk and on the farm, not in a file this task
        # writes, so every run looks again.
        return False

    def output(self) -> law.LocalFileTarget:
        state = (
            Path(self.workspace).expanduser().resolve()
            / ".workflow_automation"
            / "productions"
            / str(self.production)
        )
        return law.LocalFileTarget(str(state / "status" / f"advance-{self.era}.json"))

    def common(self) -> dict[str, object]:
        return {
            "production": self.production,
            "config": self.config,
            "productions_config": self.productions_config,
            "workspace": self.workspace,
            "environment_root": self.environment_root,
        }

    def channels(self) -> list[str]:
        data = json.loads(Path(self.productions_config).read_text())
        try:
            return list(data["productions"][str(self.production)]["channels"])
        except KeyError as exc:
            raise BootstrapError(f"unknown production {self.production!r}") from exc

    # -- one group of batch jobs: submit, read its status, resubmit what can be

    def batch_stage(
        self,
        label: str,
        submission: law.Task,
        status: law.Task,
        resubmission: law.Task,
    ) -> list[str]:
        """Bring one group of jobs as far as it can go; say what it still waits on.

        A group is done when every job completed. Failures with a cause the
        site can answer, such as a wall-clock or memory limit, are resubmitted
        once nothing of the group is still queued, so the resubmission sees
        the whole picture. Failures in the code stop the walk: nothing here can
        fix them, and resubmitting them would fail the same way.
        """
        if not receipted(submission):
            satisfy(submission)
        report = self.finished_report(status)
        if report is None:
            status.run()
            report = json.loads(Path(status.output().path).read_text())
        totals = report["totals"]
        if totals["completed"] == totals["expected"] and totals["expected"] > 0:
            return []
        queued = int(report.get("queued_now") or 0)
        causes = {str(k): int(v) for k, v in report.get("causes", {}).items()}
        stuck = {k: v for k, v in causes.items() if k not in batch.RETRYABLE}
        if stuck and queued == 0 and totals["pending"] == 0:
            raise BootstrapError(
                f"{label}: {sum(stuck.values())} job(s) failed for reasons a resubmission "
                f"cannot answer ({', '.join(f'{k}: {v}' for k, v in sorted(stuck.items()))}); "
                f"see {status.output().path}. After a fix, DitauStandardAnalysisResubmission "
                "or DitauEffectiveEventResubmission with --after-fix resubmits them"
            )
        retryable = sum(v for k, v in causes.items() if k in batch.RETRYABLE)
        if retryable and queued == 0 and totals["pending"] == 0:
            satisfy(resubmission)
            return [f"{label}: {retryable} failed job(s) resubmitted, waiting for them"]
        return [
            f"{label}: {totals['completed']}/{totals['expected']} done, {queued} queued, "
            f"{totals['pending']} pending, {totals['failed']} failed"
        ]

    @staticmethod
    def prepare_if_needed(readiness: law.Task, submissions: list[law.Task]) -> None:
        """Run discovery and readiness only when something is still to be submitted.

        Readiness asks for a grid proxy, which only a person can create. An
        era whose submissions are all receipted has no use for one, and the
        rest of the walk, from job status to plots, must not stop for it.
        """
        if not all(receipted(item) for item in submissions):
            satisfy(readiness)

    @staticmethod
    def finished_report(status: law.Task) -> dict[str, object] | None:
        """An earlier status report, if it already showed every job complete.

        A probe reads every job's output, and an era has tens of thousands.
        Completed jobs do not become incomplete, so once a report has seen
        the whole group finish there is nothing new to learn from reading it
        again on every pass.
        """
        try:
            report = json.loads(Path(status.output().path).read_text())
            totals = report["totals"]
        except (OSError, KeyError, json.JSONDecodeError):
            return None
        if totals.get("expected", 0) > 0 and totals.get("completed") == totals.get("expected"):
            return report
        return None

    def effective_trees(self) -> list[str]:
        common = self.common()
        submissions = {
            tree: DitauEffectiveEventSubmission(
                era=self.era, tree=tree, allow_submission=self.allow_submission, **common
            )
            for tree in TREES
        }
        self.prepare_if_needed(
            DitauEffectiveEventReadiness(era=self.era, **common), list(submissions.values())
        )
        waiting: list[str] = []
        for tree in TREES:
            waiting += self.batch_stage(
                f"effective {tree}",
                submissions[tree],
                DitauEffectiveEventStatus(era=self.era, tree=tree, **common),
                DitauEffectiveEventResubmission(
                    era=self.era, tree=tree, allow_submission=self.allow_submission, **common
                ),
            )
        return waiting

    def derived_files(self) -> None:
        satisfy(
            DitauStitchingAndParams(
                era=self.era, allow_overwrite=self.allow_overwrite, **self.common()
            )
        )

    def standard_analysis(self) -> list[str]:
        common = self.common()
        submissions = {
            channel: DitauStandardAnalysisSubmission(
                era=self.era, channel=channel, allow_submission=self.allow_submission, **common
            )
            for channel in self.channels()
        }
        self.prepare_if_needed(
            DitauStandardAnalysisReadiness(era=self.era, **common), list(submissions.values())
        )
        waiting: list[str] = []
        for channel in self.channels():
            waiting += self.batch_stage(
                f"standard {channel}",
                submissions[channel],
                DitauStandardAnalysisStatus(era=self.era, channel=channel, **common),
                DitauStandardAnalysisResubmission(
                    era=self.era, channel=channel, allow_submission=self.allow_submission,
                    **common,
                ),
            )
        return waiting

    def post_processing(self, channel: str) -> list[str]:
        """Merge, convert and plot one channel, each once the one before has finished.

        The merge and the conversion have receipts that prove submission, not
        completion, so each next step waits on the files the previous one
        writes, exactly as its own precondition would insist.
        """
        common = self.common()
        allow = {"allow_submission": self.allow_submission}
        plot = TidalControlPlotSubmission(era=self.era, channel=channel, **allow, **common)
        if plot.complete():
            return []
        merge = DitauMergeParquet(era=self.era, channel=channel, **allow, **common)
        convert = DitauParquetToRoot(era=self.era, channel=channel, **allow, **common)
        if not merge.complete():
            satisfy(merge)
        unmerged = convert.unmerged_datasets()
        if unmerged:
            return [f"merge {channel}: {len(unmerged)} dataset(s) not yet merged"]
        if not convert.complete():
            satisfy(convert)
        unconverted = plot.unconverted_datasets()
        if unconverted:
            return [f"conversion {channel}: {len(unconverted)} dataset(s) not yet converted"]
        satisfy(TidalControlPlotPlan(era=self.era, channel=channel, **common))
        satisfy(plot)
        return []

    def advance(self) -> list[str]:
        """One pass over the era; what it is waiting on, or nothing when done."""
        waiting = self.effective_trees()
        if waiting:
            return waiting
        self.derived_files()
        waiting = self.standard_analysis()
        if waiting:
            return waiting
        for channel in self.channels():
            waiting += self.post_processing(channel)
        return waiting

    def run(self) -> None:
        passes = 0
        while True:
            passes += 1
            waiting = self.advance()
            stamp = datetime.now(timezone.utc).isoformat(timespec="seconds")
            Path(self.output().path).parent.mkdir(parents=True, exist_ok=True)
            Path(self.output().path).write_text(
                json.dumps(
                    {
                        "schema_version": 1,
                        "checked_at": stamp,
                        "production": str(self.production),
                        "era": str(self.era),
                        "passes": passes,
                        "waiting_on": waiting,
                    },
                    indent=2,
                    sort_keys=True,
                )
                + "\n"
            )
            if not waiting:
                print(f"[advance] {self.era}: every stage through the plots is submitted", flush=True)
                return
            print(f"[advance] {self.era} at {stamp}, waiting on:", flush=True)
            for item in waiting:
                print(f"  {item}", flush=True)
            if not self.wait:
                print("[advance] rerun to take the next step, or pass --wait to keep polling", flush=True)
                return
            time.sleep(int(self.poll_seconds))
