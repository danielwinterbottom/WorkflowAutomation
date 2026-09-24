import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from workflow_automation.cli import BootstrapError
from workflow_automation.drive import DitauAdvance, satisfy


class Fake:
    """A task-shaped object: complete or not, with a run that can be counted.

    A fake used as a submission is "receipted" exactly when it is complete,
    unless told otherwise, so the two notions can be pulled apart in a test.
    """

    def __init__(self, name, complete=False, requires=(), fail=None, receipted=None):
        self.name = name
        self._complete = complete
        self._requires = list(requires)
        self.fail = fail
        self.runs = 0
        self._receipted = complete if receipted is None else receipted

    def output(self):
        fake = self

        class Target:
            path = "/nonexistent/receipt.json" if not fake._receipted else __file__
        return Target()

    def requires(self):
        return self._requires

    def complete(self):
        return self._complete

    def run(self):
        self.runs += 1
        if self.fail:
            raise BootstrapError(self.fail)
        self._complete = True


class SatisfyTests(unittest.TestCase):
    def test_requirements_run_first_and_complete_tasks_are_left_alone(self):
        done = Fake("done", complete=True)
        inner = Fake("inner", requires=[done])
        outer = Fake("outer", requires=[inner])

        satisfy(outer)

        self.assertEqual((done.runs, inner.runs, outer.runs), (0, 1, 1))

    def test_a_refusal_stops_the_walk(self):
        outer = Fake("outer", requires=[Fake("inner", fail="submission is disabled")])
        with self.assertRaisesRegex(BootstrapError, "submission is disabled"):
            satisfy(outer)
        self.assertEqual(outer.runs, 0)


class Status(Fake):
    """A status probe: never complete, writes the report it is told to."""

    def __init__(self, root: Path, report: dict):
        super().__init__("status")
        self.path = root / "status.json"
        self.report = report

    def output(self):
        class Target:
            path = str(self.path)
        return Target()

    def run(self):
        self.runs += 1
        self.path.write_text(json.dumps(self.report))


def report(expected, completed, failed=0, pending=0, queued=0, causes=None):
    return {
        "totals": {"expected": expected, "completed": completed, "failed": failed, "pending": pending},
        "queued_now": queued,
        "causes": causes or {},
    }


class BatchStageTests(unittest.TestCase):
    def task(self, root: Path, allow=False):
        return DitauAdvance(production="test", era="Run3_2022", allow_submission=allow, workspace=str(root))

    def test_a_finished_group_needs_nothing(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            submission = Fake("submission", complete=True)
            resubmission = Fake("resubmission")

            waiting = self.task(root).batch_stage("x", submission, Status(root, report(3, 3)), resubmission)

            self.assertEqual(waiting, [])
            self.assertEqual(resubmission.runs, 0)

    def test_an_unsubmitted_group_is_submitted_then_waited_on(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            submission = Fake("submission")

            waiting = self.task(root).batch_stage(
                "x", submission, Status(root, report(3, 0, pending=3, queued=3)), Fake("resubmission")
            )

            self.assertEqual(submission.runs, 1)
            self.assertEqual(waiting, ["x: 0/3 done, 3 queued, 3 pending, 0 failed"])

    def test_retryable_failures_are_resubmitted_once_the_queue_is_empty(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            resubmission = Fake("resubmission")
            status = Status(root, report(3, 1, failed=2, causes={"walltime": 2}))

            waiting = self.task(root).batch_stage("x", Fake("s", complete=True), status, resubmission)

            self.assertEqual(resubmission.runs, 1)
            self.assertEqual(waiting, ["x: 2 failed job(s) resubmitted, waiting for them"])

    def test_retryable_failures_wait_while_siblings_are_still_queued(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            resubmission = Fake("resubmission")
            status = Status(root, report(3, 0, failed=1, pending=2, queued=2, causes={"walltime": 1}))

            waiting = self.task(root).batch_stage("x", Fake("s", complete=True), status, resubmission)

            self.assertEqual(resubmission.runs, 0)
            self.assertEqual(waiting, ["x: 0/3 done, 2 queued, 2 pending, 1 failed"])

    def test_failures_in_the_code_stop_the_walk(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            status = Status(root, report(3, 1, failed=2, causes={"application": 2}))

            with self.assertRaisesRegex(BootstrapError, "application: 2"):
                self.task(root).batch_stage("x", Fake("s", complete=True), status, Fake("r"))

    def test_the_submission_refusal_is_what_stops_an_unpermitted_walk(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            submission = Fake("submission", fail="submission is disabled")
            with self.assertRaisesRegex(BootstrapError, "submission is disabled"):
                self.task(root).batch_stage("x", submission, Status(root, report(1, 0)), Fake("r"))


class ReceiptTests(unittest.TestCase):
    def test_a_stale_receipt_still_counts_as_submitted(self):
        # The plan's fingerprint moved on, so the task is not complete, but the
        # jobs were submitted and must not be submitted again by the walk.
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            submission = Fake("submission", complete=False, receipted=True)
            task = DitauAdvance(production="test", era="Run3_2022", workspace=str(root))

            waiting = task.batch_stage("x", submission, Status(root, report(3, 3)), Fake("r"))

            self.assertEqual(submission.runs, 0)
            self.assertEqual(waiting, [])


class FinishedReportTests(unittest.TestCase):
    def test_a_group_already_reported_complete_is_not_probed_again(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            status = Status(root, report(3, 1))
            status.path.write_text(json.dumps(report(3, 3)))
            task = DitauAdvance(production="test", era="Run3_2022", workspace=str(root))

            waiting = task.batch_stage("x", Fake("s", complete=True), status, Fake("r"))

            self.assertEqual(waiting, [])
            self.assertEqual(status.runs, 0)

    def test_an_unfinished_report_is_refreshed(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            status = Status(root, report(3, 3))
            status.path.write_text(json.dumps(report(3, 1, pending=2, queued=2)))
            task = DitauAdvance(production="test", era="Run3_2022", workspace=str(root))

            waiting = task.batch_stage("x", Fake("s", complete=True), status, Fake("r"))

            self.assertEqual(waiting, [])
            self.assertEqual(status.runs, 1)


class ReadinessTests(unittest.TestCase):
    def test_readiness_is_skipped_when_everything_is_already_submitted(self):
        readiness = Fake("readiness", fail="a valid CMS proxy is required")
        DitauAdvance.prepare_if_needed(readiness, [Fake("a", complete=True), Fake("b", complete=True)])
        self.assertEqual(readiness.runs, 0)

    def test_readiness_runs_when_a_submission_is_still_due(self):
        readiness = Fake("readiness")
        DitauAdvance.prepare_if_needed(readiness, [Fake("a", complete=True), Fake("b")])
        self.assertEqual(readiness.runs, 1)


class PostProcessingTests(unittest.TestCase):
    """Each step waits on the files the previous one writes."""

    def setup(self, root: Path, merged=True, converted=True, plots_done=False):
        task = DitauAdvance(production="test", era="Run3_2022", allow_submission=True, workspace=str(root))
        merge = Fake("merge")
        convert = Fake("convert")
        convert.unmerged_datasets = lambda: [] if merged else ["DY"]
        plot_plan = Fake("plot_plan")
        plot = Fake("plot", complete=plots_done)
        plot.unconverted_datasets = lambda: [] if converted else ["DY"]
        patches = [
            patch("workflow_automation.drive.DitauMergeParquet", return_value=merge),
            patch("workflow_automation.drive.DitauParquetToRoot", return_value=convert),
            patch("workflow_automation.drive.TidalControlPlotPlan", return_value=plot_plan),
            patch("workflow_automation.drive.TidalControlPlotSubmission", return_value=plot),
        ]
        for item in patches:
            item.start()
            self.addCleanup(item.stop)
        return task, merge, convert, plot_plan, plot

    def test_a_channel_with_plots_needs_nothing(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            task, merge, convert, plot_plan, plot = self.setup(Path(temporary_directory), plots_done=True)
            self.assertEqual(task.post_processing("mm"), [])
            self.assertEqual((merge.runs, convert.runs, plot.runs), (0, 0, 0))

    def test_the_merge_is_submitted_and_then_waited_on(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            task, merge, convert, plot_plan, plot = self.setup(Path(temporary_directory), merged=False)
            self.assertEqual(task.post_processing("mm"), ["merge mm: 1 dataset(s) not yet merged"])
            self.assertEqual((merge.runs, convert.runs, plot.runs), (1, 0, 0))

    def test_the_conversion_follows_the_merge_and_the_plots_the_conversion(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            task, merge, convert, plot_plan, plot = self.setup(Path(temporary_directory), converted=False)
            self.assertEqual(task.post_processing("mm"), ["conversion mm: 1 dataset(s) not yet converted"])
            self.assertEqual((merge.runs, convert.runs, plot.runs), (1, 1, 0))

            convert.unmerged_datasets = lambda: []
            plot.unconverted_datasets = lambda: []
            self.assertEqual(task.post_processing("mm"), [])
            self.assertEqual((plot_plan.runs, plot.runs), (1, 1))


class RunTests(unittest.TestCase):
    def test_one_pass_reports_and_returns_without_waiting(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            task = DitauAdvance(production="test", era="Run3_2022", workspace=str(root))
            with patch.object(DitauAdvance, "advance", return_value=["standard tt: 1/3 done"]), patch(
                "workflow_automation.drive.time.sleep"
            ) as sleep:
                task.run()
            self.assertEqual(sleep.call_count, 0)
            written = json.loads(Path(task.output().path).read_text())
            self.assertEqual(written["waiting_on"], ["standard tt: 1/3 done"])

    def test_waiting_polls_until_nothing_is_left(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            task = DitauAdvance(production="test", era="Run3_2022", wait=True, poll_seconds=1, workspace=str(root))
            passes = iter([["merge mm: 2 dataset(s) not yet merged"], ["conversion mm: 1 dataset(s) not yet converted"], []])
            with patch.object(DitauAdvance, "advance", side_effect=lambda: next(passes)), patch(
                "workflow_automation.drive.time.sleep"
            ) as sleep:
                task.run()
            self.assertEqual(sleep.call_count, 2)
            self.assertEqual(json.loads(Path(task.output().path).read_text())["passes"], 3)


if __name__ == "__main__":
    unittest.main()
