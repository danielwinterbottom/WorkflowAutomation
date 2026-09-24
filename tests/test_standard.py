import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from workflow_automation.cli import BootstrapError
from workflow_automation.tasks import (
    DitauEffectiveEventSubmission,
    DitauStandardAnalysisReadiness,
    DitauStandardAnalysisSubmission,
)


class StandardAnalysisSubmissionTests(unittest.TestCase):
    """Step 6 carries the same safeguards as the effective-event submissions."""

    def command(self, root: Path, channel="tt", **extra):
        return {
            "stage": "standard-analysis",
            "era": "Run3_2022",
            "channel": channel,
            "submits_jobs": True,
            "cwd": str(root),
            "environment_bin": str(root / "envbin"),
            "argv": [
                "python", "run.py", "--channels", channel,
                "--submission-manifest-dir", str(root / "records"),
            ],
            **extra,
        }

    def task(self, root: Path, channel="tt", allow=False):
        return DitauStandardAnalysisSubmission(
            production="test", era="Run3_2022", channel=channel,
            allow_submission=allow, workspace=str(root),
        )

    def test_refuses_without_explicit_opt_in(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            with self.assertRaisesRegex(BootstrapError, "submission is disabled"):
                self.task(root).run()

    def test_an_unresolved_intent_blocks_retry(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            task = self.task(root, allow=True)
            intent = task.intent_path()
            intent.parent.mkdir(parents=True, exist_ok=True)
            intent.write_text('{"status": "failed"}')
            with patch.object(DitauStandardAnalysisReadiness, "complete", return_value=True):
                with self.assertRaisesRegex(BootstrapError, "intent already exists"):
                    task.run()

    def test_each_channel_is_submitted_separately(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            commands = [self.command(root, c) for c in ("tt", "et", "mt")]
            task = self.task(root, channel="et")
            with patch.object(DitauStandardAnalysisReadiness, "commands", return_value=commands):
                self.assertEqual(task.command()["channel"], "et")

    def test_a_channel_the_plan_does_not_cover_is_refused(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            commands = [self.command(root, "tt")]
            task = self.task(root, channel="mm")
            with patch.object(DitauStandardAnalysisReadiness, "commands", return_value=commands):
                with self.assertRaisesRegex(BootstrapError, "no unique standard-analysis"):
                    task.command()

    def test_records_are_matched_per_channel(self):
        # One record directory holds every channel, so a pattern that ignored the
        # channel would let one channel's record vouch for another's submission.
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            records = root / "records"
            records.mkdir()
            for name in ("01_01_2026__Run3_2022__tt__Events.json",
                         "01_01_2026__Run3_2022__et__Events.json"):
                (records / name).write_text("{}")
            matched = sorted(p.name for p in records.glob("*__Run3_2022__et__*.json"))
            self.assertEqual(matched, ["01_01_2026__Run3_2022__et__Events.json"])

    def test_the_command_carries_the_analysis_environment(self):
        # Without this the workers inherit the controller interpreter, which is
        # how 1530 effective-event jobs once died on a missing numpy.
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            command = self.command(root)
            environment = DitauEffectiveEventSubmission.command_environment(command)
            self.assertEqual(environment["PATH"].split(":")[0], str(root / "envbin"))


class StandardAnalysisReadinessTests(unittest.TestCase):
    def readiness(self, root: Path, channels=("tt", "et", "mt")):
        config = root / "productions.json"
        config.write_text(json.dumps({"productions": {"test": {
            "channels": list(channels), "analysis_type": "cp", "eras": ["Run3_2022"],
        }}}))
        return DitauStandardAnalysisReadiness(
            production="test", era="Run3_2022",
            productions_config=str(config), workspace=str(root),
        )

    def test_requires_stitching_and_params(self):
        # The standard analysis reads them, so it must not run before they exist.
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            required = self.readiness(root).requires()
            self.assertEqual(sorted(required), ["params", "plan", "stitching"])

    def test_a_command_without_its_environment_is_refused(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            task = self.readiness(root, channels=("tt",))
            command = {"stage": "standard-analysis", "era": "Run3_2022", "channel": "tt",
                       "submits_jobs": True, "cwd": str(root),
                       "argv": ["python", "run.py", "--help"]}
            with patch.object(type(task), "plan", return_value={"input_fingerprint": "x"}), \
                 patch.object(type(task), "commands", return_value=[command]), \
                 patch("workflow_automation.tasks.shutil.which", return_value="/usr/bin/condor_q"), \
                 patch("workflow_automation.tasks.GridCredentialCheck") as credential:
                credential.return_value.complete.return_value = True
                with self.assertRaisesRegex(BootstrapError, "missing its environment"):
                    task.run()


if __name__ == "__main__":
    unittest.main()


class StandardAnalysisStatusTests(unittest.TestCase):
    """The channel must select the jobs, exactly as the tree does for the trees."""

    from workflow_automation.tasks import (
        DitauEffectiveEventStatus,
        DitauStandardAnalysisResubmission,
        DitauStandardAnalysisStatus,
    )

    def status(self, root: Path, channel="tt"):
        return self.DitauStandardAnalysisStatus(
            production="test", era="Run3_2022", channel=channel, workspace=str(root)
        )

    def test_the_record_pattern_selects_the_channel(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            self.assertEqual(
                self.status(root, "ee").record_pattern(), "*__Run3_2022__ee__Events.json"
            )

    def test_one_channel_does_not_match_another(self):
        # All five channels write into one records directory, so a loose pattern
        # would let ee's record vouch for mm's jobs.
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            records = root / ".workflow_automation/productions/test/submission-records"
            records.mkdir(parents=True)
            for ch in ("tt", "et", "mt", "ee", "mm"):
                (records / f"03_09_2026__Run3_2022__{ch}__Events.json").write_text("{}")
            matched = sorted(p.name for p in records.glob(self.status(root, "mm").record_pattern()))
            self.assertEqual(matched, ["03_09_2026__Run3_2022__mm__Events.json"])

    def test_the_trees_still_select_by_tree(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            probe = self.DitauEffectiveEventStatus(
                production="test", era="Run3_2022", tree="EventsNotSelected",
                workspace=str(root),
            )
            self.assertEqual(probe.record_pattern(), "*__Run3_2022__tt__EventsNotSelected.json")

    def test_the_two_families_use_separate_directories(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            trees = self.DitauEffectiveEventStatus(
                production="test", era="Run3_2022", tree="Events", workspace=str(root)
            ).records_dir()
            channels = self.status(root).records_dir()
            self.assertNotEqual(trees, channels)
            self.assertIn("effective-events", str(trees))

    def test_resubmission_selects_the_channel_command(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            task = self.DitauStandardAnalysisResubmission(
                production="test", era="Run3_2022", channel="ee", workspace=str(root)
            )
            plan = task.plan_path()
            plan.parent.mkdir(parents=True, exist_ok=True)
            plan.write_text(json.dumps({"commands": [
                {"stage": "standard-analysis", "era": "Run3_2022", "channel": c, "argv": [c]}
                for c in ("tt", "ee", "mm")
            ]}))
            self.assertEqual(task.plan_command()["channel"], "ee")


class ChangeReportTests(unittest.TestCase):
    """Item 3: which channels a HiggsDNA change reaches, and for which inputs."""

    def setup(self, root: Path, channel="mt"):
        from tests.test_dependencies import fake_checkout
        from workflow_automation import dependencies

        checkout = fake_checkout(root)
        (root / "repositories.json").write_text(
            json.dumps(
                {
                    "repositories": {
                        "HiggsDNA": {
                            "url": "https://example.invalid/HiggsDNA.git",
                            "revision": "x",
                            "commit": "a" * 40,
                            "directory": "HiggsDNA",
                        }
                    }
                }
            )
        )
        (root / "productions.json").write_text(
            json.dumps(
                {
                    "productions": {
                        "test": {
                            "analysis_type": "cp",
                            "eras": ["Run3_2022"],
                            "channels": [channel],
                            "output": "output/test",
                        }
                    }
                }
            )
        )
        analysis = checkout / f"scripts/ditau/config/ditau_analysis_{channel}.json"
        analysis.write_text(
            json.dumps(
                {
                    "corrections": ["Pileup", "Tau_EnergyScale"],
                    "corrections_data": ["Jet_EnergyCorrection"],
                    "metaconditions": "Era2022_ditau",
                }
            )
        )
        state = root / ".workflow_automation/productions/test"
        state.mkdir(parents=True)
        command = {
            "stage": "standard-analysis",
            "era": "Run3_2022",
            "channel": channel,
            "submits_jobs": True,
            "cwd": str(checkout),
            "environment_bin": str(root / "envbin"),
            "argv": [
                "python", "run.py", "--json-analysis", str(analysis), "--channels", channel,
                "--submission-manifest-dir", str(state / "submission-records"),
            ],
        }
        (state / "plan.json").write_text(
            json.dumps({"input_fingerprint": "fp", "commands": [command]})
        )
        task = DitauStandardAnalysisSubmission(
            production="test", era="Run3_2022", channel=channel, allow_submission=True,
            config=str(root / "repositories.json"), productions_config=str(root / "productions.json"),
            workspace=str(root),
        )
        return task, checkout, state, dependencies

    def record_submission(self, task, checkout, state, dependencies, with_snapshot=True):
        """A receipt as a submission would have left it."""
        sets = task.dependency_sets()
        receipt = {
            "plan_fingerprint": "fp",
            "submitted_at": "2026-09-04T09:12:30+00:00",
            "submission_record": str(state / "submission-records/x.json"),
        }
        if with_snapshot:
            task.write_snapshot(sets)
            receipt["dependency_snapshot"] = str(task.snapshot_path())
        (state / "standard-receipts").mkdir(exist_ok=True)
        (state / "standard-receipts/Run3_2022__mt.json").write_text(json.dumps(receipt))
        (state / "standard-intents").mkdir(exist_ok=True)
        (state / "standard-intents/Run3_2022__mt.json").write_text(
            json.dumps({"status": "completed", "started_at": "2026-09-04T09:12:30+00:00"})
        )
        return sets

    def test_an_unchanged_checkout_leaves_the_channel_current(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            task, checkout, state, dependencies = self.setup(Path(temporary_directory))
            with patch("workflow_automation.tasks.run_git", return_value="a" * 40):
                self.record_submission(task, checkout, state, dependencies)

                changes = task.changes()

            self.assertEqual(changes["state"], "current")
            self.assertIn("snapshot recorded at submission", changes["basis"])

    def test_a_simulation_only_change_does_not_reach_the_data(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            task, checkout, state, dependencies = self.setup(Path(temporary_directory))
            with patch("workflow_automation.tasks.run_git", return_value="a" * 40):
                self.record_submission(task, checkout, state, dependencies)
                edited = checkout / "higgs_dna/systematics/ditau/tau_systematics.py"
                edited.write_text(edited.read_text() + "# a fix to the tau energy scale\n")

                changes = task.changes()

            self.assertEqual(changes["state"], "changed")
            self.assertEqual(changes["data"], [])
            self.assertEqual(changes["mc"], ["higgs_dna/systematics/ditau/tau_systematics.py"])

    def test_a_channel_never_submitted_is_said_so(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            task, checkout, state, dependencies = self.setup(Path(temporary_directory))

            self.assertEqual(task.changes()["state"], "not submitted")

    def test_superseding_is_refused_when_nothing_the_channel_reads_changed(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            task, checkout, state, dependencies = self.setup(Path(temporary_directory))
            with patch("workflow_automation.tasks.run_git", return_value="a" * 40):
                self.record_submission(task, checkout, state, dependencies)
                # A change to code the ditau workflow never imports.
                (checkout / "higgs_dna/tools/diphoton_mva.py").write_text("# new\n")

                with self.assertRaisesRegex(BootstrapError, "no reason to submit it again"):
                    task.supersede_earlier()
            self.assertTrue((state / "standard-receipts/Run3_2022__mt.json").is_file())

    def test_superseding_moves_the_earlier_state_aside_and_says_why(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            task, checkout, state, dependencies = self.setup(Path(temporary_directory))
            with patch("workflow_automation.tasks.run_git", return_value="a" * 40):
                self.record_submission(task, checkout, state, dependencies)
                for relative in ("merge-receipts/Run3_2022__mt.json", "plots/Run3_2022/plot-receipts/mt.json"):
                    (state / relative).parent.mkdir(parents=True, exist_ok=True)
                    (state / relative).write_text("{}")
                edited = checkout / "higgs_dna/workflows/ditau.py"
                edited.write_text(edited.read_text() + "# a fix to the selection\n")

                archive = task.supersede_earlier()

            for relative in (
                "standard-receipts/Run3_2022__mt.json",
                "standard-intents/Run3_2022__mt.json",
                "merge-receipts/Run3_2022__mt.json",
                "plots/Run3_2022/plot-receipts/mt.json",
            ):
                self.assertFalse((state / relative).exists(), relative)
                self.assertTrue((archive / relative).is_file(), relative)
            why = json.loads((archive / "why.json").read_text())
            self.assertEqual(why["changes"]["data"], ["higgs_dna/workflows/ditau.py"])
            self.assertIn("merge-receipts/Run3_2022__mt.json", why["moved"])

    def test_asking_to_supersede_makes_the_task_run_again(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            task, checkout, state, dependencies = self.setup(Path(temporary_directory))
            superseding = DitauStandardAnalysisSubmission(
                production="test", era="Run3_2022", channel="mt", allow_submission=True,
                supersede=True, config=task.config, productions_config=task.productions_config,
                workspace=task.workspace,
            )
            self.assertFalse(superseding.complete())

    def test_a_submission_records_what_its_jobs_read(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            task, checkout, state, dependencies = self.setup(Path(temporary_directory))
            records = state / "submission-records"
            records.mkdir()

            def fake_run(argv, cwd=None, env=None):
                (records / "09_09_2026__Run3_2022__mt__Events.json").write_text('{"jobs": 1}')
                return "submitted"

            with patch("workflow_automation.tasks.run_git", return_value="b" * 40), patch.object(
                DitauStandardAnalysisReadiness, "complete", return_value=True
            ), patch("workflow_automation.tasks.run_program", side_effect=fake_run):
                task.run()

            receipt = json.loads((state / "standard-receipts/Run3_2022__mt.json").read_text())
            self.assertEqual(receipt["higgsdna_commit"], "b" * 40)
            snapshot = json.loads(Path(receipt["dependency_snapshot"]).read_text())
            self.assertEqual(snapshot["channel"], "mt")
            self.assertIn("higgs_dna/workflows/ditau.py", snapshot["snapshot"]["shared"])
            self.assertIn("higgs_dna/systematics/ditau/tau_systematics.py", snapshot["snapshot"]["mc"])
            self.assertNotIn("higgs_dna/systematics/ditau/tau_systematics.py", snapshot["snapshot"]["data"])
