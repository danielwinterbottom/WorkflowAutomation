import json
import re
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from workflow_automation.cli import BootstrapError, ProgramFailed, run_program
from workflow_automation.tasks import (
    DitauMergeParquet,
    DitauParquetToRoot,
    DitauStandardAnalysisStatus,
)


class PostProcessingTests(unittest.TestCase):
    """The steps between the analysis and anything that reads ROOT files."""

    def setup(self, root: Path):
        config = root / "productions.json"
        config.write_text(json.dumps({"productions": {"test": {
            "analysis_type": "cp", "channels": ["mm"], "eras": ["Run3_2022"],
            "output": "output/test",
        }}}))
        return config

    def merge(self, root: Path, allow=True, locally=False):
        return DitauMergeParquet(
            production="test", era="Run3_2022", channel="mm", allow_submission=allow,
            run_step_locally=locally,
            productions_config=str(self.setup(root)), workspace=str(root),
        )

    def convert(self, root: Path, allow=True, locally=False):
        return DitauParquetToRoot(
            production="test", era="Run3_2022", channel="mm", allow_submission=allow,
            run_step_locally=locally,
            productions_config=str(self.setup(root)), workspace=str(root),
        )

    def test_each_step_has_its_own_record_name(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            self.assertEqual(
                self.merge(root).record_pattern(), "*__Run3_2022__mm__merge.json"
            )
            self.assertEqual(
                self.convert(root).record_pattern(), "*__Run3_2022__mm__parquetToRoot.json"
            )

    def test_the_two_steps_do_not_share_state(self):
        # A shared directory would let one step's receipt satisfy the other.
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            self.assertNotEqual(self.merge(root).output().path, self.convert(root).output().path)
            self.assertNotEqual(self.merge(root).records_dir(), self.convert(root).records_dir())

    def test_neither_step_runs_without_opt_in(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            for task in (self.merge(root, allow=False), self.convert(root, allow=False)):
                with self.assertRaisesRegex(BootstrapError, "submission is disabled"):
                    task.run()

    def test_merging_refuses_a_partly_finished_analysis(self):
        # Merging partial output produces something that looks complete and is not.
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            task = self.merge(root)
            classified = {"totals": {"expected": 100, "completed": 97, "failed": 3, "pending": 0}}
            with patch.object(DitauStandardAnalysisStatus, "jobs_directory", return_value=root), \
                 patch.object(DitauStandardAnalysisStatus, "classify", return_value=classified):
                with self.assertRaisesRegex(BootstrapError, "not complete"):
                    task.run()

    def test_conversion_refuses_when_datasets_are_unmerged(self):
        # The merge receipt proves submission, not completion, so the merged
        # files themselves decide.
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            task = self.convert(root)
            produced = root / "HiggsDNA/output/test/Run3_2022/mm"
            (produced / "DY" / "nominal").mkdir(parents=True)
            (produced / "DY" / "nominal" / "merged.parquet").write_text("x")
            (produced / "TT" / "nominal").mkdir(parents=True)  # no merged.parquet
            with patch.object(DitauMergeParquet, "complete", return_value=True), \
                 patch.object(DitauParquetToRoot, "checkout", return_value=root / "HiggsDNA"):
                with self.assertRaisesRegex(BootstrapError, "no merged.parquet"):
                    task.run()

    def test_conversion_refuses_without_a_merge_receipt(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            task = self.convert(root)
            with patch.object(DitauMergeParquet, "complete", return_value=False):
                with self.assertRaisesRegex(BootstrapError, "no valid receipt"):
                    task.run()

    def test_a_local_run_does_not_ask_for_the_batch_system(self):
        """--use_condor is what makes run.py submit rather than process.

        The manifest directory goes with it: there is no manifest to write
        when nothing is submitted.
        """
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            batch = self.convert(root).command()
            local = self.convert(root, locally=True).command()
            self.assertIn("--use_condor", batch)
            self.assertIn("--submission-manifest-dir", batch)
            self.assertNotIn("--use_condor", local)
            self.assertNotIn("--submission-manifest-dir", local)
            # The work itself is unchanged; only how it is dispatched differs.
            self.assertEqual(local, batch[: batch.index("--use_condor")])

    def test_a_local_receipt_counts_as_complete(self):
        """complete() verifies a submission record, which a local run has not got.

        Without the ran_locally branch the step would be re-run forever, since
        it can never produce the record complete() looks for.
        """
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            task = self.convert(root, locally=True)
            output = Path(task.output().path)
            output.parent.mkdir(parents=True, exist_ok=True)
            output.write_text(json.dumps({"schema_version": 1, "ran_locally": True}))
            self.assertTrue(task.complete())

    def test_a_receipt_naming_a_missing_record_is_not_complete(self):
        # The ran_locally shortcut must not excuse a submitted run.
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            task = self.convert(root)
            output = Path(task.output().path)
            output.parent.mkdir(parents=True, exist_ok=True)
            output.write_text(json.dumps({
                "submission_record": str(root / "absent.json"),
                "submission_record_sha256": "0" * 64,
            }))
            self.assertFalse(task.complete())

    def test_the_conversion_passes_its_local_choice_to_the_merge_it_probes(self):
        # A probe built with different parameters describes a different run.
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            self.assertTrue(self.convert(root, locally=True).merge_step().run_step_locally)
            self.assertFalse(self.convert(root).merge_step().run_step_locally)

    def datasets(self, root: Path, names=("DY", "TT")) -> Path:
        produced = root / "HiggsDNA/output/test/Run3_2022/mm"
        for name in names:
            (produced / name / "nominal").mkdir(parents=True)
            (produced / name / "nominal" / "merged.parquet").write_text("x")
        return produced

    def test_a_local_conversion_short_of_one_ok_per_dataset_gets_no_receipt(self):
        """A conversion killed part-way leaves ROOT files that open and are short.

        The script prints a row-count verdict per dataset, so the transcript
        must carry one OK per dataset before the step is receipted.
        """
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            self.datasets(root)
            task = self.convert(root, locally=True)
            intent = task.intent_path()
            intent.parent.mkdir(parents=True)
            intent.write_text(json.dumps({"status": "started"}))
            with patch.object(DitauParquetToRoot, "checkout", return_value=root / "HiggsDNA"):
                with self.assertRaisesRegex(BootstrapError, "1 of 2 datasets OK and 0 FAILED"):
                    task.record_local_run(intent, "Check status: OK\n")
                self.assertFalse(task.output().exists())
                self.assertTrue(task.transcript_path().is_file())
                with self.assertRaisesRegex(BootstrapError, "2 of 2 datasets OK and 1 FAILED"):
                    task.record_local_run(
                        intent, "Check status: OK\nCheck status: FAILED\nCheck status: OK\n"
                    )
                task.record_local_run(intent, "Check status: OK\nCheck status: OK\n")
            self.assertTrue(task.complete())
            self.assertEqual(json.loads(intent.read_text())["status"], "completed")

    def test_a_failed_program_reports_how_it_ended_and_keeps_its_output(self):
        # stderr is often only warnings; the exit status and stdout say what happened.
        with self.assertRaises(ProgramFailed) as caught:
            run_program([sys.executable, "-c", "print('last words'); raise SystemExit(3)"])
        self.assertIn("exited with status 3", str(caught.exception))
        self.assertIn("last words", str(caught.exception))
        self.assertEqual(caught.exception.stdout, "last words")
        with self.assertRaisesRegex(ProgramFailed, "was killed by SIGKILL"):
            run_program([sys.executable, "-c", "import os, signal; os.kill(os.getpid(), signal.SIGKILL)"])

    def test_a_failed_program_output_is_filed_with_the_intent(self):
        # Without this the only account of a long local run dies with the process.
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            task = self.convert(root, locally=True)
            failure = ProgramFailed("python was killed by SIGTERM", stdout="got this far")
            with patch.object(DitauParquetToRoot, "check_precondition"), \
                 patch.object(DitauParquetToRoot, "checkout", return_value=root), \
                 patch("workflow_automation.tasks.run_program", side_effect=failure):
                with self.assertRaisesRegex(BootstrapError, "SIGTERM"):
                    task.run()
            intent = json.loads(task.intent_path().read_text())
            self.assertEqual(intent["status"], "failed")
            self.assertEqual(Path(intent["command_output"]).read_text(), "got this far\n")

    def test_a_status_probe_is_not_declared_as_a_requirement(self):
        """Luigi refuses to run a task whose dependency is unfulfilled.

        The status tasks never report themselves complete, by design, so
        declaring one as a requirement makes the depending task unrunnable at
        exactly the moment it is needed. They are consulted directly instead.
        """
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            for task in (self.merge(root), self.convert(root)):
                required = task.requires()
                flat = required if isinstance(required, (list, tuple)) else [required]
                flat = [item for item in flat if item is not None]
                self.assertFalse(
                    any(isinstance(item, DitauStandardAnalysisStatus) for item in flat),
                    f"{type(task).__name__} must not require a status task",
                )

    def test_the_command_names_the_channel_and_the_record_directory(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            argv = self.merge(root).command()
            self.assertIn("merge_parquet.py", argv[1])
            self.assertIn("--use_condor", argv)
            self.assertEqual(argv[argv.index("--channels") + 1], "mm")
            self.assertIn("merge-records", argv[argv.index("--submission-manifest-dir") + 1])


if __name__ == "__main__":
    unittest.main()


class WorkflowOutputTests(unittest.TestCase):
    """Products are named for the workflow that made them, not where they landed."""

    def test_workflows_over_one_production_sit_side_by_side(self):
        from workflow_automation.tasks import workflow_output
        plots = workflow_output("cp_2022_test", "control-plots")
        cards = workflow_output("cp_2022_test", "datacards")
        self.assertEqual(plots.parent, cards.parent)
        self.assertEqual(plots.parent.name, "cp_2022_test")
        self.assertEqual(plots.name, "control-plots")

    def test_productions_do_not_share_a_directory(self):
        from workflow_automation.tasks import workflow_output
        self.assertNotEqual(
            workflow_output("cp_2022_test", "control-plots"),
            workflow_output("cp_2023_test", "control-plots"),
        )

    def test_a_production_may_place_its_output_elsewhere(self):
        # Products can be large; a production should be able to put them on
        # whichever filesystem has room without moving the workflow.
        from workflow_automation.tasks import workflow_output
        self.assertTrue(
            str(workflow_output("test", "control-plots", "/vols/elsewhere")).startswith(
                "/vols/elsewhere"
            )
        )

    def test_the_plan_uses_the_named_workflow_directory(self):
        from workflow_automation.tasks import TidalControlPlotPlan
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            config = root / "productions.json"
            config.write_text(json.dumps({"productions": {"test": {
                "analysis_type": "cp", "output": "output/test", "eras": ["Run3_2022"],
            }}}))
            plan = TidalControlPlotPlan(
                production="test", era="Run3_2022", channel="mm",
                productions_config=str(config), workspace=str(root),
            )
            out = plan.plot_output()
            # era, scheme and channel are appended by makeDatacards itself
            self.assertEqual(out.parts[-2:], ("test", "control-plots"))


class PlotPlanFingerprintTests(unittest.TestCase):
    def plan(self, root: Path, output_root=None, fraction=None):
        from workflow_automation.tasks import TidalControlPlotPlan
        config = root / "productions.json"
        production = {"analysis_type": "cp", "output": "output/test", "eras": ["Run3_2022"]}
        if output_root:
            production["output_root"] = output_root
        if fraction is not None:
            production["input_fraction"] = fraction
        config.write_text(json.dumps({"productions": {"test": production}}))
        return TidalControlPlotPlan(
            production="test", era="Run3_2022", channel="mm",
            productions_config=str(config), workspace=str(root),
        )

    def test_the_plot_plan_builds_the_tidal_environment_it_renders_with(self):
        from workflow_automation.tasks import RepositoryEnvironment
        with tempfile.TemporaryDirectory() as temporary_directory:
            requirement = self.plan(Path(temporary_directory)).requires()
        self.assertIsInstance(requirement, RepositoryEnvironment)
        self.assertEqual(requirement.repository, "TIDAL")

    def test_moving_the_output_rebuilds_the_configuration(self):
        # Otherwise the configuration keeps naming somewhere the products are not.
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            template = root / "TIDAL/Draw/scripts/config_plot_LateRun3.yaml"
            template.parent.mkdir(parents=True)
            template.write_text("control: {}\n")
            with patch.object(type(self.plan(root)), "template_path", return_value=template):
                here = self.plan(root).current_fingerprint()
                elsewhere = self.plan(root, "/vols/elsewhere").current_fingerprint()
            self.assertNotEqual(here, elsewhere)


class ReducedProductionPlotTests(unittest.TestCase):
    """Plots over a production that processed a share of its inputs."""

    SELECTION = {
        "requested": 0.1,
        "achieved": 0.12,
        "achieved_data": 0.1,
        "achieved_mc": 0.15,
        "selected_files": 12,
        "available_files": 100,
        "datasets": {
            "Muon_C": {"kind": "data", "selected": 5, "available": 50, "achieved": 0.1},
            "DY": {"kind": "mc", "selected": 4, "available": 40, "achieved": 0.1},
            "ZZ": {"kind": "mc", "selected": 1, "available": 2, "achieved": 0.5},
            "Signal": {"kind": "mc", "selected": 1, "available": 1, "achieved": 1.0},
        },
    }

    def setup(self, root: Path, fraction=0.1, with_plan=True):
        task = PlotPlanFingerprintTests().plan(root, fraction=fraction)
        params = root / "HiggsDNA/scripts/ditau/config/Run3_2022/params.yaml"
        params.parent.mkdir(parents=True)
        params.write_text(
            "DY:\n  eff: 1000\n  xs: 2.0\nZZ:\n  eff: 100\n  xs: 1.0\n"
            "Signal:\n  eff: 10\n  xs: 3.0\nUntouched:\n  eff: 7\n  xs: 1.0\nlumi: 8000\n"
        )
        if with_plan:
            plan = root / ".workflow_automation/productions/test/plan.json"
            plan.parent.mkdir(parents=True, exist_ok=True)
            plan.write_text(
                json.dumps(
                    {
                        "input_fraction": fraction,
                        "commands": [
                            {
                                "era": "Run3_2022",
                                "channel": "mm",
                                "file_selection": self.SELECTION,
                            }
                        ],
                    }
                )
            )
        return task

    def test_a_whole_production_reads_the_checkout_parameters(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            task = self.setup(root, fraction=None)

            self.assertEqual(task.parameter_path(), root / "HiggsDNA/scripts/ditau/config")
            self.assertIsNone(task.parameter_adjustment())

    def test_the_simulation_is_scaled_to_the_share_the_data_got(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            task = self.setup(root)

            self.assertEqual(task.parameter_path(), task.state_dir() / "parameters__mm")
            self.assertEqual(
                task.parameter_scales(), {"DY": 1.0, "ZZ": 5.0, "Signal": 10.0}
            )
            adjustment = task.parameter_adjustment()
            self.assertEqual(adjustment["files"], ["params.yaml"])
            self.assertEqual(
                adjustment["target"], str(task.state_dir() / "parameters__mm/Run3_2022")
            )

    def test_the_plots_wait_for_the_production_plan(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            task = self.setup(root, with_plan=False)

            with self.assertRaises(BootstrapError):
                task.parameter_path()
            self.assertFalse(task.complete())

    def test_new_parameters_rebuild_the_configuration(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            task = self.setup(root)
            template = root / "TIDAL/Draw/scripts/config_plot_LateRun3.yaml"
            template.parent.mkdir(parents=True)
            template.write_text("control: {}\n")
            with patch.object(type(task), "template_path", return_value=template):
                before = task.current_fingerprint()
                params = root / "HiggsDNA/scripts/ditau/config/Run3_2022/params.yaml"
                params.write_text(params.read_text().replace("eff: 1000", "eff: 2000"))
                self.assertNotEqual(task.current_fingerprint(), before)

    def test_the_adjusted_parameters_are_written_by_the_configuration_script(self):
        from workflow_automation.tasks import _CONTROL_PLOT_CONFIG_SCRIPT, DEFAULT_WORKSPACE
        python = Path(DEFAULT_WORKSPACE) / ".environments/TIDAL/bin/python"
        if not python.is_file():
            self.skipTest("the TIDAL environment, which has PyYAML, is not available")
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            task = self.setup(root)
            template = root / "TIDAL/Draw/scripts/config_plot_LateRun3.yaml"
            template.parent.mkdir(parents=True)
            template.write_text(
                "control:\n  variable_definitions: {m_vis: m_vis(10,0,100)}\n"
                "  mm:\n  - {method: '5', category: [inclusive], plotting_variable: [m_vis]}\n"
            )
            target = task.state_dir() / "config__mm.yaml"
            target.parent.mkdir(parents=True)
            parameters = {
                "template": str(template),
                "scheme": "control",
                "channel": "mm",
                "era": "Run3_2022",
                "input_folder": "in",
                "output_path": "out",
                "parameter_path": str(task.parameter_path()),
                "parameter_adjustment": task.parameter_adjustment(),
                "target": str(target),
                "fingerprint": "f",
            }
            run_program([str(python), "-c", _CONTROL_PLOT_CONFIG_SCRIPT, json.dumps(parameters)])

            written = (task.parameter_path() / "Run3_2022/params.yaml").read_text()
            self.assertIn("workflow-automation-adjusted", written)
            effs = re.findall(r"^(\w+):\n  eff: ([\d.]+)", written, flags=re.M)
            self.assertEqual(
                dict(effs), {"DY": "1000.0", "Signal": "100.0", "Untouched": "7", "ZZ": "500.0"}
            )
            self.assertIn("parameter_path: " + str(task.parameter_path()), target.read_text())
            # The checkout's own parameters are untouched.
            self.assertIn("eff: 10\n", (root / "HiggsDNA/scripts/ditau/config/Run3_2022/params.yaml").read_text())


class CombinedPlotsTests(unittest.TestCase):
    """The combination waits until every era has the same finished set of datacards."""

    NAMES = ("datacard_m_vis_inclusive_mm_{era}.root", "datacard_pt_1_inclusive_mm_{era}.root")

    def setup(self, root: Path, eras=("Run3_2022", "Run3_2022EE")):
        from workflow_automation.tasks import TidalCombinedPlots
        (root / "repositories.json").write_text(
            json.dumps({"repositories": {"TIDAL": {"url": "u", "revision": "r", "commit": "c" * 40, "directory": "TIDAL"},
                                          "HiggsDNA": {"url": "u", "revision": "r", "commit": "c" * 40, "directory": "HiggsDNA"}}})
        )
        (root / "productions.json").write_text(
            json.dumps({"productions": {"test": {
                "analysis_type": "cp", "output": "output/test", "eras": list(eras), "channels": ["mm"],
                # keep the plots inside the temporary directory, not the repository's output
                "output_root": str(root / "out"),
            }}})
        )
        task = TidalCombinedPlots(
            production="test", channel="mm", config=str(root / "repositories.json"),
            productions_config=str(root / "productions.json"), workspace=str(root),
        )
        for era in eras:
            directory = task.plot_output() / era / "control" / "mm"
            directory.mkdir(parents=True, exist_ok=True)
            for name in self.NAMES:
                (directory / name.format(era=era)).write_text(f"{era} {name}")
        plan = task.plan_for(eras[0]).output().path
        Path(plan).parent.mkdir(parents=True, exist_ok=True)
        Path(plan).write_text("eras:\n- Run3_2022\nchannels:\n- mm\n")
        return task

    def test_the_combination_builds_the_tidal_environment_too(self):
        from workflow_automation.tasks import RepositoryEnvironment
        with tempfile.TemporaryDirectory() as temporary_directory:
            task = self.setup(Path(temporary_directory))
            self.assertIsInstance(task.requires(), RepositoryEnvironment)
            self.assertEqual(task.requires().repository, "TIDAL")

    def test_datacards_are_matched_across_eras_by_their_era_free_name(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            task = self.setup(Path(temporary_directory))
            self.assertEqual(
                sorted(task.datacards("Run3_2022EE")),
                ["datacard_m_vis_inclusive_mm.root", "datacard_pt_1_inclusive_mm.root"],
            )
            task.check_precondition()

    def test_an_era_still_missing_a_datacard_is_refused(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            task = self.setup(Path(temporary_directory))
            (task.plot_output() / "Run3_2022EE/control/mm/datacard_pt_1_inclusive_mm_Run3_2022EE.root").unlink()
            with self.assertRaisesRegex(BootstrapError, "different set of datacards"):
                task.check_precondition()

    def test_a_single_era_production_has_nothing_to_combine(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            task = self.setup(Path(temporary_directory), eras=("Run3_2022",))
            with self.assertRaisesRegex(BootstrapError, "nothing to combine"):
                task.check_precondition()

    def test_the_combination_is_recorded_and_stale_once_an_input_changes(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            task = self.setup(root)
            combined_dir = task.plot_output() / "combined_2022" / "mm"

            def fake_run(argv, cwd=None, env=None):
                if "-c" in argv:  # the configuration script
                    Path(json.loads(argv[-1])["target"]).write_text("eras: [Run3_2022, Run3_2022EE]\n")
                    return ""
                combined_dir.mkdir(parents=True, exist_ok=True)
                outputs = []
                for name in self.NAMES:
                    path = combined_dir / name.format(era="full22")
                    path.write_text("sum")
                    outputs.append({"output": str(path), "inputs": []})
                Path(argv[argv.index("--record") + 1]).write_text(json.dumps({"combined": outputs}))
                return ""

            with patch("workflow_automation.tasks.run_program", side_effect=fake_run), patch(
                "workflow_automation.tasks.run_git", return_value="t" * 40
            ):
                task.run()
                self.assertTrue(task.complete())
                receipt = json.loads(Path(task.output().path).read_text())
                self.assertEqual(len(receipt["outputs"]), 2)
                self.assertEqual(receipt["eras"], ["Run3_2022", "Run3_2022EE"])
                # A regenerated era datacard makes the combination stale.
                (task.plot_output() / "Run3_2022/control/mm/datacard_m_vis_inclusive_mm_Run3_2022.root").write_text("new")
                self.assertFalse(task.complete())
            # So does a new TIDAL commit.
            with patch("workflow_automation.tasks.run_git", return_value="u" * 40):
                (task.plot_output() / "Run3_2022/control/mm/datacard_m_vis_inclusive_mm_Run3_2022.root").write_text("Run3_2022 datacard_m_vis_inclusive_mm_{era}.root")
                self.assertFalse(task.complete())

    def test_a_record_naming_fewer_files_than_datacards_is_refused(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            task = self.setup(root)

            def fake_run(argv, cwd=None, env=None):
                if "-c" in argv:
                    Path(json.loads(argv[-1])["target"]).write_text("x: 1\n")
                    return ""
                Path(argv[argv.index("--record") + 1]).write_text(json.dumps({"combined": []}))
                return ""

            with patch("workflow_automation.tasks.run_program", side_effect=fake_run):
                with self.assertRaisesRegex(BootstrapError, "0 combined file"):
                    task.run()
