import json
import subprocess
import tempfile
import unittest
from pathlib import Path

from workflow_automation import dependencies
from workflow_automation.cli import BootstrapError


def fake_checkout(root: Path) -> Path:
    """A HiggsDNA-shaped checkout with two registered corrections and payloads."""
    checkout = root / "HiggsDNA"
    package = checkout / "higgs_dna/systematics/ditau"
    package.mkdir(parents=True)
    (package / "__init__.py").write_text(
        "from higgs_dna.systematics.ditau.tau_systematics import Tau_EnergyScale\n"
        "from higgs_dna.systematics.ditau.event_weight_systematics import Pileup, Muon_ID\n"
        "from functools import partial\n"
        "object_corrections = {\n"
        "    'Tau_EnergyScale': partial(Tau_EnergyScale, is_correction=True),\n"
        "}\n"
        "weight_corrections = {\n"
        "    'Pileup': partial(Pileup, is_correction=True),\n"
        "    'Muon_ID': Muon_ID,\n"
        "}\n"
    )
    (package / "tau_systematics.py").write_text(
        "import os\n"
        "def Tau_EnergyScale(events, year, is_correction=True):\n"
        "    folder = {'Run3_2022': '2022_Summer22', 'Run3_2022EE': '2022_Summer22EE'}[year]\n"
        "    path = os.path.join(os.path.dirname(__file__), f'JSONs/TauID/{folder}/tau.json.gz')\n"
        "    return events\n"
    )
    (package / "event_weight_systematics.py").write_text(
        "import os\n"
        "reco_tables = {'Run3_2022': '2022_Summer22'}\n"
        "def Pileup(events, year, is_correction=True):\n"
        "    path = os.path.join(os.path.dirname(__file__), f'JSONs/pileup/{year}/puWeights.json.gz')\n"
        "    return events\n"
        "def Muon_ID(events, year, is_correction=True):\n"
        "    path = os.path.join(os.path.dirname(__file__), 'JSONs/Muon/' + reco_tables[year] + '/muon_Z.json.gz')\n"
        "    return events\n"
    )
    for relative in (
        "JSONs/TauID/2022_Summer22/tau.json.gz",
        "JSONs/TauID/2022_Summer22EE/tau.json.gz",
        "JSONs/pileup/Run3_2022/puWeights.json.gz",
        "JSONs/pileup/Run3_2022EE/puWeights.json.gz",
        "JSONs/JME/2022_Summer22/jet_jerc.json.gz",
        "JSONs/JME/2025_Winter25/jet_jerc.json.gz",
    ):
        path = package / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(relative + "\n")
    (package / "jet_systematics_json.py").write_text("jerc = {}\n")
    for relative in (
        "higgs_dna/selections/lumi_selections.py",
        "higgs_dna/selections/photon_selections.py",
        "higgs_dna/utils/misc_utils.py",
        "higgs_dna/tools/diphoton_mva.py",
        "higgs_dna/metaconditions/Era2022_ditau.json",
        "higgs_dna/metaconditions/Era2024_ditau.json",
        "higgs_dna/metaconditions/CAF/certification/Collisions22/Golden.json",
        "higgs_dna/metaconditions/CAF/certification/Collisions24/Golden.json",
        "higgs_dna/submission/condor_job_helper.py",
        "scripts/ditau/processing/run.py",
        "scripts/ditau/processing/run_analysis.py",
        "scripts/ditau/config/ditau_analysis_mt.json",
        "scripts/ditau/config/Run3_2022/Stitching.yaml",
        "higgs_dna/systematics/ditau/ROOT/IP/Run3_2022/ip.root",
        "higgs_dna/systematics/ditau/ROOT/IP/Run3_2023/ip.root",
        "scripts/ditau/config/SignalClassifier/EarlyRun3/model_mt/model_EVEN.json",
        "scripts/ditau/config/SignalClassifier/EarlyRun3/model_tt/model_EVEN.json",
    ):
        path = checkout / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(relative + "\n")
    (checkout / "higgs_dna/workflows").mkdir(parents=True, exist_ok=True)
    (checkout / "higgs_dna/workflows/ditau.py").write_text(
        "from higgs_dna.selections.lumi_selections import select_lumis\n"
        "from higgs_dna.tools.ditau.recoil_corrector import apply\n"
        "from higgs_dna.systematics.ditau import object_corrections\n"
        "import numpy\n"
    )
    (checkout / "higgs_dna/tools/ditau").mkdir(parents=True, exist_ok=True)
    (checkout / "higgs_dna/tools/ditau/recoil_corrector.py").write_text(
        "import os\n"
        "from higgs_dna.utils.misc_utils import identify_dataset\n"
        "def apply(events, year, channel):\n"
        "    path = os.path.join(os.path.dirname(__file__), f'../../systematics/ditau/ROOT/IP/{year}/ip.root')\n"
        "    model = f'scripts/ditau/config/SignalClassifier/EarlyRun3/model_{channel}/model_EVEN.json'\n"
    )
    return checkout


ANALYSIS = {"corrections": ["Pileup", "Muon_ID", "Tau_EnergyScale"], "corrections_data": ["Jet_EnergyCorrection"]}


class RegistryTests(unittest.TestCase):
    def test_reads_the_registries_without_importing_them(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            checkout = fake_checkout(Path(temporary_directory))

            functions = dependencies.registered_functions(checkout)

            self.assertEqual(
                functions,
                {
                    "Tau_EnergyScale": ("higgs_dna/systematics/ditau/tau_systematics.py", "Tau_EnergyScale"),
                    "Pileup": ("higgs_dna/systematics/ditau/event_weight_systematics.py", "Pileup"),
                    "Muon_ID": ("higgs_dna/systematics/ditau/event_weight_systematics.py", "Muon_ID"),
                },
            )

    def test_a_function_names_its_payloads_with_wildcards_for_what_it_fills_in(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            checkout = fake_checkout(Path(temporary_directory))

            patterns = dependencies.payload_patterns(
                checkout, "higgs_dna/systematics/ditau/tau_systematics.py", "Tau_EnergyScale"
            )

            self.assertEqual(patterns, ["higgs_dna/systematics/ditau/JSONs/TauID/*/tau.json.gz"])

    def test_module_level_file_tables_count_for_functions_naming_no_payload(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            checkout = fake_checkout(Path(temporary_directory))

            paths, mapped = dependencies.correction_paths(checkout, "Muon_ID")

            self.assertTrue(mapped)
            self.assertIn("higgs_dna/systematics/ditau/JSONs/Muon/", paths)

    def test_an_unknown_correction_is_reported_not_ignored(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            checkout = fake_checkout(Path(temporary_directory))

            self.assertEqual(dependencies.correction_paths(checkout, "Nonsense"), ([], False))
            sets = dependencies.dependency_sets(
                checkout, "Run3_2022", "mt", {"corrections": ["Nonsense"], "corrections_data": []}
            )
            self.assertEqual(sets["unmapped"], ["Nonsense"])
            # Treated as shared: the whole package is then watched.
            self.assertIn("higgs_dna/systematics/ditau/tau_systematics.py", sets["shared"])


class EraRuleTests(unittest.TestCase):
    def test_period_names(self):
        cases = (
            ("2022_Summer22", "Run3_2022", True),
            ("2022_Summer22", "Run3_2022EE", False),
            ("2022_Summer22EE", "Run3_2022EE", True),
            ("2022_Summer22EE", "Run3_2022", False),
            ("tau_DeepTau2018v2p5_2022_preEE.json.gz", "Run3_2022", True),
            ("tau_DeepTau2018v2p5_2022_preEE.json.gz", "Run3_2022EE", False),
            ("2023_Summer23BPix", "Run3_2023BPix", True),
            ("2023_Summer23", "Run3_2023BPix", False),
            ("postEE", "Run3_2022", False),
            ("postEE", "Run3_2022EE", True),
            ("Run3_2022", "Run3_2022EE", False),
        )
        for component, era, expected in cases:
            with self.subTest(component=component, era=era):
                self.assertEqual(dependencies.component_belongs_to_era(component, era), expected)

    def test_names_spanning_a_year_belong_to_both_its_periods(self):
        for era in ("Run3_2022", "Run3_2022EE", "Run3_2023BPix"):
            self.assertTrue(
                dependencies.component_belongs_to_era("IP_Correction_Run3_2022-2023_muon.json.gz", era)
            )
        self.assertFalse(
            dependencies.component_belongs_to_era("IP_Correction_Run3_2022-2023_muon.json.gz", "Run3_2024")
        )

    def test_names_without_a_year_belong_to_every_era(self):
        for component in ("PNet_CP", "Run3", "muon_Z.json.gz", "electron_systematics.py"):
            self.assertTrue(dependencies.component_belongs_to_era(component, "Run3_2022"))

    def test_other_years_are_excluded(self):
        self.assertFalse(dependencies.component_belongs_to_era("Collisions25", "Run3_2022"))
        self.assertTrue(dependencies.component_belongs_to_era("Collisions22", "Run3_2022EE"))
        self.assertFalse(dependencies.component_belongs_to_era("Era2024_ditau.json", "Run3_2022"))

    def test_an_era_without_a_year_is_refused(self):
        with self.assertRaises(BootstrapError):
            dependencies.era_year_and_variant("Run3")


class ImportClosureTests(unittest.TestCase):
    def test_follows_the_workflow_imports_but_not_into_the_systematics_modules(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            checkout = fake_checkout(Path(temporary_directory))

            modules = dependencies.imported_modules(
                checkout, dependencies.WORKFLOW, dependencies.SYSTEMATICS
            )

            self.assertEqual(
                modules,
                [
                    "higgs_dna/selections/lumi_selections.py",
                    "higgs_dna/systematics/ditau/__init__.py",
                    "higgs_dna/tools/ditau/recoil_corrector.py",
                    "higgs_dna/utils/misc_utils.py",
                    "higgs_dna/workflows/ditau.py",
                ],
            )

    def test_shared_code_brings_the_payloads_it_opens(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            checkout = fake_checkout(Path(temporary_directory))

            payloads = dependencies.module_payloads(checkout, "higgs_dna/tools/ditau/recoil_corrector.py")

            self.assertEqual(
                payloads,
                [
                    "higgs_dna/systematics/ditau/ROOT/IP/*/ip.root",
                    "scripts/ditau/config/SignalClassifier/EarlyRun3/model_*/model_EVEN.json",
                ],
            )


class DependencySetTests(unittest.TestCase):
    def test_sets_are_split_by_kind_and_narrowed_to_the_era(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            checkout = fake_checkout(Path(temporary_directory))

            sets = dependencies.dependency_sets(
                checkout, "Run3_2022", "mt", {**ANALYSIS, "metaconditions": "Era2022_ditau"}
            )

            self.assertEqual(sets["unmapped"], [])
            self.assertIn("higgs_dna/workflows/ditau.py", sets["shared"])
            self.assertIn("higgs_dna/selections/lumi_selections.py", sets["shared"])
            self.assertNotIn("higgs_dna/selections/photon_selections.py", sets["shared"])
            self.assertNotIn("higgs_dna/tools/diphoton_mva.py", sets["shared"])
            self.assertIn("higgs_dna/systematics/ditau/ROOT/IP/Run3_2022/ip.root", sets["shared"])
            self.assertNotIn("higgs_dna/systematics/ditau/ROOT/IP/Run3_2023/ip.root", sets["shared"])
            self.assertIn(
                "scripts/ditau/config/SignalClassifier/EarlyRun3/model_mt/model_EVEN.json", sets["shared"]
            )
            self.assertNotIn(
                "scripts/ditau/config/SignalClassifier/EarlyRun3/model_tt/model_EVEN.json", sets["shared"]
            )
            self.assertIn("scripts/ditau/config/ditau_analysis_mt.json", sets["shared"])
            self.assertIn("scripts/ditau/config/Run3_2022/Stitching.yaml", sets["shared"])
            self.assertIn("higgs_dna/metaconditions/Era2022_ditau.json", sets["shared"])
            self.assertNotIn("higgs_dna/metaconditions/Era2024_ditau.json", sets["shared"])
            self.assertIn("higgs_dna/metaconditions/CAF/certification/Collisions22/Golden.json", sets["shared"])
            self.assertNotIn("higgs_dna/metaconditions/CAF/certification/Collisions24/Golden.json", sets["shared"])
            self.assertEqual(
                sets["data"],
                [
                    "higgs_dna/systematics/ditau/JSONs/JME/2022_Summer22/jet_jerc.json.gz",
                    "higgs_dna/systematics/ditau/jet_systematics_json.py",
                ],
            )
            self.assertIn("higgs_dna/systematics/ditau/JSONs/TauID/2022_Summer22/tau.json.gz", sets["mc"])
            self.assertNotIn("higgs_dna/systematics/ditau/JSONs/TauID/2022_Summer22EE/tau.json.gz", sets["mc"])
            self.assertIn("higgs_dna/systematics/ditau/JSONs/pileup/Run3_2022/puWeights.json.gz", sets["mc"])
            self.assertIn("higgs_dna/systematics/ditau/tau_systematics.py", sets["mc"])
            # Simulation-only payloads never appear on the data side.
            self.assertFalse(any("TauID" in item for item in sets["data"]))

    def test_a_payload_the_code_names_but_the_checkout_lacks_is_still_listed(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            checkout = fake_checkout(Path(temporary_directory))
            (checkout / "higgs_dna/systematics/ditau/JSONs/TauID/2022_Summer22/tau.json.gz").unlink()

            sets = dependencies.dependency_sets(checkout, "Run3_2022", "mt", ANALYSIS)

            self.assertNotIn("higgs_dna/systematics/ditau/JSONs/TauID/2022_Summer22/tau.json.gz", sets["mc"])
            snapshot = dependencies.snapshot(checkout, sets)
            self.assertTrue(all(value is not None for value in snapshot["mc"].values()))


class SnapshotTests(unittest.TestCase):
    def git(self, checkout, *args, date=None):
        environment = {
            "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@x", "GIT_COMMITTER_NAME": "t",
            "GIT_COMMITTER_EMAIL": "t@x", "PATH": "/usr/bin:/bin", "HOME": str(checkout),
        }
        if date:
            environment["GIT_COMMITTER_DATE"] = date
            environment["GIT_AUTHOR_DATE"] = date
        subprocess.run(["git", *args], cwd=checkout, check=True, capture_output=True, env=environment)

    def test_a_snapshot_from_disk_matches_one_read_from_the_commit(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            checkout = fake_checkout(Path(temporary_directory))
            self.git(checkout, "init", "-q")
            self.git(checkout, "add", ".")
            self.git(checkout, "commit", "-q", "-m", "first")
            sets = dependencies.dependency_sets(checkout, "Run3_2022", "mt", ANALYSIS)

            on_disk = dependencies.snapshot(checkout, sets)
            at_commit = dependencies.snapshot_at_commit(checkout, "HEAD", sets)

            self.assertEqual(on_disk, at_commit)
            self.assertEqual(dependencies.compare(at_commit, on_disk), {"shared": [], "data": [], "mc": []})

    def test_a_change_is_attributed_to_the_kind_that_reads_it(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            checkout = fake_checkout(Path(temporary_directory))
            self.git(checkout, "init", "-q")
            self.git(checkout, "add", ".")
            self.git(checkout, "commit", "-q", "-m", "first")
            sets = dependencies.dependency_sets(checkout, "Run3_2022", "mt", ANALYSIS)
            before = dependencies.snapshot_at_commit(checkout, "HEAD", sets)
            (checkout / "higgs_dna/systematics/ditau/tau_systematics.py").write_text("# edited\n")
            (checkout / "higgs_dna/systematics/ditau/JSONs/JME/2025_Winter25/jet_jerc.json.gz").write_text("x")

            differences = dependencies.compare(before, dependencies.snapshot(checkout, sets))
            affected = dependencies.affected_kinds(differences)

            self.assertEqual(differences["mc"], ["higgs_dna/systematics/ditau/tau_systematics.py"])
            self.assertEqual(differences["shared"], [])
            self.assertEqual(affected["data"], [])
            self.assertEqual(affected["mc"], ["higgs_dna/systematics/ditau/tau_systematics.py"])

    def test_a_shared_change_reaches_both_kinds(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            checkout = fake_checkout(Path(temporary_directory))
            sets = dependencies.dependency_sets(checkout, "Run3_2022", "mt", ANALYSIS)
            before = dependencies.snapshot(checkout, sets)
            (checkout / "higgs_dna/workflows/ditau.py").write_text("# edited\n")

            affected = dependencies.affected_kinds(
                dependencies.compare(before, dependencies.snapshot(checkout, sets))
            )

            self.assertEqual(affected, {"data": ["higgs_dna/workflows/ditau.py"], "mc": ["higgs_dna/workflows/ditau.py"]})

    def test_the_commit_current_at_a_time_is_found(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            checkout = fake_checkout(Path(temporary_directory))
            self.git(checkout, "init", "-q")
            self.git(checkout, "add", ".")
            self.git(checkout, "commit", "-q", "-m", "first", date="2026-09-01T10:00:00+00:00")
            first = subprocess.run(["git", "rev-parse", "HEAD"], cwd=checkout, capture_output=True, text=True).stdout.strip()

            self.assertEqual(dependencies.commit_before(checkout, "2026-09-02T00:00:00+00:00"), first)
            with self.assertRaises(BootstrapError):
                dependencies.commit_before(checkout, "2020-01-01T00:00:00+00:00")


if __name__ == "__main__":
    unittest.main()
