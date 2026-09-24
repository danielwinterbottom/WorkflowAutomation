# Ditau production automation

This page records the developing `law` graph for the HiggsDNA ditau production. The initial test
scope is deliberately limited to CP samples and `Run3_2022`. Sample discovery can access dCache,
but no task currently executes an analysis command or submits jobs.

## Initial production configuration

`config/productions.json` defines:

- Production: `cp_2022_test`
- Analysis type: CP
- Input snapshot: `2026-08-25`
- Era: `Run3_2022`
- Channels for analysis, ROOT conversion, and merging: `tt`, `et`, `mt`
- Output: `output/cp_2022_test`

Additional eras will be appended to the `eras` list only after the 2022 workflow is validated.

`input_snapshot` labels the intended remote dCache file-list snapshot. Change it when files are
added, removed, replaced, or renamed inside an otherwise unchanged remote directory. Changes to
configured sample names, paths, or discovery code are detected automatically; remote contents are
not visible without another dCache query. Changing this label invalidates sample discovery and all
downstream products.

## Processing a share of the inputs

For a quick look at control plots a production can process a share of every dataset's files by
setting `input_fraction` on it, for example `"input_fraction": 0.1`. Give such a run its own
production name and `output`, so it never mixes with a whole production. The share is applied
by the plan, per channel and era, to the standard-analysis manifests only: each dataset keeps an
evenly spread subset of its sorted files, never fewer than one, written next to the generated
analysis configurations. The discovered manifests are left exactly as discovery wrote them, and
the plan records the share each dataset actually got, since rounding to whole files makes small
datasets over-represented.

Data and simulation are cut by the same share, and the effective-event counts, stitching and
parameter files in the checkout stay those of the full samples. A simulated sample processed at
share s therefore stands at s times its full-luminosity yield, and the data at its own share d, so
the plot plan writes a per-channel copy of the era's parameter files under the plots' state,
with each simulated sample's effective events scaled by s/d, and points the configuration there.
Files are taken as equal in size, so this is exact for the simulation and the plots are
normalised to the data's share; it also corrects datasets with too few files for the share,
which would otherwise stand out by up to 1/share. The plotting stage then plots everything that
was processed; the luminosity written on the plots is that of the full era. Stitching weights,
applied when the events are processed, are not corrected, so the jet-binned Drell-Yan and W
samples can be off by the few percent by which their shares differ. The effective-event trees
never see the share: their counts are a property of the full samples and are kept in the
repository.

## Which channels a HiggsDNA change reaches

A new HiggsDNA commit changes the plan's fingerprint, so every receipt goes stale, but a change to
the tau energy scale cannot alter the mm channel and a simulation-only correction cannot alter the
data. `DitauStandardAnalysisChanges` reports, per channel of an era, whether a data run and a
simulation run would each see something changed since the channel was submitted, and lists the
files. It writes `status/changes-<era>.json` and never submits anything.

What a channel reads is derived from HiggsDNA rather than maintained by hand: the code the ditau
workflow imports and the payloads that code opens are shared by every channel; the channel's
analysis configuration names the corrections applied to data (`corrections_data`) and to simulation
(`corrections`); the systematics registries say which function each is, and the function's source
names its payload files. Payloads filed by period are narrowed to the era, so a 2025 payload does
not reach a 2022 channel, and classifier models to the channel. A correction name nothing can
place is listed as unmapped and treated as shared. Each submission records a snapshot of these
files; submissions made before snapshots existed are compared against the commit current when
they started, and the report says which basis it used.

The report only informs. To redo a channel, run `DitauStandardAnalysisSubmission` with
`--supersede` as well as `--allow-submission`: it moves the channel's earlier intent, receipt and
snapshot aside under `superseded/`, together with the merge, conversion and plot state derived
from them, records why, and submits afresh. It is refused when nothing the channel reads has
changed. The analysis output on disk is left for the new jobs to overwrite.

## Driving an era end to end

Every stage is its own gated task so that each can be inspected and refused on its own, but the
sequence is mechanical: submit, read the status, wait, resubmit what the site can answer, derive
the counts, submit the next thing. `DitauAdvance` in `workflow_automation.drive` does the walking
for one era. It brings the effective-event trees, the derived files, the standard analysis and
then each channel's merge, conversion and control plots as far as they can go, resubmitting
failures the site can answer once nothing of that group is still queued, and reports what it is
waiting on. With `--wait` it polls until the plots are submitted.

It adds no new way to submit: `--allow-submission` is passed down to the tasks that own each
submission and their refusals are what stop it. So do failures in the code, which no resubmission
can fix, and a resubmission round that was interrupted. A round that completed is set aside
under its own timestamp so a later round can follow, each job's attempts still being capped.

## Combining the eras

Once every era of a production has its control plots, `TidalCombinedPlots` combines them per
channel with TIDAL's `combine_eras.py`, which adds the datacards and draws the sum with the
summed luminosity. It runs locally: a few dozen small files per channel. It refuses until every
era has the same set of datacards, so a channel whose plot jobs are still running is never
combined from a partial set, and its receipt records the datacards it summed, so a regenerated
era makes the combination stale. The combined files go under the plot output in a directory named
after the eras, `combined_2022` for the pair of 2022 eras that already had a name, otherwise
`combined_<era>_<era>...`.

```bash
law run workflow_automation.tasks.TidalCombinedPlots \
  --production cp_2022_test --channel mm \
  --workspace /vols/cms/dw515/WorkflowAutomation/workspaces --local-scheduler
```

## Grid credential prerequisite

Creating a CMS proxy is interactive and remains a manual prerequisite:

```bash
source /vols/grid/cms/setup.sh
voms-proxy-init --rfc --voms cms --valid 192:00 --out "${HOME}/cms.proxy"
export X509_USER_PROXY="${HOME}/cms.proxy"
```

Check it before any sample discovery or batch operation:

```bash
voms-proxy-info --exists --valid 5:00
voms-proxy-info --path
```

WorkflowAutomation must never create, renew, copy, or print proxy credentials automatically.

## Generate the safe production plan

```bash
law run workflow_automation.tasks.DitauProductionPlan \
  --production cp_2022_test \
  --workspace /vols/cms/dw515/WorkflowAutomation/workspaces \
  --local-scheduler
```

This single command first ensures that the configured HiggsDNA revision is checked out and its
isolated Python environment is installed and valid. `law` skips either prerequisite when it is
already complete. It can therefore clone HiggsDNA or create its environment, but it does not access
physics input data or submit analysis jobs.

This writes:

```text
WORKSPACE/.workflow_automation/productions/cp_2022_test/
├── plan.json
└── analysis-configs/
    ├── Run3_2022__tt.json
    ├── Run3_2022__et.json
    └── Run3_2022__mt.json
```

The source HiggsDNA analysis JSON files are not modified. Generated configurations point to the
workflow-owned sample manifests described below, rather than HiggsDNA's checked-in sample JSONs.
`plan.json` contains argument arrays, not shell strings, and labels submission commands with
`submits_jobs: true`. It also contains the HiggsDNA commit and an input fingerprint. The planning
task never executes these commands and sets `submission_enabled` to `false`.

## Prepare production inputs

Inspect the implemented chain without running it:

```bash
law run workflow_automation.tasks.DitauInputPreparation \
  --production cp_2022_test \
  --workspace /vols/cms/dw515/WorkflowAutomation/workspaces \
  --print-deps -1
```

After manually creating and exporting the proxy, run the input stage:

```bash
law run workflow_automation.tasks.DitauInputPreparation \
  --production cp_2022_test \
  --workspace /vols/cms/dw515/WorkflowAutomation/workspaces \
  --local-scheduler
```

This executes sample discovery against dCache but does not submit jobs. It writes outside the
HiggsDNA Git checkout:

```text
WORKSPACE/.workflow_automation/productions/cp_2022_test/sample-manifests/Run3_2022/
├── manifest.json
└── samples/
    ├── samples_MC.json
    ├── samples_tt.json
    ├── samples_et.json
    └── samples_mt.json
```

`manifest.json` records the analysis type, HiggsDNA commit, input fingerprint, generation time, and
SHA-256 hash of every output. Completion requires all expected files and matching hashes. Changes to
the production channels, analysis type, era sample definition, discovery script, or HiggsDNA commit
make the task stale. Strict discovery fails without writing new manifests when `gfal-ls` fails or a
configured sample directory contains no ROOT files.

WorkflowAutomation also validates the generated JSON structure before accepting the receipt. Each
manifest must be a non-empty object, and every dataset must map to a non-empty list of non-empty
file-path strings. A value such as JSON `null` therefore stops during input preparation rather than
reaching an analysis or submission task.

Manual equivalent, run from the HiggsDNA checkout with its environment Python:

```bash
../.environments/HiggsDNA/bin/python \
  scripts/ditau/pre_processing/fetch_samples.py \
  --year Run3_2022 \
  --analysis-type cp \
  --output-dir ../.workflow_automation/productions/cp_2022_test/sample-manifests/Run3_2022/samples \
  --strict
```

The alternatives `mssm` and `all` remain available in HiggsDNA, while this production is configured
for CP. WorkflowAutomation never creates or renews the proxy.

## Exact submission-directory records

HiggsDNA's Imperial submitter inserts the submission date into its internal job path. When future
submission tasks pass `--submission-manifest-dir`, every successful submission will atomically write
a record such as:

```text
25_08_2026__Run3_2022__mt__Events.json
```

The record includes the requested output, UTC submission timestamp, generated date component,
era, channel, tree, exact job root, jobs directory, and submit files. A failed `condor_submit` raises
an error and does not write a record. Status and resubmission tasks will consume these records rather
than reconstructing paths from the current date.

## Plan effective-event processing

Generate the effective-event plan after input preparation:

```bash
law run workflow_automation.tasks.DitauEffectiveEventPlan \
  --production cp_2022_test \
  --era Run3_2022 \
  --workspace /vols/cms/dw515/WorkflowAutomation/workspaces \
  --local-scheduler
```

This task writes files only; it does not execute HiggsDNA or submit jobs:

```text
WORKSPACE/.workflow_automation/productions/cp_2022_test/effective-events/Run3_2022/
├── plan.json
└── analysis-configs/
    ├── Events.json
    └── EventsNotSelected.json
```

Both configurations use the fingerprinted `samples_MC.json`, set `Run_Effective` to `true`, and
select exactly one tree. Both planned commands explicitly preserve HiggsDNA's established `tt`
channel choice for effective-event processing. Separate immutable configurations avoid HiggsDNA's
manual wrapper behavior of rewriting one JSON file between submissions. The configured output is
`output/effective/cp_2022_test`.

Inspect the proposed commands without executing them:

```bash
python -m json.tool \
  workspaces/.workflow_automation/productions/cp_2022_test/effective-events/Run3_2022/plan.json
```

The manual equivalent at this stage is to review the two generated analysis JSONs and the `argv`
arrays in that plan. Do not copy and run those arrays: each invokes `run_analysis.py` with the
Imperial Condor executor and would submit jobs. Every command is labelled `submits_jobs: true`, while
the enclosing plan has `submission_enabled: false` and contains no execution path.

The plan is fingerprinted from the production configuration, sample-manifest receipt, base
HiggsDNA analysis configuration, and HiggsDNA commit. Any change makes it incomplete and causes
planning—not submission—to run again. It also records and validates the SHA-256 hash of both
generated analysis configurations.

## Readiness and explicitly gated submission

Run the readiness task first. It validates the plan, configurations, sample receipt, pinned checkout,
environment, proxy, and availability of `condor_submit` and `condor_q`; it submits nothing:

```bash
law run workflow_automation.tasks.DitauEffectiveEventReadiness \
  --production cp_2022_test \
  --era Run3_2022 \
  --workspace /vols/cms/dw515/WorkflowAutomation/workspaces \
  --local-scheduler
```

Inspect `effective-events/Run3_2022/readiness.json`. Submission tasks refuse to run without the
explicit operator flag. After reviewing both the plan and readiness report, submit both trees with
one worker:

```bash
law run workflow_automation.tasks.DitauEffectiveEventSubmissions \
  --production cp_2022_test \
  --era Run3_2022 \
  --workspace /vols/cms/dw515/WorkflowAutomation/workspaces \
  --allow-submission \
  --workers 1 \
  --local-scheduler
```

This is the only documented automated submission path. Each tree writes a durable intent before
invoking HiggsDNA. A successful command must create or change exactly one matching HiggsDNA
submission record before WorkflowAutomation writes its stable receipt. If the process is interrupted
or the record is ambiguous, the intent remains and blocks automatic retry; inspect Condor and
reconcile manually to prevent duplicate jobs. Submission exceptions are recorded in the durable
intent with `status: failed`, a timestamp, and the captured error, so terminal scrollback is not
required for diagnosis. There is no automatic resubmission.

Readiness also starts the HiggsDNA analysis entry point with `--help`. This imports its runtime
dependencies without processing data or reaching Condor, catching failures such as missing
`pkg_resources` before an intent is created. It does **not** validate the generated analysis
configuration, so a configuration that HiggsDNA rejects still reaches submission.

### Commands that fail while reporting success

HiggsDNA can reject a configuration and stop without submitting anything, yet still exit with
status zero. `check_corr_syst` in `higgs_dna/systematics/ditau/__init__.py` does exactly this: it
calls a bare `exit()`, which is `exit(None)` and therefore exit code 0. To a caller this is
indistinguishable from a successful run.

The record check is what catches this. A command that exits successfully but creates or changes no
submission record is treated as a failure, and its captured standard output is written to

```text
effective-events/<era>/submission-intents/<tree>.command-output.log
```

The failed intent references that file in its `command_output` field. Always read the transcript
first: for this class of failure it holds the only explanation, because the command itself reported
success.

### The environment the workers inherit

HiggsDNA's generated Condor submit files set `getenv = True`, and its generated job wrappers invoke
a bare `python3` rather than an absolute interpreter path. The workers therefore run whichever
`python3` is first on the *submitting* process's `PATH`.

Run by hand, that is the operator's activated HiggsDNA environment and everything works. Driven by
WorkflowAutomation, the submitting process is the controller virtualenv, which contains only `law`
and its dependencies. On 26 August 2026 this sent 1530 jobs to workers that died immediately with
`ModuleNotFoundError: No module named 'numpy'`.

The effective-event plan therefore records `environment_bin` for each command, and the submission
task prepends it to `PATH` for the child process. The plan stays inspectable: the environment a
command needs is written down rather than inherited by accident.

Readiness does not catch this class of failure, because it invokes the analysis entry point by
absolute path. A successful submission means jobs were *submitted*, never that they will run.

### Reconciling an unresolved intent

Before archiving an intent, confirm that no jobs were actually submitted. Note that

```bash
condor_q "$USER"
```

being non-empty does **not** by itself mean this production submitted anything, because unrelated
work runs under the same account on the same schedd. Filter on the job's working directory and
executable instead:

```bash
condor_q "$USER" -af ClusterId Iwd Cmd | grep -iE 'higgsdna|workflowautomation|effective'
```

Treat the intent as unresolved until all of these agree: no matching Condor jobs, no
`submission-records` entry, no `submission-receipts` entry, and no HiggsDNA job directory under
`.higgs_dna_jobs/` in the checkout. Archive reconciled intents under
`effective-events/<era>/reconciled-intents/<label>/` together with a note recording the evidence
checked. Never delete them.

## Implemented dependency graph

```text
DitauEffectiveEventSubmissions(cp_2022_test, Run3_2022)
├── DitauEffectiveEventSubmission(Events)
└── DitauEffectiveEventSubmission(EventsNotSelected)
    └── DitauEffectiveEventReadiness
        └── DitauEffectiveEventPlan
            └── DitauInputPreparation
                ├── DitauProductionPlan
                └── DitauSampleManifest
                    ├── RepositoryEnvironment
                    │   └── RepositoryCheckout
                    └── GridCredentialCheck
```

`GridCredentialCheck` is read-only. It requires `voms-proxy-info --exists --valid 5:00` to succeed
and otherwise stops with manual proxy instructions.

The next planned chain after submission is:

```text
EffectiveEventJobStatus (read-only)
└── EffectiveEventCollection
    └── StitchingConfiguration
        └── ParameterConfiguration
            └── StandardAnalysis(channel)
                └── ROOTConversion(channel)
                    └── ROOTMerge(channel)
```

None of these post-submission tasks is implemented yet.

Job checking and resubmission will be distinct tasks. A status check must remain read-only;
resubmission will require an explicit operator opt-in.

## Manual command reference

The student's current 2022 analysis commands correspond to three independently planned channel
commands. The future execution tasks will use generated per-channel configurations and avoid
`--run_all_years`:

```bash
python scripts/ditau/processing/run.py \
  --json-analysis GENERATED_CONFIG.json \
  --output output/cp_2022_test \
  --step standard \
  --batch \
  --channels mt \
  --submission-manifest-dir MANIFEST_DIRECTORY
```

The equivalent commands for `et` and `tt` are separate task branches. This makes failures
independently retryable and allows eras to be added through configuration later.
