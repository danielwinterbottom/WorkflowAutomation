# Quick start

Commands only. What they mean is in [`ditau-production.md`](ditau-production.md),
[`batch-resubmission.md`](batch-resubmission.md), [`derived-artefacts.md`](derived-artefacts.md)
and [`workflow-steps.md`](workflow-steps.md). Substitute your own production, era and channel.

## From scratch

```bash
cd /vols/cms/dw515/WorkflowAutomation
./workflow setup-controller
```

## Once per shell

```bash
cd /vols/cms/dw515/WorkflowAutomation
source .venv/bin/activate
source /vols/grid/cms/setup.sh
export X509_USER_PROXY="${HOME}/cms.proxy"
export WORKSPACE=/vols/cms/dw515/WorkflowAutomation/workspaces
```

## Once every few days: a grid proxy

```bash
voms-proxy-info --file "$X509_USER_PROXY" --timeleft        # 0 means expired
voms-proxy-init --rfc --voms cms --valid 192:00 --out "${HOME}/cms.proxy"
```

## A production

Describe it in `config/productions.json`, then per era:

```bash
law run workflow_automation.drive.DitauAdvance \
  --production cp_2022_test --era Run3_2022EE --workspace "$WORKSPACE" \
  --allow-submission --wait --local-scheduler
```

Add `--allow-overwrite` for an era whose committed counts, stitching and params carry no
workflow provenance. Without `--wait` it makes one pass and reports what it is waiting on.

Then per channel:

```bash
law run workflow_automation.tasks.TidalCombinedPlots \
  --production cp_2022_test --channel mm --workspace "$WORKSPACE" --local-scheduler
```

## One stage at a time

```bash
# discovery, plan, readiness (submits nothing)
law run workflow_automation.tasks.DitauEffectiveEventReadiness \
  --production cp_2022_test --era Run3_2022 --workspace "$WORKSPACE" --local-scheduler

# effective-event trees: submit, status, resubmit what the site can answer
law run workflow_automation.tasks.DitauEffectiveEventSubmission \
  --production cp_2022_test --era Run3_2022 --tree Events --workspace "$WORKSPACE" \
  --allow-submission --local-scheduler
law run workflow_automation.tasks.DitauEffectiveEventStatus \
  --production cp_2022_test --era Run3_2022 --tree Events --workspace "$WORKSPACE" --local-scheduler
law run workflow_automation.tasks.DitauEffectiveEventResubmission \
  --production cp_2022_test --era Run3_2022 --tree Events --workspace "$WORKSPACE" \
  --allow-submission --local-scheduler

# counts, stitching, params
law run workflow_automation.tasks.DitauStitchingAndParams \
  --production cp_2022_test --era Run3_2022 --workspace "$WORKSPACE" --local-scheduler

# standard analysis, per channel: submit, status, resubmit
law run workflow_automation.tasks.DitauStandardAnalysisSubmission \
  --production cp_2022_test --era Run3_2022 --channel tt --workspace "$WORKSPACE" \
  --allow-submission --local-scheduler
law run workflow_automation.tasks.DitauStandardAnalysisStatus \
  --production cp_2022_test --era Run3_2022 --channel tt --workspace "$WORKSPACE" --local-scheduler
law run workflow_automation.tasks.DitauStandardAnalysisResubmission \
  --production cp_2022_test --era Run3_2022 --channel tt --workspace "$WORKSPACE" \
  --allow-submission --local-scheduler

# merge, convert, plot, per channel (add --run-step-locally to the first two to avoid the farm)
law run workflow_automation.tasks.DitauMergeParquet \
  --production cp_2022_test --era Run3_2022 --channel tt --workspace "$WORKSPACE" \
  --allow-submission --local-scheduler
law run workflow_automation.tasks.DitauParquetToRoot \
  --production cp_2022_test --era Run3_2022 --channel tt --workspace "$WORKSPACE" \
  --allow-submission --local-scheduler
law run workflow_automation.tasks.TidalControlPlotSubmission \
  --production cp_2022_test --era Run3_2022 --channel tt --workspace "$WORKSPACE" \
  --allow-submission --local-scheduler
```

## After a HiggsDNA change

```bash
# which channels does it reach, for data and for simulation?
law run workflow_automation.tasks.DitauStandardAnalysisChanges \
  --production cp_2022_test --era Run3_2022 --workspace "$WORKSPACE" --local-scheduler

# redo one changed channel from the analysis onwards
law run workflow_automation.tasks.DitauStandardAnalysisSubmission \
  --production cp_2022_test --era Run3_2022 --channel tt --workspace "$WORKSPACE" \
  --allow-submission --supersede --local-scheduler

# resubmit jobs that failed in code that has since been fixed
law run workflow_automation.tasks.DitauStandardAnalysisResubmission \
  --production cp_2022_test --era Run3_2022 --channel tt --workspace "$WORKSPACE" \
  --allow-submission --after-fix --local-scheduler
```

## Checks

```bash
./workflow diagnose --workspace "$WORKSPACE"
.venv/bin/python -m unittest discover -s tests
```
