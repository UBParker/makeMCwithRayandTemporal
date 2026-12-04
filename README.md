# makeMCwithRayandTemporal

This repository runs CMS open data Monte Carlo production as a campaign: many jobs, each a chain of steps (generate, trigger, reconstruct, convert) run in the CMS open data container. [Temporal](https://docs.temporal.io/) tracks every job and step, retries failures, waits for a person when retries run out, and picks up where it left off after a restart, while [Ray](https://docs.ray.io/) decides how many step containers run at once. A small web page shows the campaign as a grid of jobs by steps, and every output file is recorded with the seed, image digest, upstream commits and input checksums that produced it.

![Job grid](docs/screenshot-grid.png)

*The page with seeded demo data, to show every cell state at once. The timings and cost in this picture are made up; measured numbers are in [Measured results](#measured-results).*

## How it works

You start a campaign from the web form: a name, a recipe from `recipes/`, a number of jobs and events per job.

1. The web app starts a `CampaignWorkflow` in Temporal (`src/mccampaign/workflows.py`). It records the campaign and starts one `JobWorkflow` child per job.
2. Each `JobWorkflow` runs the recipe's steps in order. One step is one `run_step` activity (`src/mccampaign/activities.py`).
3. `run_step` submits the step to Ray as a task that asks for the step's `cpus` and a [custom resource](https://docs.ray.io/en/latest/ray-core/scheduling/resources.html) `docker_mb` equal to the step's `memory_mb` (`src/mccampaign/execution.py`). The task runs the step through a runner: the fake runner (sleeps, then writes small stand-in files) or the Docker runner (`docker run --platform linux/amd64` with the job folder mounted at `/work`).
4. Outputs are written under a per-attempt temporary name and renamed when the step succeeds. Each one is recorded in a SQLite catalog with its SHA-256 checksum and lineage. If a step's outputs are already recorded with matching checksums in the same campaign, the step is not run again.
5. When a job's steps are done, the job's quality checks run; when every job has finished, the campaign checks run.

The grid and the cell details come from the catalog. The campaign page also asks Temporal whether the campaign workflow is still running and, while it runs, sends it the `is_paused` [query](https://docs.temporal.io/sending-messages), so the Paused badge shows what the workflow itself holds, however the pause was sent. If the query is not answered within a second (for example because the worker is down), the page shows no badge, says the pause state is unknown, and offers both Pause and Resume; both signals are safe to send whatever the state. Two kinds of action talk to Temporal: the new-campaign form starts the campaign workflow, and the buttons (pause, resume, retry, cancel) send it or a job workflow [signals](https://docs.temporal.io/sending-messages).

Each step's random seed is derived from the campaign seed, the job number and the step's position, and job `n` numbers its events from `n × 1,000,000 + 1` (`src/mccampaign/seeds.py`), so jobs do not share seeds or event numbers.

## How Temporal and Ray split the work

Temporal owns everything that involves time and people:

- Retries. Each step gets 3 attempts with a [retry policy](https://docs.temporal.io/encyclopedia/retry-policies) that waits 5 s before the second attempt and 10 s before the third. An error that retrying cannot fix (Docker not running, or files from the setup script missing) is not retried.
- Waiting for a human. When the attempts run out, the job flags the cell `needs_you` and waits, for as long as it takes, for a person to press Retry (a fresh series of attempts) or Cancel.
- Resuming. Workflow state lives in Temporal, so a stopped worker or web app can be started again and the campaign carries on (`mcc up` does this by itself, see below). Steps heartbeat to Temporal at least every 10 s, with a 60 s [heartbeat timeout](https://docs.temporal.io/encyclopedia/detecting-activity-failures), so a step whose worker died is attempted again. A step that was running is killed and rerun, not reattached. Before every attempt, leftover containers from earlier attempts of the same step are removed.
- Pause and resume. Pause means no new step starts; steps already running finish.

Ray owns placement. The worker lets Temporal hand out up to 200 steps at once; each becomes a Ray task that waits until a CPU and enough `docker_mb` are free. Ray's own task retries are off (`max_retries=0`, see [Ray task fault tolerance](https://docs.ray.io/en/latest/ray-core/fault_tolerance/tasks.html)), so Temporal is the only layer that retries. A step's time limit is enforced by the runner, so time spent queued in Ray does not count against it.

On one laptop, Ray's job is small: it decides how many containers fit at once. The local Ray is started with `docker_mb` set to `docker_memory_mb` from the settings (7000 by default, meant to match the memory Docker may use), because Ray itself sees the machine's full memory, not the Docker VM's limit. Spreading steps over many machines is what Ray would add on a cluster, and that has not been run (see below).

## Run it

You need:

- git;
- [uv](https://docs.astral.sh/uv/);
- Python 3.12 (uv can install it for you);
- the Temporal CLI: `brew install temporal` on macOS, or see [Temporal's install page](https://docs.temporal.io/cli/setup-cli) for other systems.

The quick start uses the fake runner, so it does not need Docker or the CMS image. The real recipe also needs Docker running, `curl` and a system `python3` (the setup script uses both).

```sh
git clone https://github.com/UBParker/makeMCwithRayandTemporal
cd makeMCwithRayandTemporal
brew install temporal
uv sync
uv run mcc up
```

`mcc up` starts three processes and stops them all on Ctrl-C:

- a Temporal dev server ([`temporal server start-dev`](https://docs.temporal.io/cli/server)) on port 7233, with its UI on http://localhost:8233 and its state in `temporal.db` next to the catalog (`data/temporal.db` with the default settings);
- the worker, which starts a local Ray with its dashboard on http://localhost:8265;
- the web app on http://localhost:8000.

If the worker or the web app exits on its own, `mcc up` prints a line such as `worker exited with code -9; restarting it` and starts that one process again; Temporal reruns the steps the dead worker had running once their heartbeats time out. If the same process exits 3 times within 60 s, `mcc up` gives up, says so, and stops everything. If the Temporal server exits, `mcc up` stops everything at once.

The Ray dashboard first shows an "Authentication Token Required" dialog. Since Ray 2.59, a local Ray started by `ray.init()` turns on token authentication and keeps the token in `~/.ray/auth_token` ([Ray token authentication](https://docs.ray.io/en/releases-2.60.1/ray-security/token-auth.html)). Run `uv run ray get-auth-token` and paste the token into the dialog; the browser keeps it as a cookie for up to 30 days. `mcc up` prints the same hint. Setting `RAY_AUTH_MODE=disabled` before `mcc up` turns the check off, which leaves the Ray cluster open to anyone who can reach its ports.

Before starting anything, `mcc up` checks three ports: the Temporal server port (from `temporal_address` in the settings, 7233 by default), the Temporal UI port 8233 and the web port. If one is taken it exits with a message such as `port 8000 is already in use; pass --port or stop the process using it`, naming the Temporal port when it is one of those. Only the web port can be changed with `--port`; port 8000 is often already taken by another local web server or a container, so `uv run mcc up --port 8011` is the usual fix. The Ray dashboard port 8265 is not checked.

Open the web app, give the campaign a name (lowercase letters, digits and dashes, at most 40 characters), choose the `fake` recipe, and start it. The fake runner sleeps 0.2 s per step; to watch the grid fill in, start with `MCC_FAKE_SLEEP=30 uv run mcc up` (each step then takes 30 s).

Settings come from `--config`, else `$MCC_CONFIG`, else `config/laptop.yaml`. Relative paths in the settings are taken from the repository root. Data goes to the git-ignored `data/` folder. `uv run mcc --help` lists the other commands: `worker` and `web` start one piece each, and `demo-kill` is described next.

To run the tests: `uv run pytest -q`. They use the fake runner and never need Docker or the CMS image; the workflow tests start a Temporal dev server from the installed `temporal` CLI and are skipped without it.

## The failure demo

Start with a slow fake runner, so each step runs for 30 s, create a campaign called `demo` with 6 jobs in the browser, and kill one running step from a second terminal:

```sh
MCC_FAKE_SLEEP=30 uv run mcc up
uv run mcc demo-kill --campaign demo
```

`demo-kill` prints which job and step it killed. That cell turns purple (`↻ retry 2 of 3`) within a few seconds. Temporal starts the second attempt 5 s after the kill, and the "automatic retries" tile counts it from then on (the tile reads "automatic retry" while the count is 1). The cell turns green when that attempt succeeds. With the fake runner the kill is a `KILL` file the runner polls for; with the Docker runner it is `docker kill` on the step's container.

To cancel a job instead, click one of its running cells and press Cancel: the running step stops within a few seconds, writes no output, and the job's remaining cells show cancelled.

To see a step give up and wait for you, make the fake runner fail on purpose. Before starting a campaign named `demo2`, write a `FAIL` file into its folder; each line is `JOB STEP ATTEMPTS`:

```sh
mkdir -p data/campaigns/demo2
echo "2 reconstruct 3" > data/campaigns/demo2/FAIL
```

Job 2's reconstruct step fails all 3 attempts and its cell turns red (`✕ failed 3 of 3`). The rest of job 2 waits; other jobs carry on. Delete the `FAIL` file, click the cell, and press Retry: the job continues from that step. Cancel stops the job instead.

![Failure demo](docs/failure-demo.gif)

*A real run with the fake runner, which sleeps instead of running the CMS software, sped up 6 times: a campaign of 6 jobs with 30 s steps, `mcc demo-kill` stops job 6's reconstruct step, the cell turns purple, the second attempt succeeds, the retry tile counts it, and the campaign finishes.*

The kill and the cancel were run by hand with the commands above (6 jobs, 30 s steps) while writing this README. The `FAIL` file case was not run by hand; the same sequence (fail 3 times, clear the file, retry signal, job finishes) is the test `test_needs_you_then_manual_retry` in `tests/test_workflows.py`.

## Lineage and checks

Clicking a cell shows its attempts, last error, log tail, seed and outputs. Each output's lineage record holds the recipe name and hash, the image, the image digest, the upstream commits, the seed, each input's name and checksum, and the attempt number. This is part of the record for `nano.root` from the one real run (recipe hash and attempt number left out):

```json
{
  "recipe": "qcd-2012",
  "image": "cmsopendata/cmssw_5_3_32-slc6_amd64_gcc472",
  "image_digest": "cmsopendata/cmssw_5_3_32-slc6_amd64_gcc472@sha256:f1ee04f449ffc57b3896642e207db04a6bec7aaf3d0aa5269ca8c9c648e7dedf",
  "upstream_commit": "EventProductionExamplesTool f78f12a38a77784400f974a983f258b567fd9322; AOD2NanoAODOutreachTool db2f2789baba1954d522afe8b80885b648e3b90b",
  "seed": 129297943,
  "inputs": [
    {"name": "reco.root", "checksum": "c4101064ae843d3afb61268b107214709915c03228a09c2fde829b4884f47ea3"}
  ]
}
```

With the fake runner, `image_digest` and `upstream_commit` are `null`.

The campaign page also shows a cost line: CPU-seconds per event and each step's share. Failed attempts have no CPU time recorded, so for them wall time times the step's CPU request stands in, and the line says "estimated".

## Quality checks

Seven checks run after the jobs, in `src/mccampaign/checks.py`. Two read the catalog: `steps_ok` and `unique_seeds`. The rest read the final output file named by the recipe (`nano.root` for the real recipe, read from its `Events` tree; `nano.npz` for the fake one) and the fields listed in the recipe's `stat_fields`. A job's checks show as `pass` or `look` in the grid's last column.

Per job:

- `steps_ok`: every step of the recipe has a successful attempt for this job.
- `event_count`: the final output holds exactly the number of events asked for.
- `readable`: the final output opens and has the `event` field and every stat field.
- `field_stats`: count, mean, standard deviation, minimum and maximum of each stat field; fails if any value is NaN or infinite. An empty field passes, since a job of a few events can have an empty collection.

Across the campaign:

- `unique_events`: no event number appears in more than one job's output.
- `unique_seeds`: no two jobs used the same seed for the same step.
- `outlier_jobs`: flags a job whose mean of a field is more than 5 standard errors from the mean of the other jobs. It is skipped when fewer than 3 jobs have output, and a field is skipped when any job with values for it has fewer than 10.

## Running the real recipe

`recipes/qcd-2012.yaml` produces 2012 QCD events at 8 TeV (Pythia 6, pT-hat above 600 GeV) with CMSSW_5_3_32. Its first three steps follow the `MCQCDProductionMLTrackInfo` example on the `2012` branch of [EventProductionExamplesTool](https://github.com/cms-opendata-analyses/EventProductionExamplesTool/tree/2012/MCQCDProductionMLTrackInfo); the last step converts the AOD output with [AOD2NanoAODOutreachTool](https://github.com/cms-opendata-analyses/AOD2NanoAODOutreachTool). The comments at the top of the recipe list every difference from the upstream instructions and why.

It needs Docker and a one-time setup:

```sh
scripts/setup_cms.sh --no-pileup
```

The script pulls the [`cmsopendata/cmssw_5_3_32-slc6_amd64_gcc472`](https://hub.docker.com/r/cmsopendata/cmssw_5_3_32-slc6_amd64_gcc472) image from Docker Hub, clones both upstream tools from GitHub at pinned commits into `data/upstream/`, and copies the START53_V27 conditions (about 240 MB) from CERN's public CVMFS server into `data/conddb/`. Every conditions file is checked against a content hash that follows from a file catalog pinned in the script.

Without `--no-pileup` it also downloads the pileup MinBias file (about 4.3 GB) from the [CMS open data portal](https://opendata.cern.ch/) into `data/pileup/`, in 16 byte ranges at once (`PILEUP_PIECES` changes that), and checks its size and the adler32 checksum published in the [CERN Open Data record](https://opendata.cern.ch/record/37) for that file. Expect it to be slow: when this file was tried before the real run below, the download measured about 0.42 MB/s on one connection and about 1.6 MB/s with 8 ranges. That download has not been run end to end; the real run streamed the file instead. With `--no-pileup`, the trigger step streams the file over XRootD from `eospublic.cern.ch`.

Running the script again skips what is already in place, resumes a partial pileup download, and re-verifies an existing pileup file against its checksum (fetching it again if it does not match).

Then copy `config/laptop.yaml`, set `runner: docker`, and check `docker_memory_mb`. The real recipe asks for up to 2500 MB for one step (trigger and reconstruct), and Ray only starts a step when that much `docker_mb` is free, so `docker_memory_mb` must be at least 2500 or those steps wait forever. Set it no higher than the memory Docker may use. The real run below used the default 7000 with Docker Desktop given 7.8 GB, and every step then requested 2000 MB. Start with that file:

```sh
uv run mcc --config my-laptop.yaml up
```

## Measured results

These numbers come from one real run on 2026-12-03, on an Apple silicon (arm64) MacBook running on battery, with Docker Desktop given 10 CPUs and 7.8 GB. The image is built for x86_64, so on Apple silicon it runs emulated (`--platform linux/amd64`). The campaign was 1 job of 2 events. Two events say nothing about throughput, and these numbers should not be scaled up to estimate larger campaigns.

| step | wall time (host) | wall time (in container) | CPU time | peak memory |
|---|---|---|---|---|
| generate | 138.7 s | 239.9 s | 136.3 s | 704 MiB |
| trigger | 477.1 s | 475.8 s | 40.9 s | 1726 MiB |
| reconstruct | 38.3 s | 37.1 s | 36.2 s | 1489 MiB |
| convert | 28.3 s | 27.0 s | 26.9 s | 139 MiB |

Caveats recorded with the run:

- The laptop went to sleep for about 104 s during generate. The host's monotonic clock, which the catalog uses, stops during sleep, so the host figure for generate leaves the sleep out and the container figure includes it.
- The pileup file was not downloaded; it was streamed over XRootD. Trigger spent 476 s of wall time for 41 s of CPU time, and the gap is waiting on that stream.
- Peak memory is from `docker stats` samples about 5 s apart, so short spikes between samples are not seen.

The final `nano.root` held the 2 events and all seven checks passed (`outlier_jobs` was skipped, since it needs at least 3 jobs). Copying the conditions took 283 s for 393 files and 241 MB. From the start of that download to the end of the successful campaign took about 24.5 minutes, including a first campaign that failed.

That first campaign is the system doing its job on real data: the trigger step failed all 3 attempts with `Cell with id 3400723c is already mapped to a CaloTower` and the cell went to `needs_you`. In this image, CMSSW_5_3_32 reads the last line of `CaloTowerEEGeometric.map.gz` twice. The recipe now puts a copy of that file with a trailing comment line ahead of the release's copy, and the second campaign ran clean. The memory and time limits in the recipe were set from this run afterwards.

## Moving to Google Cloud (not yet run)

`config/gcp.yaml` and `cluster/gcp-ray.yaml` have not been run. They show what the move would change. Compared with `config/laptop.yaml`, the settings that change are:

- `storage_root`: a `gs://` bucket instead of `data/campaigns`;
- `catalog_url`: PostgreSQL (for example Cloud SQL) instead of SQLite;
- `ray_address: auto`, to join the Ray cluster instead of starting a local Ray;
- `temporal_address`: a Temporal server reachable from the cluster, which this repository does not set up;
- `runner: docker`.

`cluster/gcp-ray.yaml` is a [Ray cluster launcher config for GCP](https://docs.ray.io/en/latest/cluster/vms/user-guides/launching-clusters/gcp.html) (`ray up cluster/gcp-ray.yaml`) with a head node that runs no steps and up to 10 preemptible `n2-standard-8` workers, each declaring 8 CPUs and `docker_mb: 28000`. On x86_64 machines the image would run without emulation. The `cloud` extra (`uv sync --extra cloud`) adds the Google Cloud Storage and PostgreSQL client libraries.

Work that remains before it could run: the storage layer accepts `gs://` paths, but copying files between the bucket and a machine's disk is not built, and the Docker runner still needs a local job folder.

## What this does not show

- No GPUs. Every step runs on CPU.
- Nothing has run on Google Cloud or on any cluster; Ray has only ever scheduled on one machine here.
- One recipe: the 2012 QCD example.
- One laptop, with the image emulated on Apple silicon.
- The real run was 1 job of 2 events. There is no measured events-per-hour figure, no speedup and no result for a large campaign.
- `outlier_jobs` has not run on real output, since that takes at least 3 real jobs.

## Known limits

- The pileup download path is tested only against a local file.
- The Google Cloud files have not been run.
- `demo-kill` against a real Docker container is covered by a unit test only.
- Job timings on a laptop stop counting while it sleeps.
- Stopping `mcc up` while a step is running uses one of that step's three automatic attempts: the interrupted attempt is recorded as failed ("worker shut down"), and the rerun counts as an automatic retry. A step interrupted three times turns red and waits for you without ever having failed on its own.

## Licenses and credits

This repository's own code is under the MIT license (see `LICENSE`).

The two upstream tools it fetches at setup time, [cms-opendata-analyses/EventProductionExamplesTool](https://github.com/cms-opendata-analyses/EventProductionExamplesTool) and [cms-opendata-analyses/AOD2NanoAODOutreachTool](https://github.com/cms-opendata-analyses/AOD2NanoAODOutreachTool), are licensed GPL-3.0. They are not included in this repository; `scripts/setup_cms.sh` clones them into the git-ignored `data/upstream/` folder. The container image comes from [Docker Hub](https://hub.docker.com/r/cmsopendata/cmssw_5_3_32-slc6_amd64_gcc472) and the upstream tools from GitHub; the conditions and pileup data come from CERN's servers and the [CMS open data portal](https://opendata.cern.ch/). None of them is included.

`src/mccampaign/web/static/htmx-2.0.11.min.js` is third-party code ([htmx](https://github.com/bigskysoftware/htmx/blob/master/LICENSE)) under the BSD Zero Clause License.
