# Quorum KV Lab · Interactive edition

[Failure lab](https://quorum-kv.limingrui2.chatgpt.site/#lab)  ·  [Consistency](https://quorum-kv.limingrui2.chatgpt.site/#proof)  ·  [Batching](https://quorum-kv.limingrui2.chatgpt.site/#bench)

Step through a replicated write during a partition. Inspect the journal, acknowledgement and recovery on each node.

[![Failure lab · desktop screenshot](screens/desktop.png)](https://quorum-kv.limingrui2.chatgpt.site/#lab)

## [How much retry history should a server keep?](https://quorum-kv.limingrui2.chatgpt.site/?view=lab&limit=320&pick=1#lab)

At restart, a hypothetical 320-entry FIFO cache would still hold 288 of the 864 withheld responses. Move the limit to 384, then inspect the oldest request in a recorded trial.

[![Interactive comparison](screens/decision.png)](https://quorum-kv.limingrui2.chatgpt.site/?view=lab&limit=320&pick=1#lab)

[Method, source records and replication](decisions/README.md)

## Try it

Follow the partition trace to the fourth step. One replica has the entry and the client still lacks an acknowledgement. Advance until the client receives one, then inspect the conflict and compare the committed prefixes. Open the consistency check to examine the read history.

The browser replays eight recorded branches from local three-process experiments. Fresh captures can follow different election schedules. The batch latency measurements come from a separate benchmark.

<details>
<summary>Mobile view</summary>

<a href="https://quorum-kv.limingrui2.chatgpt.site/#lab"><img src="screens/mobile.png" alt="Failure lab on a phone" width="315"></a>

</details>

## Architecture

```mermaid
flowchart TD
  A["Three Go processes on loopback"] --> B["Record fault branches and journals"]
  B --> C["Check committed prefixes and histories"]
  C --> D["Inspect recovery and batch deadlines"]
  D --> E["Save locally, compare runs or export JSON"]
```

| Component | Responsibility |
| --- | --- |
| [Release manifest](release.json) | Maps each experiment to its research revision and records SHA-256 for every publicly served file. |
| [Engine](public/quorum.js) | Runs the calculations used in the experiment. |
| [Screen logic](public/app.js) | Maps input and scenario selections to the results shown on screen. |
| [Browser controls](public/studio.js) | Handles navigation, reset, local run history, comparisons, source links and export. |
| [Interaction tests](exercise.cjs) | Exercises this product’s controls and checks exported values. |

Open the [entry view](https://quorum-kv.limingrui2.chatgpt.site/#lab) and change one setting. Use **Save** to keep a run in this browser, then **Compare** to inspect a second configuration. **Export report** downloads settings, results and research revisions. The header’s **GitHub** link follows the active experiment.

## Verification

The suite reads 318 journal observations across 106 snapshots, verifies 42 logical operations and rejects eight stale-history controls. The batching tests check 24 cells against measurements from 108,000 requests.

[Algorithm checks](test.mjs) · [Technical notes](METHODS.md) · [Browser checks](browser.cjs) · [GitHub Actions](https://github.com/limingrui679-design/quorum-kv-lab/actions/workflows/product.yml)

From the repository root, start the app with the Python standard library. Serve the public directory only.

```sh
python3 -m http.server 8080 --bind 127.0.0.1 --directory product/public
```

Open [the local experiment](http://127.0.0.1:8080/#lab). The static site runs without an application server. For verification use Node.js 22 or later and Chrome in a separate terminal.

```sh
cd product
npm test
npm ci --ignore-scripts --no-audit --no-fund
npm run test:browser
```

`npm test` works offline with the checked-in references. Browser tests launch a temporary loopback server, check five widths from 320 to 1,440 pixels and open each tab in a fresh 414-pixel context. They exercise exports, saved runs and repository links. The [workflow](../.github/workflows/product.yml) runs on pull requests and pushes to `main`. Run `npm run verify:live` after deployment to repeat the browser checks and compare every published file with this snapshot.

## Rebuild the research inputs

The full release is already in [public/](public/). To regenerate research data, run `python3 restore.py` from this directory in a clean working copy. It checks out the revisions below into the ignored `.inputs/` directory, using the local Git object store when possible. Additional repositories or missing revisions require access to GitHub.

- [quorum-kv-lab at `c0ae26c1`](https://github.com/limingrui679-design/quorum-kv-lab/tree/c0ae26c1a89df81a8c9e8695017550ac196d4b86)

Use a local Go toolchain and Python 3.10+. Follow [the capture sequence](METHODS.md#reproduction) beginning with `sh compile.sh`. A new capture produces new election times and journal hashes. Keep each capture together with its own test fixtures.

Review any regenerated data and reference changes before running `npm run record`. Rerun both local checks before publishing the contents of `public/`. The checksum file identifies the release under test. Updating it does not publish a site.

## How to compare runs

Save a baseline in the relevant view, change one input and open **Compare**. Each saved column shows current minus saved for eligible measurements. Percentages use percentage points. A change in the comparison scope suppresses the arithmetic while retaining both observations. The exported JSON includes the reading guide, the relevant input changes and the signed differences.

- **Was the write durable when the client heard back?** Save a step before acknowledgement, then advance the trace. Check which replicas committed the entry. A log copy alone cannot establish that a client saw a durable write.
- **Can the checker reject an invalid read?** Inspect the recorded history and the stale-read control together. A valid ordering explains this recording. The deliberately invalid control tests whether the checker catches the violation.
- **Does the batching choice survive a traffic shift?** Fix the cluster and vary the deadline. Follow the policy selected on early traffic into later traffic, then compare the loss against the best later policy.

## Which missing writes would a test notice?

Removing one write at a time reveals a blind spot. Only nine of 43,641 omissions contradict a later read. All nine repeat the same underlying observation.

[Open the comparison](https://quorum-kv.limingrui2.chatgpt.site/?study=detection) · [Data and method](validation/README.md) · [Recomputed results](validation/results.json)

## When should a replica audit spend its read budget?

With 32 keys, periodic probes caught 29.4% of single missing writes versus 26.0% for identical end probes. Native keys showed 15.5% versus 15.5%.

Thirty-six fresh three-process runs replayed six Twitter trace slices with native keys and a 32-key collision stress test. Each schedule added zero or 24 real reads. We checked each intact history, then removed each write individually offline to test for a contradiction.

Detection measures audit sensitivity to an omitted log entry. The 32-key mapping is imposed, and these runs do not estimate replica failure rates.

[Compare the results](https://quorum-kv.limingrui2.chatgpt.site/?replica=0.0) · [Reproduce the check](validation/replication/README.md) · [Aggregate results](validation/replication/results.json)

## Do periodic probes help with natural key reuse?

On cluster 007’s original stream, periodic reads exposed 47.5% of missing writes versus 43.6% at the end. On its write-only slice the rates were 12.5% and 12.2%.

We ran 72 three-node clusters with 192 requests and 24 matched readbacks each. Twitter 015 supplies frequent writes and 007 supplies natural overwrites. A separate 007 slice retains writes in source order. Half the runs stopped the leader after request 96.

Each omission is an offline sensitivity test. The leader exits were real. The write-only slice filters reads and does not represent the original traffic mix.

[Explore all 5 comparisons](https://quorum-kv.limingrui2.chatgpt.site/?test=0.0) · [Run the experiment](validation/extension/README.md) · [Inspect the results](validation/extension/results.json)

Run `python3 product/validation/extension/views.py --check` from the repository root with Python 3.11+ to compare every chart with the checked results. Omit `--check` to rebuild the views.

## Checking the published response

Run `npm run verify:live` in this directory. The browser report records both the source SHA-256 and the SHA-256 received over HTTPS for every file. Local checks always require exact bytes. The hosting service can add a script immediately before the final closing body tag of a live HTML page. The checker verifies both surrounding byte ranges and pins the 1,114-byte script template, allowing only its request identifier and timestamp to vary. A changed template, a shifted insertion or any other difference fails verification.
