# Reply retention

## How much retry history should a server keep?

[Open the experiment](https://quorum-kv.limingrui2.chatgpt.site/?view=lab&limit=320&pick=1#lab) · [Pinned data and methods](https://github.com/limingrui679-design/quorum-kv-lab/tree/808742d26567450053029ed74ba7b3858f915755/comparisons/receipts)

[retention.py](retention.py) reconstructs two committed prefixes from each replica’s final journal and the request events. It checks every frame checksum and compares the sequence of request IDs with the event log on all three replicas. The nine local clusters used three sets of 96 requests under three batching policies. A relay withheld replies after seeing successful operations on the server. The workload draws on public cache traces. The failures, subsequent writes and timing come from controlled tests.

The replay retains one reply per unique request ID, including reads. A duplicate leaves the original position unchanged. A position of one denotes the most recent distinct command. The calculation freezes the history at each checkpoint so a miss cannot trigger new commands in the calculation.

| Most recent IDs kept | After leader change | After full restart |
|---:|---:|---:|
| 192 | 0 | 0 |
| 288 | 864 | 0 |
| 320 | 864 | 288 |
| 384 | 864 | 864 |

The ranges are 193–288 and 289–384 inclusive. The measured clusters kept all responses and returned the original result on all 3,456 same-ID retry attempts. The table counts the 864 original request instances at each checkpoint. It estimates exposure to eviction under this workload. It cannot tell us how many writes a bounded implementation would repeat.

## Reproduce the comparisons

Run these commands from `product/` with Python 3.11 or newer, Node 22+ and Chrome. The Python checks use the standard library.

```sh
python3 -B decisions/check.py
npm ci --ignore-scripts
npm test
npm run test:browser
```

Each repository verifies the bundled measurements against the underlying detail pages. The raw replay runs where the corresponding archive is present. To check the original files stored in a companion repository, point `--also` at its root.

The `--write` flag updates the local measurement file after validation. Inspect the difference, then run `npm run record` to refresh file checksums. The browser suite checks controls, numerical outputs and return links at 320 and 1,280 pixels. Run `node decisions/browser.cjs --live` to repeat the selection tests on the public site.
