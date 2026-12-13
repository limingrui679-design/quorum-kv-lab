// Generated from product/validation/extension/results.json by views.py.
export default {
  "title": "Do periodic probes help with natural key reuse?",
  "answer": "On cluster 007’s original stream, periodic reads exposed 47.5% of missing writes versus 43.6% at the end. On its write-only slice the rates were 12.5% and 12.2%.",
  "metric": "Detectable single-write log omissions (%)",
  "unit": "%",
  "digits": 2,
  "method": "We ran 72 three-node clusters with 192 requests and 24 matched readbacks each. Twitter 015 supplies frequent writes and 007 supplies natural overwrites. A separate 007 slice retains writes in source order. Half the runs stopped the leader after request 96.",
  "boundary": "Each omission is an offline sensitivity test. The leader exits were real. The write-only slice filters reads and does not represent the original traffic mix.",
  "source": "Twitter cache traces · clusters 007 and 015",
  "sourceUrl": "https://github.com/twitter/cache-trace/tree/1c503676d6972d4394a360e09162149a6c00f516/samples/2020Mar",
  "key": "quorum",
  "tag": "72 cluster runs",
  "teaser": "Periodic reads caught ten more omitted writes on a trace with natural key reuse.",
  "action": "Inspect traces",
  "filter": "Measure",
  "code": "https://github.com/limingrui679-design/quorum-kv-lab/tree/main/product/validation/extension",
  "views": [
    {
      "name": "Omissions detected",
      "note": "Compare end and periodic reads in the same trace. Offline deletion tests count missing writes that a real recorded read would expose.",
      "rows": [
        [
          "015 original · end",
          12.7067,
          "146/1149 omissions · 4 overwrites · same result after leader exit"
        ],
        [
          "015 original · periodic",
          12.7067,
          "146/1149 omissions · 4 overwrites · same result after leader exit"
        ],
        [
          "007 original · end",
          43.62934,
          "113/259 omissions · 138 overwrites · same result after leader exit"
        ],
        [
          "007 original · periodic",
          47.49035,
          "123/259 omissions · 138 overwrites · same result after leader exit"
        ],
        [
          "007 writes · end",
          12.23958,
          "141/1152 omissions · 619 overwrites · same result after leader exit"
        ],
        [
          "007 writes · periodic",
          12.5,
          "144/1152 omissions · 619 overwrites · same result after leader exit"
        ]
      ],
      "metric": "Detectable single-write log omissions (%)",
      "unit": "%",
      "digits": 2
    },
    {
      "name": "Stable leader · Median",
      "note": "Timings come from the local three-node runs. A quorum check identifies omissions by replaying the observed versions.",
      "rows": [
        [
          "015 original · end",
          18.0129,
          "146/1149 log omissions detectable with 4 overwrites"
        ],
        [
          "015 original · periodic",
          18.1562,
          "146/1149 log omissions detectable with 4 overwrites"
        ],
        [
          "007 original · end",
          18.7407,
          "113/259 log omissions detectable with 138 overwrites"
        ],
        [
          "007 original · periodic",
          20.157,
          "123/259 log omissions detectable with 138 overwrites"
        ],
        [
          "007 writes · end",
          20.3054,
          "141/1152 log omissions detectable with 619 overwrites"
        ],
        [
          "007 writes · periodic",
          19.5706,
          "144/1152 log omissions detectable with 619 overwrites"
        ]
      ],
      "metric": "Median probe latency (ms)",
      "unit": " ms",
      "digits": 2
    },
    {
      "name": "Stable leader · 95th percentile",
      "note": "Timings come from the local three-node runs. A quorum check identifies omissions by replaying the observed versions.",
      "rows": [
        [
          "015 original · end",
          22.6092,
          "146/1149 log omissions detectable with 4 overwrites"
        ],
        [
          "015 original · periodic",
          23.0767,
          "146/1149 log omissions detectable with 4 overwrites"
        ],
        [
          "007 original · end",
          22.4526,
          "113/259 log omissions detectable with 138 overwrites"
        ],
        [
          "007 original · periodic",
          23.6998,
          "123/259 log omissions detectable with 138 overwrites"
        ],
        [
          "007 writes · end",
          23.1551,
          "141/1152 log omissions detectable with 619 overwrites"
        ],
        [
          "007 writes · periodic",
          23.0161,
          "144/1152 log omissions detectable with 619 overwrites"
        ]
      ],
      "metric": "95th percentile probe latency (ms)",
      "unit": " ms",
      "digits": 2
    },
    {
      "name": "Leader exit · Median",
      "note": "Timings come from the local three-node runs. A quorum check identifies omissions by replaying the observed versions.",
      "rows": [
        [
          "015 original · end",
          14.0164,
          "146/1149 log omissions detectable with 4 overwrites"
        ],
        [
          "015 original · periodic",
          15.9758,
          "146/1149 log omissions detectable with 4 overwrites"
        ],
        [
          "007 original · end",
          14.1311,
          "113/259 log omissions detectable with 138 overwrites"
        ],
        [
          "007 original · periodic",
          15.8066,
          "123/259 log omissions detectable with 138 overwrites"
        ],
        [
          "007 writes · end",
          14.8012,
          "141/1152 log omissions detectable with 619 overwrites"
        ],
        [
          "007 writes · periodic",
          16.6468,
          "144/1152 log omissions detectable with 619 overwrites"
        ]
      ],
      "metric": "Median probe latency (ms)",
      "unit": " ms",
      "digits": 2
    },
    {
      "name": "Leader exit · 95th percentile",
      "note": "Timings come from the local three-node runs. A quorum check identifies omissions by replaying the observed versions.",
      "rows": [
        [
          "015 original · end",
          17.1912,
          "146/1149 log omissions detectable with 4 overwrites"
        ],
        [
          "015 original · periodic",
          21.0811,
          "146/1149 log omissions detectable with 4 overwrites"
        ],
        [
          "007 original · end",
          15.9565,
          "113/259 log omissions detectable with 138 overwrites"
        ],
        [
          "007 original · periodic",
          22.7527,
          "123/259 log omissions detectable with 138 overwrites"
        ],
        [
          "007 writes · end",
          16.6707,
          "141/1152 log omissions detectable with 619 overwrites"
        ],
        [
          "007 writes · periodic",
          22.8643,
          "144/1152 log omissions detectable with 619 overwrites"
        ]
      ],
      "metric": "95th percentile probe latency (ms)",
      "unit": " ms",
      "digits": 2
    }
  ]
};
