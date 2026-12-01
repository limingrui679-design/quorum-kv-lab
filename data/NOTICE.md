# Workload attribution

The four CSV files are derived from Twitter's March 2020 anonymized cache samples.
The original authors are Juncheng Yang, Yao Yue and K. V. Rashmi. The publisher
provides the traces and documentation under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
The same license applies to the derived workload files. Keys are rehashed, reads
and writes map to a persistent register, and the values are deterministic local
fixtures. The original data are available at [twitter/cache-trace](https://github.com/twitter/cache-trace/tree/1c503676d6972d4394a360e09162149a6c00f516/samples/2020Mar).
Their [OSDI paper](https://www.usenix.org/conference/osdi20/presentation/yang) describes collection and workload selection.
