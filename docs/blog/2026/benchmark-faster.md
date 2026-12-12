---
title: "How do we know it actually got faster?"
date: 2026-12-07
order: 2
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "11 min read"
tags: [benchmarks, performance, engineering]
summary: "Why a clean-looking speedup turned up 17 steady regressions in a full 121-query re-check: paired comparisons, heavy-tailed noise, multiple comparisons, machine drift, and the regression gate we built around them."
translation: /zh/blog/2026/benchmark-faster
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "Why prefetch made our queries slower"
  link: /blog/2026/prefetch
next:
  text: "Giving a query a heart monitor"
  link: /blog/2026/query-heart-monitor
---

Remember the prefetch change from last time. Version 3 had a lovely T1 report card: none of its 5 queries got slower, DS78 was 3.2% faster and Q01 3.6% faster. Then it went to T2. Out of all 121 queries, 17 were slower in every one of 3 pairs. Q12 was 15.01% slower while its CPU went up by 0.2%.

So “faster” is a statistical claim. Textbooks have a tidy answer for this kind of question: means, variances, σ/√n, a t-test, all on one page. Unfortunately, almost every line on that page needs an asterisk on our test machine. In this post we'll take our regression gate apart in the same order each time: what the textbook says, what we actually measured, and why the two disagree. Spoiler: **every rule in the gate is there because something got past us once.**

## The rules, up front

- Cold reads: drop the page cache before every timed run, and check that the input files really have 0 resident bytes
- Alternate base and cand for 3 pairs and use the median of the paired Δ
- Wall time: a regression means more than 3% slower and more than 20 ms slower
- RSS: blocks a merge only above 1.10× and more than 64 MiB extra
- T1 runs a small set of relevant queries; T2 runs all 121, against a pinned baseline, plus 5 anchor queries to check whether the machine has drifted

## What does the textbook say?

Write the time of one run as t = μ + ε, where ε is noise with mean 0 and standard deviation σ. Comparing base and cand means comparing two μ's. The textbook tells you three things.

First, pair your runs. Within a pair, Δ = cand / base − 1. If the two runs are independent, Δ has a standard deviation of about √2·σ. The reason to alternate is in this line:

<div class="blog-formula">Var(C − B) = Var(C) + Var(B) − 2·Cov(C, B)</div>

Slow changes in the machine (temperature, background jobs and the like) land on both runs in a pair. That raises the covariance, and the subtraction cancels them.

Second, repeat. Averaging n runs shrinks the standard deviation to σ/√n. We take the median instead, which costs a little: the median of 3 normal samples has a standard deviation of about 0.67σ, against 0.58σ for the mean. In exchange, outliers stop mattering.

Third, draw a line. Say a single run has σ = 1%. One pair's Δ then has a standard deviation of about 1.41%, and a query that didn't change at all lands above 3% about 1.7% of the time. Take the median of 3 pairs and the standard deviation drops to about 0.95%, and under a normal approximation that probability falls to roughly 0.08% (Figure 1 simulates the cand / base ratio, which comes out slightly higher).

Easy enough so far? Now for reality.

## Reality 1: the noise has a tail

A normal distribution has thin tails: only 0.3% of it lies beyond 3σ on either side. Our timings weren't told. In the T2 run for v2 of an aggregation change, DS93's first pair had cand at 1,028.9 ms and base at 861.5 ms, a Δ of +19.43%. The next two pairs were +0.20% and +0.26%. The median of the three is +0.26%, perfectly clean. The mean is +6.6%, which is a regression.

The median's breakdown point is 50%. Any one of 3 pairs can go bad without moving the result, which is why we only ever report medians. Queries don't all have the same noise, either. We estimated σ for each query from every cold run we had and set its noise line at max(2%, 20 ms, 3σ). That widened the line for 48 of the 121 queries, with DS26 the widest at 13.2%. DS02 is bimodal, so it gets judged by the σ within a single mode (6.1 ms).

<BenchNoiseWidget>

Figure 1. A simulation, not a measurement; the parameters are illustrative. Each run's time = true value × (1 + σ·normal noise), with base and cand alternated. “Occasional spikes” gives every run a 3% chance of being 20% slower, loosely modeled on DS93 above. “False alarms per 121-query run” assumes the queries are independent and only applies the 3% line, not the 20 ms floor.

</BenchNoiseWidget>

Switch the noise to “occasional spikes” and watch: the single-pair false alarm rate jumps, while the median of 3 barely moves.

## Reality 2: below 20 ms, percentages don't mean much

The textbook assumes noise scales with the signal, so σ is a fixed percentage. Real noise looks more like a + b·t, with a chunk of absolute jitter that has nothing to do with how long the query runs. Take that same run, where total time moved by only +0.19% across 121 queries, close enough to a dry run. For the 13 queries under 0.2 seconds, a single run's Δ had a standard deviation of 4.24%. For the 56 queries over 1 second it was 0.66%. **For short queries, the percentage is mostly noise talking.**

Examples aren't hard to find. In that run DS84 was 11.78% slower, which comes to 11.4 ms. In an earlier aggregation change, DS21 was 6.9% slower (4.3 ms) and DS30 3.0% slower (5.1 ms). So the wall-time gate is an AND of two conditions: more than 3%, and more than 20 ms.

Memory works the same way. In that same change, DS20's peak RSS was 1.128×. That's over the 1.1× line, but it's only 46.1 MiB. A 3-pair re-check held steady at 1.130×, and we tracked it down to an aggregation operator opening too many partition tables on a small input. So the rule became “above 1.10× and more than 64 MiB extra.” That line has since caught a real one. In a later pre-aggregation change, DS59 got 10.77% faster while its RSS went from 833.4 MiB to 2,629.1 MiB (3.142×, +1,795.7 MiB). Faster, and not allowed in.

## Reality 3: 121 coin flips

That 0.08% from earlier looks safe enough. The trouble is that we compare 121 queries at once. This is the textbook's multiple comparisons problem: even at a 1% false alarm rate per query, the chance that at least one of 121 goes off is 1 − 0.99<sup>121</sup> ≈ 70%. Bonferroni's fix<sup class="cite"><a href="#ref-1">[1]</a></sup> is to divide each query's significance level by 121, at which point a query that really is 3% slower becomes very hard to catch.

Our compromise is a two-stage test. T2's first pass runs cand once per query: cheap, and loose. Any query over its own noise line is automatically promoted to 3 alternating pairs: expensive, and accurate. In the aggregation change's v2 run, only DS74 and DS93 were promoted, and they came back at +0.99% and +0.26%, both fine. Its first version was less lucky. Q16 was promoted and came back slower in all 3 pairs, base at 439.6 / 436.7 / 438.0 ms and cand at 466.5 / 481.5 / 488.6 ms. That's a median of +10.26%, with 9.51% more CPU. Not noise. The cause turned out to be aggregations with `COUNT(DISTINCT)` ending up with fewer partitions in the finalize phase. After the fix, v2 had Q16 at +0.22%.

There's a subtler trap: drawing the line after you've seen the data. One report said anything within “+3.3% or +42 ms” passed, but those two numbers happened to be the largest values in that very run, not a threshold anyone had agreed on. By the line we had actually agreed on (2% and 20 ms back then), Q13 was at +2.10% / +41.4 ms, with pairs of +2.10%, +2.33% and −0.27%. Right on the line. So we wrote the rule down first and then reran: 5 more pairs on the same machine, median of all 8. It came out at +1.05% and passed. Statisticians call this guarding against optional stopping. In plain terms, **you don't get to keep running until you like the answer.**

## Reality 4: T1 isn't a random sample

Testing a subset only works if the subset represents the whole: either you sample at random, or the effect is about the same everywhere. A code change's effect is never spread evenly over 121 queries. It piles up in one kind of query.

The prefetch change's v3 T1 was Q01, Q09, DS23, DS75 and DS78. They were picked because they should benefit, and all of them are fairly compute-heavy. None of the 17 regressions T2 found were among them. Most were pure I/O queries (Q12 used about 6.5 cores, its CPU barely moved, and it was 15.01% slower) or highly selective scans (Q06 keeps only 1.9% of its rows). Last time we covered why: the throttle had capped demand reads at 8 in flight. So the T1 set gained both kinds of query and v4's T1 grew to 12. This time it was stopped at T1: 6 queries more than 3% slower, Q09 by 13.75%.

<BenchGridWidget>

Figure 2. Measured data: the prefetch change's v3 T2 run over 121 queries. The first two rows are TPC-H Q01–Q22, the rest TPC-DS DS01–DS99. Color depth is the median Δ (capped at 10%), orange slower and blue faster; ▲ marks the 17 regressions. 49 queries were promoted to a 3-pair re-check in this run. The gate at the time was each query's own noise line (starting at 2%): 11 of the 17 were over 3%, the other 6 between 2.1% and 2.8%.

</BenchGridWidget>

## Reality 5: the machine changes on its own

Back to the textbook's first point: alternating pairs cancel slow drift in the machine. But running all 121 queries cold in 3 alternating pairs takes 15–20 minutes per PR. To speed things up, T2 now runs cand once against a baseline pinned earlier (the script calls this `single_vs_pinned`), which takes about 3.5 minutes.

The price is that the pairing is gone. The baseline was measured at some earlier point. If the machine has become 2% slower since then, that 2% lands, untouched, on every query's Δ, and running more times won't average it away. It isn't noise. It's bias. So every T2 run carries 5 anchor queries, Q09, DS04, DS23, DS75 and DS78, with base re-run on the spot and compared with the pinned value. If one drifts by more than 3%, the run is thrown out and redone, and cand doesn't get judged at all.

So far the anchors haven't fired. In one batched run all 5 were within ±0.7%. The closest call was the aggregation change's v2 run, with DS75 at +2.30%, which is not all that far from the line.

<BenchDriftWidget>

Figure 3. Measured starting point, simulated drift. The dots come from the aggregation change's v2 T2 run: each query's single cand run against the pinned baseline, and the anchors' measured drift in that run. The slider pretends the whole machine got this much slower (or faster) and applies it to every dot. Hollow dots are under 20 ms in absolute terms and don't count.

</BenchDriftWidget>

Give it a drag. With +3% of drift, 50 of the 121 queries would be flagged as regressions, while the anchors had already gone off at +1%.

The baseline needs care of its own. Every merged PR means pinning a new baseline from the new main, but we don't recompile. First we check that the merged main is byte-identical to the build we just tested in the execution engine and I/O code, then we pin that exact tested `.so` as the new baseline. A rebuild would add another variable, code layout for one, and we'd rather not give it the chance. By the same logic, if T1 skips LTO to save time, base and cand both have to be built that way.

## Afterword: the gate is a list of past mistakes

The gate wasn't designed in a day. The first regression line was “10% and 0.1 seconds.” It tightened to “2% and 20 ms,” then to a noise line per query, and the merge gate is now 3% and 20 ms. RSS started at 1.1×, and the 64 MiB only arrived after DS20. Each change came from a query that had caught us out.

Of course, 3% is still just a line, and something will always land near it. Once, a change measured 2.92% faster, where we'd agreed that 3% faster was worth a full 121-query run. That gap is invisible inside the noise of three pairs. All we could do was write the rule down first, run 3 more pairs so each order had 3, and decide on the median of all 6. It came out 2.53% faster, so no full run. Statistics doesn't give you certainty. It tells you how often you'll be wrong, and lets you choose in advance which way you'd rather be wrong. **Faster isn't a number. It's a distribution.** We're happy to argue about which of our rules are too loose and which are too strict.

End-to-end wall time and peak RSS tell us whether a query got slower, not where it stalled while it was running. Next time, in [Giving a query a heart monitor](/blog/2026/query-heart-monitor), we'll sample cumulative operator-edge counters over time so we can watch bytes move through a live plan — and catch a three-second single-threaded flatline that `EXPLAIN ANALYZE` hid completely.

---

## References

<ol class="blog-refs">
<li id="ref-1">O. J. Dunn. <i>Multiple Comparisons Among Means</i>. Journal of the American Statistical Association 56(293):52–64, 1961.</li>
<li id="ref-2">T. Kalibera, R. Jones. <i>Rigorous Benchmarking in Reasonable Time</i>. ISMM 2013.</li>
<li id="ref-3">T. Mytkowicz, A. Diwan, M. Hauswirth, P. F. Sweeney. <i>Producing Wrong Data Without Doing Anything Obviously Wrong!</i> ASPLOS 2009.</li>
</ol>
<p class="blog-foot">Test setup: Alibaba Cloud ecs.i4g.8xlarge (16 physical cores / 32 threads, local NVMe SSD, fio read ceiling ≈ 3.1 GB/s); 121 TPC-H + TPC-DS SF100 queries; cold reads, base/cand alternated in 3 pairs, median.</p>
