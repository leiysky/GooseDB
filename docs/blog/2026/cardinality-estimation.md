---
title: "Cardinality estimation: the annoying part of join ordering"
date: 2026-12-07
order: 4
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "12 min read"
tags: [optimizer, storage, performance]
summary: "Same TPC-H Q05 Parquet files, 4,000× apart estimates across entry points: classic independence and containment assumptions, error propagation in join trees, and lakehouse stats."
translation: /zh/blog/2026/cardinality-estimation
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "Giving a query a heart monitor"
  link: /blog/2026/query-heart-monitor
next:
  text: "One core out of sixteen: who is running?"
  link: /blog/2026/thread-heat
---

We ran TPC-H Q05 over the same SF10 Parquet files through three entry points: a mounted catalog, a direct Parquet read, and Iceberg on top. The first two joined orders first and returned the answer like nothing happened. The Iceberg path joined customer to supplier by nation first and ran into the disk guard without producing a single row. In a separate rerun, its 8 Grace partitions had written 6.4 GB by the time we cancelled it.

The whole difference comes down to one number: how many rows does customer ⋈ supplier produce? Iceberg said 1.5 million. Parquet said 1.5 billion. The answer is 5,999,974,575, call it 6 billion. Same tables, same question, and the estimates are 4,000× apart.

If you work on optimizers, this will feel familiar. The formula is right and the DP is right, so what went wrong? This post covers the classic estimation assumptions, how errors multiply up a join tree, where exactly Q05 fell over, and which statistics a lake format will actually give you.

## What the textbook says

Join ordering is probably the most theoretically satisfying corner of an optimizer. System R (Selinger 1979<sup class="cite"><a href="#ref-1">[1]</a></sup>) enumerates left-deep trees with DP; DPccp (Moerkotte & Neumann 2006<sup class="cite"><a href="#ref-2">[2]</a></sup>) enumerates only connected subgraphs and their connected complements, and finds the exact optimum over the bushy, cross-product-free space. The catch is in the word "optimum": it's optimal with respect to the cost model, and the cost model's main input is the cardinality of every subset. **The DP never makes a mistake. It just optimizes your wrong inputs very faithfully.**

So where do the cardinalities come from? The classic formula, with V meaning NDV (number of distinct values):

<div class="blog-formula">|R ⋈<sub>a=b</sub> S| = |R| · |S| / max(V(R,a), V(S,b))</div>

Three assumptions hold it up:

- Uniformity: every value occurs equally often, so each value's frequency is |R| / V
- Independence: columns and predicates are uncorrelated, so conjunct selectivities multiply
- Containment: every value on the side with fewer distinct values also exists on the other side, so each row matches with probability 1 / max(V)

For a PK-FK join the formula collapses to the FK side's row count and is rarely wrong. The trouble is M:N, where neither side is a key: the true size is Σ<sub>k</sub> c<sub>k</sub>·s<sub>k</sub> (per-key frequencies multiplied, then summed), which uniformity squeezes into |R||S|/V. Each row matches |S|/V rows on the other side on average; we call that ratio the fanout.

Q05's `c_nationkey = s_nationkey` is exactly this kind of join. SF10 has 1.5 million customers, 100 thousand suppliers and 25 nations, so the fanout is 100,000 / 25 = 4,000, and 1.5M × 4,000 = 6 billion. TPC-H spreads rows across nations very evenly, so this lands within one part in a hundred thousand of the true 5,999,974,575. Easy enough so far? It is, as long as you know V.

Let's try it. Below is Q05's skeleton: four tables, three PK-FK edges, plus an M:N nation edge. The optimizer picks the cross-product-free left-deep order with the smallest C<sub>out</sub> (sum of intermediate result sizes).

<CardJoinOrderWidget>

Figure 1. An illustrative model, not a measurement. Table sizes are SF10 row counts and the data is uniform; the estimation rules are GooseDB's: without NDV, max(|C|,|S|); with NDV, the M:N fanout, which "cap" limits to 1000. Without date statistics the filter gets the default selectivity 0.33. ρ is the correlation between the two join predicates: at ρ=0 a lineitem's customer and supplier share a nation with probability 1/NDV, at ρ=1 always. Left-deep only. Orange outline is the estimate, blue fill is the truth, q is the ratio between them.

</CardJoinOrderWidget>

A few things to notice:

- With no NDV, the default rule effectively assumes supplier's side of the key is unique, which is the most optimistic guess an M:N join can get. C⋈S looks like 1.5 million rows, the DP sensibly does it first, and the real cost is over a thousand times higher
- With NDV but a 1000× fanout cap, the estimate is 1.5 billion: 4× short, and still enough to push this join to the end
- Push ρ up and the last step's underestimate grows: two correlated equality predicates get multiplied as if independent

## Errors multiply

First, a ruler. We measure an estimate by its q-error<sup class="cite"><a href="#ref-5">[5]</a></sup>: q = max(est/actual, actual/est). It's symmetric, never below 1, and only cares how many times off you are, not in which direction.

A k-way join estimate is the product of base cardinalities and per-edge selectivities. Take logs and the errors add. With random signs, the log error is a random walk and grows roughly like √k. With agreeing signs, the total is q<sup>k</sup>: exponential. Agreeing is, unfortunately, the usual case, because independence applied to positively correlated predicates almost always underestimates. Ioannidis and Christodoulakis showed in 1991<sup class="cite"><a href="#ref-3">[3]</a></sup> that join-size errors propagate exponentially with the number of joins, and Leis et al. ("How Good Are Query Optimizers, Really?", VLDB 2015)<sup class="cite"><a href="#ref-4">[4]</a></sup> measured it on real data: the more joins, the more systematically low the estimates.

<CardQErrorWidget>

Figure 2. A simulation, not a measurement. Dashed orange: every join is off by the full q in the same direction, total q<sup>k</sup>. Blue line and band: each join's log error is independent and uniform on [−ln q, ln q]; median and p50–p90 over 4,000 paths.

</CardQErrorWidget>

Our own numbers cooperate nicely. At SF100, Q19's filtered lineitem was estimated at 1.06 rows against 12,858,436, about 12 million× under: three predicates multiplied under independence, and two of those columns had wrong NDVs to begin with. `l_shipmode` has 7 values, but the NDVs of 4,884 row groups were added up to 7 × 4,884, turning a 1/7 selectivity into one in thirty-four thousand. **NDVs don't add.** That will come back.

Here's a less intuitive one. Q05 returns 5 rows, yet its Sort was estimated at 1.91 billion, because the aggregate inherited the join's row count with no bound. On the Iceberg path with full statistics, the final q-error was 382 million×, about 16,000× worse than the Parquet path's 23,893×. The better your subsets, the further you fall when nothing caps the top. The fix is unglamorous: groups can't outnumber the product of the grouping keys' NDVs, and `n_name` can't exceed nation's 25 rows. Add that provable bound and the final q-error is at most 5.

## What actually happened to Q05

On the Iceberg path, all six join edges had no NDV (manifests simply don't carry one), so only the default rule was left: max(|C|,|S|), 1.5 million, q-error about 4,000. The orders date filter got the default selectivity 0.33 as well: 15M × 0.33 = 4.95 million, against an actual 2,275,919.

The Parquet path did have NDV = 25, but the fanout was capped at 1000: 1.5M × min(4,000, 1000) = 1.5 billion, a q-error of exactly 4.00. The cap isn't arbitrary. Multiply two unreliable NDVs and the estimate can end up somewhere absurd; 1000 is a guard rail for fanouts nobody has evidence for.

So the fix came in two parts:

- Get the statistics. If an Iceberg table has a Puffin statistics file, read its theta sketch as the NDV. On the same snapshot, both the table property and the decoded Puffin blob give NDV = 25. The date filter now uses the manifest's lower/upper bounds and estimates 2,275,561 against 2,275,919
- Lift the cap only for inputs with evidence: both NDVs must be Exact or Sketch, above zero, with overlapping value ranges. Filtered inputs, NULL-padded inputs, or inputs with derived domains keep the cap

<CardQ05Widget>

Figure 3. Measured, TPC-H SF10. The blue line is the actual row count; the dashed line is the provable upper bound from the product of input rows (150 billion). The mask numbers subsets of Q05's six tables, with customer, orders, lineitem, supplier, nation and region at bits 0 to 5: mask=9 is customer + supplier, and mask=57 adds nation, region and the ASIA filter. The two mask=57 bars are risk prices (next section), used for ranking, not as row counts.

</CardQ05Widget>

With that change in, the C⋈S estimate went from 1.5 billion to 6 billion, a q-error of 1.000004. Then we diffed the physical plans for three entry points × 22 queries at SF10. **All 66 trees were byte-for-byte identical.** The estimate got 4× better and not a single plan moved.

That's because Q05's plan had already been fixed by an earlier change, one that didn't read a single new statistic.

## When you don't know, assume it's expensive

On Iceberg, missing NDV is the normal case, so "just add the NDV" isn't a fix. We gave ourselves one rule instead: **missing statistics must never make an estimate more optimistic.**

The first attempt was shaped exactly like Q05 and came back from review as a special case, not a principle. The risk estimate ended up in the goose_ir statistics layer as the single fallback for a missing key_domain; join search only reads the result.

The model: when NDV is unknown, take the shared domain size S to be the row count of the smallest input in the equivalence class (in Q05, nation's 25 rows), and treat every NDV from 1 to S as equally likely. Given NDV = D, uniformity gives a match rate of 1/D, so the expected match rate is:

<div class="blog-formula">E[1/D] = (1/S) · Σ<sub>D=1..S</sub> 1/D = H(S) / S ≈ (ln S + γ) / S</div>

H(S) is the harmonic number. One detail deserves a second look: by Jensen's inequality, E[1/D] ≥ 1/E[D], so averaging the selectivity is inherently more conservative than guessing an average NDV and plugging it in, which is the direction we want. With one side measured at NDV = K, the rate becomes (1 + H(S) − H(K)) / S. With several unknown domains, each is priced separately and the largest wins; multiplying them would be the independence assumption again.

Every subset now carries three numbers, each with its own job:

- Point estimate: what the default rule says; used only for costing
- Risk price: `risk:unknown-key-multiplicity`; used only for ranking, never passed off as a row count
- Upper bound: only if provable, such as the product of input rows (150 billion for C⋈S). Only exact values and bounds may be used for pruning

On the original Iceberg snapshot with no NDV at all, Q05 now picks customer → orders → lineitem → supplier, with supplier last, checking supplier key and nation together. Spill went from 6.4 GB to zero, EXPLAIN ANALYZE recorded 398 ms, and all five rows matched the reference answer.

After lifting the cap fixed the point estimate, the ASIA subset (mask=57), which still lacks key multiplicity, saw its risk price go from 685 million to 2.74 billion against an actual 1.203 billion: from 1.76× under to 2.28× over. We kept it; a risk price ought to lean expensive. It's the robust-optimization idea (Babcock & Chaudhuri 2005, for one): don't pick the plan that's cheapest in expectation, pick the one that doesn't blow up.

## What statistics does a lake actually give you?

That's the theory. In practice there are three sources, each one short of what you want:

- Parquet footer<sup class="cite"><a href="#ref-7">[7]</a></sup>: per row group, per column min/max, null count, and an optional distinct count. NDVs don't add, so the point estimate is the largest row-group NDV (summed only when row groups have disjoint ranges), the upper bound is min(Σ, rows), and only a single row group gives an exact value. After this change, the median q-error over 210 operators at SF100 fell from 7.00 to 2.67, and Q21's first join went from about 540× under to 8.86×
- Iceberg manifest: per-file, per-column lower/upper bounds and counts, no NDV. Good for range predicates, no help for joins
- Puffin<sup class="cite"><a href="#ref-6">[6]</a></sup>: Iceberg's statistics file, whose standard blob type is `apache-datasketches-theta-v1`. Theta sketches, like HLL<sup class="cite"><a href="#ref-8">[8]</a></sup><sup class="cite"><a href="#ref-9">[9]</a></sup>, are mergeable (HLL takes a register-wise max, theta a union), so you write per file and merge on read, sidestepping "NDVs don't add". Theta also does intersections, so one day we could test whether containment even holds

Two engineering rules, both learned by getting it wrong in review first:

- No IO during planning. The first version read Puffin as soon as a table was opened (up to 8 MiB per blob), and `column_stats`, called from the cost function, could read manifests on demand, so the DP could issue IO mid-search. Now statistics are prepared once per snapshot before join enumeration, cached in a `OnceLock`, only for tables the query references; 64 further estimates issue zero new reads. First-time preparation takes 36–41 ms locally; object storage hadn't been measured at the time
- The trace transcribes; it doesn't re-derive. The first trace recomputed provenance at print time, and at least once it showed the real NDV while the plan had been priced with the default. Now the estimator returns the `Estimate` and provenance it actually used (exact / stats / bound / sketch / default), and EXPLAIN just prints it

## What did we learn?

The DP is exact; its inputs aren't. Looking back at Q05, what decided the plan wasn't how precise we were when we knew, but what we did when we didn't. Lifting the cap made the estimate 4× better and moved none of 66 plans; risk pricing read no new statistics and took Q05 from 6.4 GB of spill to none.

Better estimates aren't automatically good news either: when Iceberg first got statistics, Q08 switched plans and got 4.9% slower, because the cost model hadn't caught up. So we now think of a cardinality as something with a provenance. Point, bound, or risk? Footer, sketch, or default rule? That's worth more than the number itself.

## Afterword: the next number

So far this is all single-node, where a bad cardinality costs a few GB of spill. Once the distributed numbers are in, the same bad cardinality decides something else: whether a step shuffles, broadcasts the smaller side, or leaves the data where it is. Then the bill isn't paid on local disk anymore. That's next time.

---

## References

<ol class="blog-refs">
<li id="ref-1">P. G. Selinger, M. M. Astrahan, D. D. Chamberlin, R. A. Lorie, T. G. Price. <i>Access Path Selection in a Relational Database Management System</i>. SIGMOD 1979.</li>
<li id="ref-2">G. Moerkotte, T. Neumann. <i>Analysis of Two Existing and One New Dynamic Programming Algorithm for the Generation of Optimal Bushy Join Trees without Cross Products</i>. VLDB 2006.</li>
<li id="ref-3">Y. E. Ioannidis, S. Christodoulakis. <i>On the Propagation of Errors in the Size of Join Results</i>. SIGMOD 1991.</li>
<li id="ref-4">V. Leis, A. Gubichev, A. Mirchev, P. Boncz, A. Kemper, T. Neumann. <i>How Good Are Query Optimizers, Really?</i> PVLDB 9(3):204–215, 2015.</li>
<li id="ref-5">G. Moerkotte, T. Neumann, G. Steidl. <i>Preventing Bad Plans by Bounding the Impact of Cardinality Estimation Errors</i>. PVLDB 2(1):982–993, 2009.</li>
<li id="ref-6">Apache Iceberg. <i>Puffin file format</i>. <a href="https://iceberg.apache.org/puffin-spec/">iceberg.apache.org/puffin-spec</a></li>
<li id="ref-7">Apache Parquet. <i>File format and statistics</i>. <a href="https://parquet.apache.org/docs/file-format/">parquet.apache.org/docs/file-format</a></li>
<li id="ref-8">P. Flajolet, É. Fusy, O. Gandouet, F. Meunier. <i>HyperLogLog: the analysis of a near-optimal cardinality estimation algorithm</i>. AofA 2007.</li>
<li id="ref-9">A. Dasgupta, K. J. Lang, L. Rhodes, J. Thaler. <i>A Framework for Estimating Stream Expression Cardinalities</i>. ICDT 2016.</li>
</ol>
<p class="blog-foot">Data: TPC-H SF10 (Q05), the same Parquet files read through a mounted catalog, a direct Parquet read and Iceberg (one snapshot per table); 8 threads, 1,536 MiB query memory. The Q19, Q21 and row-group NDV numbers are from SF100. Figures 1 and 2 are an illustrative model and a simulation; Figure 3 is measured.</p>
