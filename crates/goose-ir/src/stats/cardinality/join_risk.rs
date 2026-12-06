// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::stats::CardinalityEstimate;
use crate::stats::Estimate;
use crate::stats::Provenance;

/// Cost sensitivity to one unmeasured equality domain, independent of the
/// certified maximum number of result rows.
#[derive(Debug, Clone, Copy)]
pub struct JoinEstimate {
    pub assumed_domain: f64,
    uniform_rows: f64,
    pub capped_floor: Estimate<f64>,
    pub risk: f64,
    pub upper: Option<Estimate<u128>>,
}

impl JoinEstimate {
    pub const RISK_SOURCE: &'static str = "risk:unknown-key-multiplicity";
}

fn input_product(limits: [Option<f64>; 2]) -> Option<Estimate<u128>> {
    // RowEstimate already rounds integer upper bounds outwards. Keep the
    // resulting integer product exact; an unrepresentable certificate is absent.
    let integer = |n: f64| (n >= 0. && n < (u128::MAX as f64)).then(|| n.ceil() as u128);
    let a = integer(limits[0]?)?;
    let b = integer(limits[1]?)?;
    Some(Estimate::Upper {
        limit: a.checked_mul(b)?,
        source: Provenance::InputRowProduct,
    })
}

/// Two inputs with unmeasured equality keys. S is a costing prior for the
/// common domain: the smallest base in the equality class, optionally narrowed
/// by the supplied caps on both distinct counts. It need not bound either input's NDV.
/// Under a uniform prior on D = 1..S and uniform values conditional on D,
/// the expected match rate is sum(1/D)/S = H(S)/S. A certified product of
/// input row limits is an independent upper bound even for skewed data.
pub fn uncertain_join(
    left: CardinalityEstimate,
    right: CardinalityEstimate,
    class_size: f64,
    domains: [Option<Estimate<u64>>; 2],
    limits: [Option<f64>; 2],
) -> Option<JoinEstimate> {
    let measured = domains.map(|value| value.and_then(Estimate::point).map(|n| n.max(1) as f64));
    if measured.iter().all(Option::is_some) {
        return None;
    }
    let cap = domains[0]
        .and_then(Estimate::upper_bound)
        .zip(domains[1].and_then(Estimate::upper_bound))
        .map(|(l, r)| l.max(r));
    let size = cap
        .map_or(class_size, |n| class_size.min(n as f64))
        .round()
        .max(1.);
    // With one measured marginal K, a uniform join uses max(D,K) as its
    // denominator: the first min(K,S) terms have the same match rate.
    // A filter on a near-unique dimension can leave fewer rows than the
    // unfiltered key ceiling. Model containment in the surviving domain when
    // the opposite side supplies a point. The row estimate is only a cost.
    let filtered_domain = [left, right].into_iter().enumerate().find_map(|(i, rows)| {
        let other = measured[1 - i]?;
        let Estimate::Upper { limit, .. } = domains[i]? else {
            return None;
        };
        (rows.est_rows < rows.base_rows && rows.est_rows < limit as f64)
            .then(|| other.max(rows.est_rows).max(1.))
    });
    let match_rate = match (filtered_domain, measured.into_iter().flatten().next()) {
        (Some(ndv), _) => 1. / ndv,
        (_, None) => harmonic(size) / size,
        (_, Some(k)) if k >= size => 1. / k,
        (_, Some(k)) => (1. + harmonic(size) - harmonic(k)) / size,
    };
    let product = left.est_rows * right.est_rows;
    let base_domain = left.base_rows.min(right.base_rows).max(1.);
    let uniform_rows = product / base_domain;
    let capped_domain = cap
        .map_or(base_domain, |n| base_domain.min(n as f64))
        .max(1.);
    let upper = input_product(limits);
    let safe = |rows: f64| upper.map_or(rows, |bound| rows.min(bound.costing_value() as f64));
    let floor = safe(product / capped_domain);
    Some(JoinEstimate {
        assumed_domain: filtered_domain.unwrap_or(size),
        uniform_rows,
        capped_floor: Estimate::Point {
            value: floor,
            source: if capped_domain < base_domain {
                Provenance::KeyDomain
            } else {
                Provenance::UniformJoin
            },
        },
        risk: safe(product * match_rate.min(1.)).max(floor),
        upper,
    })
}

fn harmonic(size: f64) -> f64 {
    // Sum small domains exactly. At S > 32, the next Euler–Maclaurin term
    // 1/(120*S^4) contributes less than 3e-10 to the mean probability.
    if size <= 32. {
        (1..=size as u32).map(|d| 1. / f64::from(d)).sum()
    } else {
        size.ln() + std::f64::consts::EULER_GAMMA + 0.5 / size - 1. / (12. * size.powi(2))
    }
}

/// Price a subset under one uncertain key domain at a time. Without joint
/// statistics, multiplying their uncertainty factors would assume independent
/// fanouts. Take the highest of these alternative scenarios, in output rows.
pub fn price_join_uncertainty(point: f64, alternatives: impl Iterator<Item = JoinEstimate>) -> f64 {
    alternatives.fold(point, |largest, estimate| {
        if estimate.uniform_rows == 0. {
            largest
        } else {
            largest.max(point * (estimate.risk / estimate.uniform_rows))
        }
    })
}

#[cfg(test)]
mod uncertainty_tests {
    use super::*;

    #[test]
    fn uniform_domain_prior_is_the_mean_of_the_conditional_match_rates() {
        let rows = CardinalityEstimate {
            base_rows: 1024.,
            est_rows: 128.,
        };
        for n in [1u32, 2, 25, 33, 1024] {
            let expected = (1..=n).map(|d| 128. * 128. / f64::from(d)).sum::<f64>() / f64::from(n);
            let evidence =
                uncertain_join(rows, rows, f64::from(n), [None; 2], [Some(1024.); 2]).unwrap();
            assert!((evidence.risk - expected).abs() < expected * 2e-8);
            assert_eq!(evidence.capped_floor.costing_value(), 16.);
            assert_eq!(evidence.upper.unwrap().costing_value(), 1024 * 1024);
        }
    }

    #[test]
    fn filtered_key_cost_preserves_the_certified_input_product() {
        let fact = CardinalityEstimate {
            base_rows: 10_000.,
            est_rows: 10_000.,
        };
        let dim = CardinalityEstimate {
            base_rows: 1_000.,
            est_rows: 60.,
        };
        let known = Some(Estimate::Point {
            value: 200,
            source: Provenance::Catalog,
        });
        let cap = Some(Estimate::Upper {
            limit: 1_000,
            source: Provenance::ParquetFooter,
        });
        for (a, b, evidence) in [(fact, dim, [known, cap]), (dim, fact, [cap, known])] {
            let priced = uncertain_join(
                a,
                b,
                1_000.,
                evidence,
                [Some(a.base_rows), Some(b.base_rows)],
            )
            .unwrap();
            assert_eq!(priced.assumed_domain, 200.);
            assert_eq!(priced.risk, 3_000.);
            assert_eq!(priced.upper.unwrap().upper_bound(), Some(10_000_000));
        }
        let unknown = uncertain_join(fact, dim, 1_000., [known, None], [None; 2]).unwrap();
        assert_eq!(unknown.assumed_domain, 1_000.);
    }

    #[test]
    fn missing_domains_and_certificates_are_independent() {
        let rows = CardinalityEstimate {
            base_rows: 100.,
            est_rows: 50.,
        };
        let bound = |limit| {
            Some(Estimate::Upper {
                limit,
                source: Provenance::LiteralDomain,
            })
        };
        let unknown = uncertain_join(rows, rows, 100., [None; 2], [None; 2]).unwrap();
        let one_cap = uncertain_join(rows, rows, 100., [bound(3), None], [None; 2]).unwrap();
        assert_eq!(one_cap.risk, unknown.risk);
        assert!(one_cap.upper.is_none());
        let both = uncertain_join(
            rows,
            rows,
            100.,
            [bound(3), bound(5)],
            [Some((1u64 << 62) as f64); 2],
        )
        .unwrap();
        assert_eq!(both.capped_floor.costing_value(), 500.);
        assert!(both.risk > one_cap.risk);
        assert_eq!(both.upper.unwrap().costing_value(), 1u128 << 124);
        let loose = uncertain_join(rows, rows, 100., [bound(256); 2], [None; 2]).unwrap();
        assert_eq!(loose.capped_floor, unknown.capped_floor);
        assert_eq!(input_product([Some(2f64.powi(64)); 2]), None);
        let point = Estimate::Point {
            value: 7,
            source: Provenance::Catalog,
        };
        let partial = uncertain_join(rows, rows, 25., [Some(point), None], [None; 2]).unwrap();
        let expected = (1..=25).map(|d| 2500. / f64::from(d.max(7))).sum::<f64>() / 25.;
        assert!((partial.risk - expected).abs() < 1e-8);
        assert!(uncertain_join(rows, rows, 100., [Some(point); 2], [None; 2]).is_none());
        let empty = uncertain_join(rows, rows, 100., [None; 2], [Some(0.), Some(100.)]).unwrap();
        assert_eq!((empty.risk, empty.capped_floor.costing_value()), (0., 0.));
    }
}
