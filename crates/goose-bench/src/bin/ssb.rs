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

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use fastant::Instant;
use goose_bench::BenchError;
use goose_bench::next_arg;
use goose_bench::parse_next_arg;
use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::metrics::ExecutionProfile;
use goose_exec::metrics::ExecutionProfileNode;
use goose_io::CoalesceOptions;
use goose_io::ObjectStore;
use goose_io::ObjectStoreMetricsSnapshot;
use goose_io::ObjectStoreScanMode;
use goose_io::ObjectStoreScanOptions;
use goose_io::ParquetTableSource;
use goose_io::SimulatedObjectStore;
use goose_io::SimulatedObjectStoreConfig;
use goose_io::StreamingParquetWriter;
use goose_io::TableSource;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::civil_from_days;
use goose_ir::days_from_civil;
use goose_test_utils::fixtures::SplitMixRng as FastRng;
use goose_test_utils::fixtures::concat_batches_to_rows;
use goose_test_utils::fixtures::i32_col;
use goose_test_utils::fixtures::i64_col;
use goose_test_utils::fixtures::str_col;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::StringViewBuilder;
use serde::Serialize;

const REGIONS_NATIONS: [(&str, [&str; 5]); 5] = [
    (
        "AFRICA",
        ["ALGERIA", "ETHIOPIA", "KENYA", "MOROCCO", "MOZAMBIQUE"],
    ),
    (
        "AMERICA",
        ["ARGENTINA", "BRAZIL", "CANADA", "PERU", "UNITED STATES"],
    ),
    ("ASIA", ["CHINA", "INDIA", "INDONESIA", "JAPAN", "VIETNAM"]),
    (
        "EUROPE",
        ["FRANCE", "GERMANY", "ROMANIA", "RUSSIA", "UNITED KINGDOM"],
    ),
    (
        "MIDDLE EAST",
        ["EGYPT", "IRAN", "IRAQ", "JORDAN", "SAUDI ARABIA"],
    ),
];

const MONTHS_FULL: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];

const MONTHS_SHORT: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

const WEEKDAYS: [&str; 7] = [
    "Sunday",
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
];

const COLORS: [&str; 10] = [
    "almond",
    "antique",
    "aquamarine",
    "azure",
    "beige",
    "bisque",
    "black",
    "blanched",
    "blue",
    "blush",
];

const TYPES: [&str; 6] = [
    "STANDARD ANODIZED TIN",
    "SMALL PLATED COPPER",
    "MEDIUM BURNISHED STEEL",
    "LARGE POLISHED BRASS",
    "ECONOMY BRUSHED NICKEL",
    "PROMO POLISHED STEEL",
];

const CONTAINERS: [&str; 8] = [
    "SM CASE", "SM BOX", "SM PACK", "SM PKG", "LG CASE", "LG BOX", "LG PACK", "MED BAG",
];

const PRIORITIES: [&str; 5] = ["1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW"];

const SHIPMODES: [&str; 7] = ["REG AIR", "AIR", "RAIL", "SHIP", "TRUCK", "MAIL", "FOB"];
const MKTSEGMENTS: [&str; 5] = [
    "AUTOMOBILE",
    "BUILDING",
    "FURNITURE",
    "MACHINERY",
    "HOUSEHOLD",
];

fn format_city(nation: &str, digit: usize) -> String {
    let prefix = &nation[..nation.len().min(9)];
    format!("{prefix:<9}{digit}")
}

fn ddate_schema() -> Schema {
    Schema::new(vec![
        Field::new("d_datekey", DataType::Int32, false),
        Field::new("d_date", DataType::Utf8, false),
        Field::new("d_dayofweek", DataType::Utf8, false),
        Field::new("d_month", DataType::Utf8, false),
        Field::new("d_year", DataType::Int32, false),
        Field::new("d_yearmonthnum", DataType::Int32, false),
        Field::new("d_yearmonth", DataType::Utf8, false),
        Field::new("d_daynuminmonth", DataType::Int32, false),
        Field::new("d_daynuminyear", DataType::Int32, false),
        Field::new("d_monthnuminyear", DataType::Int32, false),
        Field::new("d_weeknuminyear", DataType::Int32, false),
        Field::new("d_sellingseason", DataType::Utf8, false),
        Field::new("d_lastdayinweekfl", DataType::Int32, false),
        Field::new("d_lastdayinmonthfl", DataType::Int32, false),
        Field::new("d_holidayfl", DataType::Int32, false),
        Field::new("d_weekdayfl", DataType::Int32, false),
    ])
}

fn customer_schema() -> Schema {
    Schema::new(vec![
        Field::new("c_custkey", DataType::Int64, false),
        Field::new("c_name", DataType::Utf8, false),
        Field::new("c_address", DataType::Utf8, false),
        Field::new("c_city", DataType::Utf8, false),
        Field::new("c_nation", DataType::Utf8, false),
        Field::new("c_region", DataType::Utf8, false),
        Field::new("c_phone", DataType::Utf8, false),
        Field::new("c_mktsegment", DataType::Utf8, false),
    ])
}

fn supplier_schema() -> Schema {
    Schema::new(vec![
        Field::new("s_suppkey", DataType::Int64, false),
        Field::new("s_name", DataType::Utf8, false),
        Field::new("s_address", DataType::Utf8, false),
        Field::new("s_city", DataType::Utf8, false),
        Field::new("s_nation", DataType::Utf8, false),
        Field::new("s_region", DataType::Utf8, false),
        Field::new("s_phone", DataType::Utf8, false),
    ])
}

fn part_schema() -> Schema {
    Schema::new(vec![
        Field::new("p_partkey", DataType::Int64, false),
        Field::new("p_name", DataType::Utf8, false),
        Field::new("p_mfgr", DataType::Utf8, false),
        Field::new("p_category", DataType::Utf8, false),
        Field::new("p_brand1", DataType::Utf8, false),
        Field::new("p_color", DataType::Utf8, false),
        Field::new("p_type", DataType::Utf8, false),
        Field::new("p_size", DataType::Int32, false),
        Field::new("p_container", DataType::Utf8, false),
    ])
}

fn lineorder_schema() -> Schema {
    Schema::new(vec![
        Field::new("lo_orderkey", DataType::Int64, false),
        Field::new("lo_linenumber", DataType::Int32, false),
        Field::new("lo_custkey", DataType::Int64, false),
        Field::new("lo_partkey", DataType::Int64, false),
        Field::new("lo_suppkey", DataType::Int64, false),
        Field::new("lo_orderdate", DataType::Int32, false),
        Field::new("lo_orderpriority", DataType::Utf8, false),
        Field::new("lo_shippriority", DataType::Int32, false),
        Field::new("lo_quantity", DataType::Int64, false),
        Field::new("lo_extendedprice", DataType::Int64, false),
        Field::new("lo_ordtotalprice", DataType::Int64, false),
        Field::new("lo_discount", DataType::Int64, false),
        Field::new("lo_revenue", DataType::Int64, false),
        Field::new("lo_supplycost", DataType::Int64, false),
        Field::new("lo_tax", DataType::Int64, false),
        Field::new("lo_commitdate", DataType::Int32, false),
        Field::new("lo_shipmode", DataType::Utf8, false),
    ])
}

type DaysByYear = [Vec<(i32, usize)>; 7];

fn generate_ddate() -> (RowVector, DaysByYear, Vec<i32>) {
    let start_day = days_from_civil(1992, 1, 1);
    let end_day = days_from_civil(1998, 12, 31);
    let total = (end_day - start_day + 1) as usize;

    let mut d_datekey = MutableBuffer::<i32>::with_capacity(total);
    let mut d_date = StringViewBuilder::with_capacity(total);
    let mut d_dayofweek = StringViewBuilder::with_capacity(total);
    let mut d_month = StringViewBuilder::with_capacity(total);
    let mut d_year = MutableBuffer::<i32>::with_capacity(total);
    let mut d_yearmonthnum = MutableBuffer::<i32>::with_capacity(total);
    let mut d_yearmonth = StringViewBuilder::with_capacity(total);
    let mut d_daynuminmonth = MutableBuffer::<i32>::with_capacity(total);
    let mut d_daynuminyear = MutableBuffer::<i32>::with_capacity(total);
    let mut d_monthnuminyear = MutableBuffer::<i32>::with_capacity(total);
    let mut d_weeknuminyear = MutableBuffer::<i32>::with_capacity(total);
    let mut d_sellingseason = StringViewBuilder::with_capacity(total);
    let mut d_lastdayinweekfl = MutableBuffer::<i32>::with_capacity(total);
    let mut d_lastdayinmonthfl = MutableBuffer::<i32>::with_capacity(total);
    let mut d_holidayfl = MutableBuffer::<i32>::with_capacity(total);
    let mut d_weekdayfl = MutableBuffer::<i32>::with_capacity(total);

    let mut days_by_year: DaysByYear = Default::default();
    let mut all_datekeys = Vec::with_capacity(total);

    for d in start_day..=end_day {
        let (year, month, day) = civil_from_days(d);
        let year_start = days_from_civil(year, 1, 1);
        let doy = d - year_start + 1;
        let week = (doy - 1) / 7 + 1;
        let dow_idx = (d + 4).rem_euclid(7) as usize; // 1970-01-01 is Thursday (4)
        let datekey = year * 10000 + (month as i32) * 100 + (day as i32);
        let ym_num = year * 100 + (month as i32);

        let month_full = MONTHS_FULL[(month - 1) as usize];
        let month_short = MONTHS_SHORT[(month - 1) as usize];
        let season = match month {
            12 | 1 | 2 => "Winter",
            3..=5 => "Spring",
            6..=8 => "Summer",
            _ => "Fall",
        };
        let (next_y, next_m, _) = civil_from_days(d + 1);
        let last_in_month = i32::from(next_m != month || next_y != year);
        let last_in_week = i32::from(dow_idx == 6);
        let weekday_fl = i32::from((1..=5).contains(&dow_idx));
        let holiday_fl = i32::from((month == 1 && day == 1) || (month == 12 && day == 25));

        d_datekey.push(datekey);
        d_date.append_str(&format!("{month_full} {day}, {year}"));
        d_dayofweek.append_str(WEEKDAYS[dow_idx]);
        d_month.append_str(month_full);
        d_year.push(year);
        d_yearmonthnum.push(ym_num);
        d_yearmonth.append_str(&format!("{month_short}{year}"));
        d_daynuminmonth.push(day as i32);
        d_daynuminyear.push(doy);
        d_monthnuminyear.push(month as i32);
        d_weeknuminyear.push(week);
        d_sellingseason.append_str(season);
        d_lastdayinweekfl.push(last_in_week);
        d_lastdayinmonthfl.push(last_in_month);
        d_holidayfl.push(holiday_fl);
        d_weekdayfl.push(weekday_fl);

        let global_idx = all_datekeys.len();
        days_by_year[(year - 1992) as usize].push((datekey, global_idx));
        all_datekeys.push(datekey);
    }

    let rv = RowVector::new_with_rows(
        Arc::new(ddate_schema()),
        vec![
            i32_col(d_datekey),
            str_col(d_date),
            str_col(d_dayofweek),
            str_col(d_month),
            i32_col(d_year),
            i32_col(d_yearmonthnum),
            str_col(d_yearmonth),
            i32_col(d_daynuminmonth),
            i32_col(d_daynuminyear),
            i32_col(d_monthnuminyear),
            i32_col(d_weeknuminyear),
            str_col(d_sellingseason),
            i32_col(d_lastdayinweekfl),
            i32_col(d_lastdayinmonthfl),
            i32_col(d_holidayfl),
            i32_col(d_weekdayfl),
        ],
        total,
    )
    .expect("ddate batch");

    (rv, days_by_year, all_datekeys)
}

fn stream_customer_parquet_range(
    path: &Path,
    start_row: usize,
    end_row: usize,
    chunk_size: usize,
    rng_seed: u64,
) -> exn::Result<(), BenchError> {
    let schema = Arc::new(customer_schema());
    let mut writer =
        StreamingParquetWriter::new(path, &schema, chunk_size).map_err(BenchError::from_io)?;
    let mut rng = FastRng::new(rng_seed);
    let step = chunk_size.max(1);
    let mut start = start_row;

    while start < end_row {
        let len = (end_row - start).min(step);
        let mut c_custkey = MutableBuffer::<i64>::with_capacity(len);
        let mut c_name = StringViewBuilder::with_capacity(len);
        let mut c_address = StringViewBuilder::with_capacity(len);
        let mut c_city = StringViewBuilder::with_capacity(len);
        let mut c_nation = StringViewBuilder::with_capacity(len);
        let mut c_region = StringViewBuilder::with_capacity(len);
        let mut c_phone = StringViewBuilder::with_capacity(len);
        let mut c_mktsegment = StringViewBuilder::with_capacity(len);

        for offset in 0..len {
            let i = start + offset;
            let key = (i + 1) as i64;
            let city_slot = i % 250;
            let region_idx = city_slot / 50;
            let nation_idx = (city_slot / 10) % 5;
            let digit = city_slot % 10;
            let (region, nations) = REGIONS_NATIONS[region_idx];
            let nation = nations[nation_idx];
            let city = format_city(nation, digit);

            c_custkey.push(key);
            c_name.append_str(&format!("Customer#{key:09}"));
            c_address.append_str(&format!("Addr-{}", rng.next_u64() % 1_000_000));
            c_city.append_str(&city);
            c_nation.append_str(nation);
            c_region.append_str(region);
            c_phone.append_str(&format!(
                "{:02}-{:03}-{:03}-{:04}",
                10 + region_idx * 5 + nation_idx,
                rng.gen_range(100, 999),
                rng.gen_range(100, 999),
                rng.gen_range(1000, 9999)
            ));
            c_mktsegment.append_str(MKTSEGMENTS[i % MKTSEGMENTS.len()]);
        }

        let batch = RowVector::new_with_rows(
            Arc::clone(&schema),
            vec![
                i64_col(c_custkey),
                str_col(c_name),
                str_col(c_address),
                str_col(c_city),
                str_col(c_nation),
                str_col(c_region),
                str_col(c_phone),
                str_col(c_mktsegment),
            ],
            len,
        )
        .map_err(BenchError::from_vector)?;
        writer.write_batch(&batch).map_err(BenchError::from_io)?;
        start += len;
    }

    writer.finish().map_err(BenchError::from_io)
}

fn generate_supplier(total: usize) -> RowVector {
    let mut s_suppkey = MutableBuffer::<i64>::with_capacity(total);
    let mut s_name = StringViewBuilder::with_capacity(total);
    let mut s_address = StringViewBuilder::with_capacity(total);
    let mut s_city = StringViewBuilder::with_capacity(total);
    let mut s_nation = StringViewBuilder::with_capacity(total);
    let mut s_region = StringViewBuilder::with_capacity(total);
    let mut s_phone = StringViewBuilder::with_capacity(total);
    let mut rng = FastRng::new(202);

    for i in 0..total {
        let key = (i + 1) as i64;
        let city_slot = i % 250;
        let region_idx = city_slot / 50;
        let nation_idx = (city_slot / 10) % 5;
        let digit = city_slot % 10;
        let (region, nations) = REGIONS_NATIONS[region_idx];
        let nation = nations[nation_idx];
        let city = format_city(nation, digit);

        s_suppkey.push(key);
        s_name.append_str(&format!("Supplier#{key:09}"));
        s_address.append_str(&format!("SAddr-{}", rng.next_u64() % 1_000_000));
        s_city.append_str(&city);
        s_nation.append_str(nation);
        s_region.append_str(region);
        s_phone.append_str(&format!(
            "{:02}-{:03}-{:03}-{:04}",
            10 + region_idx * 5 + nation_idx,
            rng.gen_range(100, 999),
            rng.gen_range(100, 999),
            rng.gen_range(1000, 9999)
        ));
    }

    RowVector::new_with_rows(
        Arc::new(supplier_schema()),
        vec![
            i64_col(s_suppkey),
            str_col(s_name),
            str_col(s_address),
            str_col(s_city),
            str_col(s_nation),
            str_col(s_region),
            str_col(s_phone),
        ],
        total,
    )
    .expect("supplier batch")
}

fn stream_part_parquet_range(
    path: &Path,
    start_row: usize,
    end_row: usize,
    chunk_size: usize,
    rng_seed: u64,
) -> exn::Result<(), BenchError> {
    let schema = Arc::new(part_schema());
    let mut writer =
        StreamingParquetWriter::new(path, &schema, chunk_size).map_err(BenchError::from_io)?;
    let mut rng = FastRng::new(rng_seed);
    let step = chunk_size.max(1);
    let mut start = start_row;

    while start < end_row {
        let len = (end_row - start).min(step);
        let mut p_partkey = MutableBuffer::<i64>::with_capacity(len);
        let mut p_name = StringViewBuilder::with_capacity(len);
        let mut p_mfgr = StringViewBuilder::with_capacity(len);
        let mut p_category = StringViewBuilder::with_capacity(len);
        let mut p_brand1 = StringViewBuilder::with_capacity(len);
        let mut p_color = StringViewBuilder::with_capacity(len);
        let mut p_type = StringViewBuilder::with_capacity(len);
        let mut p_size = MutableBuffer::<i32>::with_capacity(len);
        let mut p_container = StringViewBuilder::with_capacity(len);

        for offset in 0..len {
            let i = start + offset;
            let key = (i + 1) as i64;
            let brand_slot = i % 1000;
            let m = (brand_slot / 200) + 1;
            let c = ((brand_slot / 40) % 5) + 1;
            let b = (brand_slot % 40) + 1;

            let color = COLORS[(rng.next_u64() as usize) % COLORS.len()];
            let ptype = TYPES[(rng.next_u64() as usize) % TYPES.len()];
            let container = CONTAINERS[(rng.next_u64() as usize) % CONTAINERS.len()];
            let size = (rng.gen_range(1, 51)) as i32;

            p_partkey.push(key);
            p_name.append_str(&format!("{color} {ptype}"));
            p_mfgr.append_str(&format!("MFGR#{m}"));
            p_category.append_str(&format!("MFGR#{m}{c}"));
            p_brand1.append_str(&format!("MFGR#{m}{c}{b}"));
            p_color.append_str(color);
            p_type.append_str(ptype);
            p_size.push(size);
            p_container.append_str(container);
        }

        let batch = RowVector::new_with_rows(
            Arc::clone(&schema),
            vec![
                i64_col(p_partkey),
                str_col(p_name),
                str_col(p_mfgr),
                str_col(p_category),
                str_col(p_brand1),
                str_col(p_color),
                str_col(p_type),
                i32_col(p_size),
                str_col(p_container),
            ],
            len,
        )
        .map_err(BenchError::from_vector)?;
        writer.write_batch(&batch).map_err(BenchError::from_io)?;
        start += len;
    }

    writer.finish().map_err(BenchError::from_io)
}

#[expect(
    clippy::too_many_arguments,
    reason = "The benchmark passes generated column buffers directly to the writer"
)]
fn stream_lineorder_parquet_range(
    path: &Path,
    start_row: usize,
    end_row: usize,
    total_rows: usize,
    batch_rows: usize,
    num_customers: u64,
    num_parts: u64,
    num_suppliers: u64,
    days_by_year: &DaysByYear,
    all_datekeys: &[i32],
    rng_seed: u64,
) -> exn::Result<(), BenchError> {
    let schema = Arc::new(lineorder_schema());
    let mut writer =
        StreamingParquetWriter::new(path, &schema, batch_rows).map_err(BenchError::from_io)?;
    let mut rng = FastRng::new(rng_seed);
    let mut produced = start_row;
    let step = batch_rows.max(1);

    while produced < end_row {
        let len = (end_row - produced).min(step);
        let mut lo_orderkey = MutableBuffer::<i64>::with_capacity(len);
        let mut lo_linenumber = MutableBuffer::<i32>::with_capacity(len);
        let mut lo_custkey = MutableBuffer::<i64>::with_capacity(len);
        let mut lo_partkey = MutableBuffer::<i64>::with_capacity(len);
        let mut lo_suppkey = MutableBuffer::<i64>::with_capacity(len);
        let mut lo_orderdate = MutableBuffer::<i32>::with_capacity(len);
        let mut lo_orderpriority = StringViewBuilder::with_capacity(len);
        let mut lo_shippriority = MutableBuffer::<i32>::with_capacity(len);
        let mut lo_quantity = MutableBuffer::<i64>::with_capacity(len);
        let mut lo_extendedprice = MutableBuffer::<i64>::with_capacity(len);
        let mut lo_ordtotalprice = MutableBuffer::<i64>::with_capacity(len);
        let mut lo_discount = MutableBuffer::<i64>::with_capacity(len);
        let mut lo_revenue = MutableBuffer::<i64>::with_capacity(len);
        let mut lo_supplycost = MutableBuffer::<i64>::with_capacity(len);
        let mut lo_tax = MutableBuffer::<i64>::with_capacity(len);
        let mut lo_commitdate = MutableBuffer::<i32>::with_capacity(len);
        let mut lo_shipmode = StringViewBuilder::with_capacity(len);

        for i in 0..len {
            let g = produced + i;
            let orderkey = (g / 4 + 1) as i64;
            let linenum = ((g % 4) + 1) as i32;
            let custkey = rng.gen_range(1, num_customers + 1) as i64;
            let partkey = rng.gen_range(1, num_parts + 1) as i64;
            let suppkey = rng.gen_range(1, num_suppliers + 1) as i64;

            // Keep years in order across shards and row groups.
            let year_idx = (((g as u128) * 7) / (total_rows.max(1) as u128)).min(6) as usize;
            let yr_days = &days_by_year[year_idx];
            let (orderdate, od_pos) = yr_days[(rng.next_u64() as usize) % yr_days.len()];
            let commit_offset = rng.gen_range(30, 91) as usize;
            let commitdate = all_datekeys[(od_pos + commit_offset).min(all_datekeys.len() - 1)];

            let qty = rng.gen_range(1, 51) as i64;
            let retail_cents = (900 + ((partkey - 1) % 1000)) * 100;
            let ext_price = qty * retail_cents;
            let discount = rng.gen_range(0, 11) as i64;
            let tax = rng.gen_range(0, 9) as i64;
            let revenue = ext_price * (100 - discount) / 100;
            let supplycost = (retail_cents * 60) / 100;
            let ordtotal = ext_price;

            lo_orderkey.push(orderkey);
            lo_linenumber.push(linenum);
            lo_custkey.push(custkey);
            lo_partkey.push(partkey);
            lo_suppkey.push(suppkey);
            lo_orderdate.push(orderdate);
            lo_orderpriority.append_str(PRIORITIES[(rng.next_u64() as usize) % PRIORITIES.len()]);
            lo_shippriority.push(0);
            lo_quantity.push(qty);
            lo_extendedprice.push(ext_price);
            lo_ordtotalprice.push(ordtotal);
            lo_discount.push(discount);
            lo_revenue.push(revenue);
            lo_supplycost.push(supplycost);
            lo_tax.push(tax);
            lo_commitdate.push(commitdate);
            lo_shipmode.append_str(SHIPMODES[(rng.next_u64() as usize) % SHIPMODES.len()]);
        }

        let batch = RowVector::new_with_rows(
            Arc::clone(&schema),
            vec![
                i64_col(lo_orderkey),
                i32_col(lo_linenumber),
                i64_col(lo_custkey),
                i64_col(lo_partkey),
                i64_col(lo_suppkey),
                i32_col(lo_orderdate),
                str_col(lo_orderpriority),
                i32_col(lo_shippriority),
                i64_col(lo_quantity),
                i64_col(lo_extendedprice),
                i64_col(lo_ordtotalprice),
                i64_col(lo_discount),
                i64_col(lo_revenue),
                i64_col(lo_supplycost),
                i64_col(lo_tax),
                i32_col(lo_commitdate),
                str_col(lo_shipmode),
            ],
            len,
        )
        .map_err(BenchError::from_vector)?;
        writer.write_batch(&batch).map_err(BenchError::from_io)?;
        produced += len;
    }

    writer.finish().map_err(BenchError::from_io)
}

struct SsbPaths {
    ddate: Vec<PathBuf>,
    customer: Vec<PathBuf>,
    supplier: Vec<PathBuf>,
    part: Vec<PathBuf>,
    lineorder: Vec<PathBuf>,
}

fn discover_table_paths(data_dir: &Path, table: &str) -> Option<Vec<PathBuf>> {
    let dir = data_dir.join(table);
    if dir.is_dir() {
        let mut files: Vec<PathBuf> = std::fs::read_dir(&dir)
            .ok()?
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.is_file() && p.extension().and_then(|s| s.to_str()) == Some("parquet"))
            .collect();
        files.sort();
        if !files.is_empty() {
            return Some(files);
        }
    }
    let single = data_dir.join(format!("{table}.parquet"));
    if single.is_file() {
        return Some(vec![single]);
    }
    None
}

fn clean_table_path(data_dir: &Path, table: &str) -> exn::Result<(), BenchError> {
    let dir = data_dir.join(table);
    if dir.is_dir() {
        std::fs::remove_dir_all(&dir).map_err(|e| {
            BenchError::internal(format!("Failed to remove {}: {e}", dir.display()))
        })?;
    }
    let single = data_dir.join(format!("{table}.parquet"));
    if single.is_file() {
        std::fs::remove_file(&single).map_err(|e| {
            BenchError::internal(format!("Failed to remove {}: {e}", single.display()))
        })?;
    }
    Ok(())
}

fn shard_row_range(shard: usize, shards: usize, rows: usize) -> (usize, usize) {
    let partition = |i| ((i as u128 * rows as u128) / shards as u128) as usize;
    (partition(shard), partition(shard + 1))
}

fn shard_seed(base: u64, shard_idx: usize) -> u64 {
    if shard_idx == 0 {
        base
    } else {
        base.wrapping_add((shard_idx as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15))
    }
}

fn run_parallel_shards<F>(shards: usize, max_threads: usize, f: F) -> exn::Result<(), BenchError>
where
    F: Fn(usize) -> exn::Result<(), BenchError> + Sync,
{
    let workers = shards.min(max_threads.max(1)).max(1);
    if workers <= 1 {
        for s in 0..shards {
            f(s)?;
        }
        return Ok(());
    }
    let next_shard = std::sync::atomic::AtomicUsize::new(0);
    let err_slot: parking_lot::Mutex<Option<exn::Exn<BenchError>>> = parking_lot::Mutex::new(None);
    let f_ref = &f;
    let next_ref = &next_shard;
    let err_ref = &err_slot;
    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(move || {
                loop {
                    let s = next_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if s >= shards {
                        break;
                    }
                    if err_ref.lock().is_some() {
                        break;
                    }
                    if let Err(e) = f_ref(s) {
                        let mut guard = err_ref.lock();
                        if guard.is_none() {
                            *guard = Some(e);
                        }
                        break;
                    }
                }
            });
        }
    });
    if let Some(e) = err_slot.into_inner() {
        return Err(e);
    }
    Ok(())
}

fn ensure_ssb_dataset(
    data_dir: &Path,
    sf: usize,
    row_group_size: usize,
    shards: usize,
    threads: usize,
    regen: bool,
) -> exn::Result<SsbPaths, BenchError> {
    let scaled_rows = |base: usize| {
        base.checked_mul(sf)
            .ok_or_else(|| BenchError::internal("SSB scale factor overflows row count"))
    };
    let num_customers = scaled_rows(30_000)?;
    let num_suppliers = scaled_rows(2_000)?;
    let num_parts = scaled_rows(200_000)?;
    let num_lineorders = scaled_rows(6_000_000)?;
    let incomplete = data_dir.join(".ssb-incomplete");
    if !regen {
        if incomplete.exists() {
            return Err(BenchError::internal(format!(
                "SSB data in {} is incomplete; use --regen to rebuild it",
                data_dir.display()
            ))
            .into());
        }
        if let (Some(ddate), Some(customer), Some(supplier), Some(part), Some(lineorder)) = (
            discover_table_paths(data_dir, "ddate"),
            discover_table_paths(data_dir, "customer"),
            discover_table_paths(data_dir, "supplier"),
            discover_table_paths(data_dir, "part"),
            discover_table_paths(data_dir, "lineorder"),
        ) {
            for (name, paths, expected) in [
                ("customer", &customer, num_customers),
                ("supplier", &supplier, num_suppliers),
                ("part", &part, num_parts),
                ("lineorder", &lineorder, num_lineorders),
            ] {
                let source =
                    ParquetTableSource::open(name, paths.clone()).map_err(BenchError::from_io)?;
                let actual = source
                    .estimated_row_count()
                    .map(goose_ir::stats::Estimate::costing_value)
                    .unwrap_or_default();
                if actual != expected as u64 {
                    return Err(BenchError::internal(format!("SSB table {name} has {actual} rows, expected {expected} for SF={sf}; use --regen to rebuild the dataset")).into());
                }
            }
            println!(
                "Using existing SSB SF={sf} Parquet files in {} (lineorder={} files, part={} files, customer={} files)",
                data_dir.display(),
                lineorder.len(),
                part.len(),
                customer.len()
            );
            return Ok(SsbPaths {
                ddate,
                customer,
                supplier,
                part,
                lineorder,
            });
        }
    }

    std::fs::create_dir_all(data_dir).map_err(|e| {
        BenchError::internal(format!("Failed to create {}: {e}", data_dir.display()))
    })?;
    std::fs::write(&incomplete, b"SSB generation in progress\n").map_err(|e| {
        BenchError::internal(format!(
            "Failed to mark {} incomplete: {e}",
            data_dir.display()
        ))
    })?;
    for tbl in ["ddate", "customer", "supplier", "part", "lineorder"] {
        clean_table_path(data_dir, tbl)?;
    }

    let t0 = Instant::now();
    let shards = shards.max(1);

    let ddate_path = data_dir.join("ddate.parquet");
    let (ddate_rv, days_by_year, all_datekeys) = generate_ddate();
    write_parquet_file(&ddate_path, &ddate_schema(), &[ddate_rv], row_group_size)
        .map_err(BenchError::from_io)?;

    let supplier_path = data_dir.join("supplier.parquet");
    let supp_rv = generate_supplier(num_suppliers);
    write_parquet_file(
        &supplier_path,
        &supplier_schema(),
        &[supp_rv],
        row_group_size,
    )
    .map_err(BenchError::from_io)?;

    type RangeWriter<'a> =
        &'a (dyn Fn(&Path, usize, usize, u64) -> exn::Result<(), BenchError> + Sync);
    let generate_table = |table: &str,
                          total_rows: usize,
                          base_seed: u64,
                          sharded: bool,
                          write_range: RangeWriter<'_>|
     -> exn::Result<Vec<PathBuf>, BenchError> {
        if sharded {
            let dir = data_dir.join(table);
            std::fs::create_dir_all(&dir).map_err(|e| {
                BenchError::internal(format!("Failed to create {}: {e}", dir.display()))
            })?;
            let out_paths: Vec<PathBuf> = (0..shards)
                .map(|s| dir.join(format!("part-{s:03}.parquet")))
                .collect();
            run_parallel_shards(shards, threads, |s| {
                let (start, end) = shard_row_range(s, shards, total_rows);
                write_range(&out_paths[s], start, end, shard_seed(base_seed, s))
            })?;
            Ok(out_paths)
        } else {
            let p = data_dir.join(format!("{table}.parquet"));
            write_range(&p, 0, total_rows, base_seed)?;
            Ok(vec![p])
        }
    };

    let customer_paths = generate_table(
        "customer",
        num_customers,
        101,
        shards > 1 && num_customers > 1_000_000,
        &|p, start, end, seed| stream_customer_parquet_range(p, start, end, row_group_size, seed),
    )?;
    let part_paths = generate_table(
        "part",
        num_parts,
        303,
        shards > 1 && num_parts > 1_000_000,
        &|p, start, end, seed| stream_part_parquet_range(p, start, end, row_group_size, seed),
    )?;
    let lineorder_paths = generate_table(
        "lineorder",
        num_lineorders,
        404,
        shards > 1,
        &|p, start, end, seed| {
            stream_lineorder_parquet_range(
                p,
                start,
                end,
                num_lineorders,
                row_group_size,
                num_customers as u64,
                num_parts as u64,
                num_suppliers as u64,
                &days_by_year,
                &all_datekeys,
                seed,
            )
        },
    )?;

    std::fs::remove_file(&incomplete).map_err(|e| {
        BenchError::internal(format!("Failed to mark SSB generation complete: {e}"))
    })?;
    println!(
        "Generated SSB SF={sf} dataset (lineorder={num_lineorders} [{lo_f} files], part={num_parts} [{p_f} files], customer={num_customers} [{c_f} files], supplier={num_suppliers}, rg={row_group_size}) in {:.2} s",
        t0.elapsed().as_secs_f64(),
        lo_f = lineorder_paths.len(),
        p_f = part_paths.len(),
        c_f = customer_paths.len(),
    );
    Ok(SsbPaths {
        ddate: vec![ddate_path],
        customer: customer_paths,
        supplier: vec![supplier_path],
        part: part_paths,
        lineorder: lineorder_paths,
    })
}

struct SsbQuery {
    id: &'static str,
    sql: &'static str,
}

const SSB_QUERIES: &[SsbQuery] = &[
    SsbQuery {
        id: "Q1.1",
        sql: "
SELECT SUM(lo_extendedprice * lo_discount) AS revenue
FROM lineorder
JOIN ddate ON lo_orderdate = d_datekey
WHERE d_year = 1993
  AND lo_discount BETWEEN 1 AND 3
  AND lo_quantity < 25",
    },
    SsbQuery {
        id: "Q1.2",
        sql: "
SELECT SUM(lo_extendedprice * lo_discount) AS revenue
FROM lineorder
JOIN ddate ON lo_orderdate = d_datekey
WHERE d_yearmonthnum = 199401
  AND lo_discount BETWEEN 4 AND 6
  AND lo_quantity BETWEEN 26 AND 35",
    },
    SsbQuery {
        id: "Q1.3",
        sql: "
SELECT SUM(lo_extendedprice * lo_discount) AS revenue
FROM lineorder
JOIN ddate ON lo_orderdate = d_datekey
WHERE d_weeknuminyear = 6
  AND d_year = 1994
  AND lo_discount BETWEEN 5 AND 7
  AND lo_quantity BETWEEN 26 AND 35",
    },
    SsbQuery {
        id: "Q2.1",
        sql: "
SELECT SUM(lo_revenue) AS revenue, d_year, p_brand1
FROM lineorder
JOIN ddate ON lo_orderdate = d_datekey
JOIN part ON lo_partkey = p_partkey
JOIN supplier ON lo_suppkey = s_suppkey
WHERE p_category = 'MFGR#12'
  AND s_region = 'AMERICA'
GROUP BY d_year, p_brand1
ORDER BY d_year ASC, p_brand1 ASC",
    },
    SsbQuery {
        id: "Q2.2",
        sql: "
SELECT SUM(lo_revenue) AS revenue, d_year, p_brand1
FROM lineorder
JOIN ddate ON lo_orderdate = d_datekey
JOIN part ON lo_partkey = p_partkey
JOIN supplier ON lo_suppkey = s_suppkey
WHERE p_brand1 BETWEEN 'MFGR#2221' AND 'MFGR#2228'
  AND s_region = 'ASIA'
GROUP BY d_year, p_brand1
ORDER BY d_year ASC, p_brand1 ASC",
    },
    SsbQuery {
        id: "Q2.3",
        sql: "
SELECT SUM(lo_revenue) AS revenue, d_year, p_brand1
FROM lineorder
JOIN ddate ON lo_orderdate = d_datekey
JOIN part ON lo_partkey = p_partkey
JOIN supplier ON lo_suppkey = s_suppkey
WHERE p_brand1 = 'MFGR#2239'
  AND s_region = 'EUROPE'
GROUP BY d_year, p_brand1
ORDER BY d_year ASC, p_brand1 ASC",
    },
    SsbQuery {
        id: "Q3.1",
        sql: "
SELECT c_nation, s_nation, d_year, SUM(lo_revenue) AS revenue
FROM lineorder
JOIN customer ON lo_custkey = c_custkey
JOIN supplier ON lo_suppkey = s_suppkey
JOIN ddate ON lo_orderdate = d_datekey
WHERE c_region = 'ASIA'
  AND s_region = 'ASIA'
  AND d_year >= 1992
  AND d_year <= 1997
GROUP BY c_nation, s_nation, d_year
ORDER BY d_year ASC, revenue DESC",
    },
    SsbQuery {
        id: "Q3.2",
        sql: "
SELECT c_city, s_city, d_year, SUM(lo_revenue) AS revenue
FROM lineorder
JOIN customer ON lo_custkey = c_custkey
JOIN supplier ON lo_suppkey = s_suppkey
JOIN ddate ON lo_orderdate = d_datekey
WHERE c_nation = 'UNITED STATES'
  AND s_nation = 'UNITED STATES'
  AND d_year >= 1992
  AND d_year <= 1997
GROUP BY c_city, s_city, d_year
ORDER BY d_year ASC, revenue DESC",
    },
    SsbQuery {
        id: "Q3.3",
        sql: "
SELECT c_city, s_city, d_year, SUM(lo_revenue) AS revenue
FROM lineorder
JOIN customer ON lo_custkey = c_custkey
JOIN supplier ON lo_suppkey = s_suppkey
JOIN ddate ON lo_orderdate = d_datekey
WHERE (c_city = 'UNITED KI1' OR c_city = 'UNITED KI5')
  AND (s_city = 'UNITED KI1' OR s_city = 'UNITED KI5')
  AND d_year >= 1992
  AND d_year <= 1997
GROUP BY c_city, s_city, d_year
ORDER BY d_year ASC, revenue DESC",
    },
    SsbQuery {
        id: "Q3.4",
        sql: "
SELECT c_city, s_city, d_year, SUM(lo_revenue) AS revenue
FROM lineorder
JOIN customer ON lo_custkey = c_custkey
JOIN supplier ON lo_suppkey = s_suppkey
JOIN ddate ON lo_orderdate = d_datekey
WHERE (c_city = 'UNITED KI1' OR c_city = 'UNITED KI5')
  AND (s_city = 'UNITED KI1' OR s_city = 'UNITED KI5')
  AND d_yearmonth = 'Dec1997'
GROUP BY c_city, s_city, d_year
ORDER BY d_year ASC, revenue DESC",
    },
    SsbQuery {
        id: "Q4.1",
        sql: "
SELECT d_year, c_nation, SUM(lo_revenue - lo_supplycost) AS profit
FROM lineorder
JOIN ddate ON lo_orderdate = d_datekey
JOIN customer ON lo_custkey = c_custkey
JOIN supplier ON lo_suppkey = s_suppkey
JOIN part ON lo_partkey = p_partkey
WHERE c_region = 'AMERICA'
  AND s_region = 'AMERICA'
  AND (p_mfgr = 'MFGR#1' OR p_mfgr = 'MFGR#2')
GROUP BY d_year, c_nation
ORDER BY d_year ASC, c_nation ASC",
    },
    SsbQuery {
        id: "Q4.2",
        sql: "
SELECT d_year, s_nation, p_category, SUM(lo_revenue - lo_supplycost) AS profit
FROM lineorder
JOIN ddate ON lo_orderdate = d_datekey
JOIN customer ON lo_custkey = c_custkey
JOIN supplier ON lo_suppkey = s_suppkey
JOIN part ON lo_partkey = p_partkey
WHERE c_region = 'AMERICA'
  AND s_region = 'AMERICA'
  AND (d_year = 1997 OR d_year = 1998)
  AND (p_mfgr = 'MFGR#1' OR p_mfgr = 'MFGR#2')
GROUP BY d_year, s_nation, p_category
ORDER BY d_year ASC, s_nation ASC, p_category ASC",
    },
    SsbQuery {
        id: "Q4.3",
        sql: "
SELECT d_year, s_city, p_brand1, SUM(lo_revenue - lo_supplycost) AS profit
FROM lineorder
JOIN ddate ON lo_orderdate = d_datekey
JOIN supplier ON lo_suppkey = s_suppkey
JOIN part ON lo_partkey = p_partkey
JOIN customer ON lo_custkey = c_custkey
WHERE c_region = 'AMERICA'
  AND s_nation = 'UNITED STATES'
  AND (d_year = 1997 OR d_year = 1998)
  AND p_category = 'MFGR#14'
GROUP BY d_year, s_city, p_brand1
ORDER BY d_year ASC, s_city ASC, p_brand1 ASC",
    },
];

#[derive(Serialize)]
struct JsonProfileNode {
    operator: String,
    wall_time_ms: f64,
    rows_in: u64,
    rows_out: u64,
    batches_in: u64,
    batches_out: u64,
    morsels_processed: u64,
    bytes_scanned: u64,
    pruned_row_groups: u64,
    pruned_files: u64,
    children: Vec<JsonProfileNode>,
}

impl JsonProfileNode {
    fn from_exec(node: &ExecutionProfileNode) -> Self {
        Self {
            operator: node.operator.clone(),
            wall_time_ms: node.metrics.wall_time_ns as f64 / 1_000_000.0,
            rows_in: node.metrics.rows_in,
            rows_out: node.metrics.rows_out,
            batches_in: node.metrics.batches_in,
            batches_out: node.metrics.batches_out,
            morsels_processed: node.metrics.morsels_processed,
            bytes_scanned: node.metrics.bytes_scanned,
            pruned_row_groups: node.metrics.pruned_row_groups,
            pruned_files: node.metrics.pruned_files,
            children: node.children.iter().map(Self::from_exec).collect(),
        }
    }
}

#[derive(Serialize)]
struct JsonProfile {
    total_wall_ms: f64,
    root: Option<JsonProfileNode>,
    formatted_tree: String,
}

impl JsonProfile {
    fn from_exec(profile: &ExecutionProfile) -> Self {
        Self {
            total_wall_ms: profile.total_wall_ns as f64 / 1_000_000.0,
            root: profile.root.as_ref().map(JsonProfileNode::from_exec),
            formatted_tree: profile.format_tree(),
        }
    }
}

#[derive(Serialize)]
struct QueryReport {
    id: String,
    sql: String,
    warmup_ms: f64,
    runs_ms: Vec<f64>,
    median_ms: f64,
    mean_ms: f64,
    num_rows: usize,
    columns: Vec<String>,
    rows: Vec<Vec<serde_json::Value>>,
    truncated_rows: bool,
    optimized_logical_plan: String,
    physical_plan: String,
    profile: JsonProfile,
}

#[derive(Serialize)]
struct SsbReport {
    engine: String,
    sf: usize,
    threads: usize,
    morsel_size: usize,
    batch_size: usize,
    row_group_size: usize,
    data_dir: String,
    queries: Vec<QueryReport>,
}

fn scalar_to_json(v: &ScalarValue) -> serde_json::Value {
    match v {
        ScalarValue::Boolean(b) => serde_json::Value::Bool(*b),
        ScalarValue::Int32(i) => serde_json::Value::Number((*i).into()),
        ScalarValue::Int8(i) => serde_json::Value::Number((*i).into()),
        ScalarValue::Int16(i) => serde_json::Value::Number((*i).into()),
        ScalarValue::UInt8(i) => serde_json::Value::Number((*i).into()),
        ScalarValue::UInt16(i) => serde_json::Value::Number((*i).into()),
        ScalarValue::UInt32(i) => serde_json::Value::Number((*i).into()),
        ScalarValue::UInt64(i) => serde_json::Value::Number((*i).into()),
        ScalarValue::Binary(_) => serde_json::Value::String(v.to_string()),
        ScalarValue::Int64(i) => serde_json::Value::Number((*i).into()),
        ScalarValue::Float32(f) => serde_json::Number::from_f64(*f as f64)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        ScalarValue::Float64(f) => serde_json::Number::from_f64(*f)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        ScalarValue::Utf8(s) => serde_json::Value::String(s.clone()),
        ScalarValue::Variant(v) => {
            let s = v.to_json_string();
            serde_json::from_str(&s).unwrap_or(serde_json::Value::String(s))
        }
        ScalarValue::Decimal128(..) | ScalarValue::Date32(_) => {
            serde_json::Value::String(v.to_string())
        }
        ScalarValue::TimestampMicros(u) => serde_json::Value::Number((*u).into()),
        ScalarValue::Null(_) => serde_json::Value::Null,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum IoBenchMode {
    Naive,
    Optimized,
    Both,
}

struct Args {
    sf: usize,
    threads: usize,
    data_dir: PathBuf,
    row_group_size: usize,
    morsel_size: usize,
    shards: usize,
    gen_only: bool,
    regen: bool,
    json_out: Option<PathBuf>,
    warmup: usize,
    runs: usize,
    query_filter: Option<Vec<String>>,
    object_store_sim: bool,
    ttfb_ms: f64,
    ttfb_jitter_ms: f64,
    stream_mbps: f64,
    nic_mbps: f64,
    io_concurrency: usize,
    prefetch_morsels: usize,
    coalesce_gap_kb: usize,
    stripe_mb: usize,
    io_mode: IoBenchMode,
}

fn parse_args() -> exn::Result<Args, BenchError> {
    let mut sf = 1usize;
    let mut threads = goose_ir::GlobalContext::current().available_parallelism();
    let mut data_dir: Option<PathBuf> = None;
    let mut row_group_size = 65_536usize;
    let mut morsel_size = 65_536usize;
    let mut shards: Option<usize> = None;
    let mut gen_only = false;
    let mut regen = false;
    let mut json_out: Option<PathBuf> = None;
    let mut warmup = 1usize;
    let mut runs = 3usize;
    let mut query_filter: Option<Vec<String>> = None;
    let mut object_store_sim = false;
    let mut ttfb_ms = 30.0f64;
    let mut ttfb_jitter_ms = 10.0f64;
    let mut stream_mbps = 80.0f64;
    let mut nic_mbps = 1250.0f64;
    let mut io_concurrency = 128usize;
    let mut prefetch_morsels = 128usize;
    let mut coalesce_gap_kb = 128usize;
    let mut stripe_mb = 4usize;
    let mut io_mode = IoBenchMode::Both;

    let args: Vec<String> = std::env::args().collect();
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--sf" => sf = parse_next_arg(&args, &mut i, "--sf")?,
            "--threads" => threads = parse_next_arg(&args, &mut i, "--threads")?,
            "--data-dir" => data_dir = Some(PathBuf::from(next_arg(&args, &mut i, "--data-dir")?)),
            "--row-group-size" => {
                row_group_size = parse_next_arg(&args, &mut i, "--row-group-size")?;
            }
            "--morsel-size" => morsel_size = parse_next_arg(&args, &mut i, "--morsel-size")?,
            "--shards" => shards = Some(parse_next_arg(&args, &mut i, "--shards")?),
            "--gen-only" => gen_only = true,
            "--regen" => regen = true,
            "--json-out" => json_out = Some(PathBuf::from(next_arg(&args, &mut i, "--json-out")?)),
            "--warmup" => warmup = parse_next_arg(&args, &mut i, "--warmup")?,
            "--runs" => runs = parse_next_arg(&args, &mut i, "--runs")?,
            "--query" => {
                let v = next_arg(&args, &mut i, "--query")?;
                query_filter = Some(v.split(',').map(|s| s.trim().to_string()).collect());
            }
            "--object-store-sim" => object_store_sim = true,
            "--ttfb-ms" => ttfb_ms = parse_next_arg(&args, &mut i, "--ttfb-ms")?,
            "--ttfb-jitter-ms" => {
                ttfb_jitter_ms = parse_next_arg(&args, &mut i, "--ttfb-jitter-ms")?;
            }
            "--stream-mbps" => stream_mbps = parse_next_arg(&args, &mut i, "--stream-mbps")?,
            "--nic-mbps" => nic_mbps = parse_next_arg(&args, &mut i, "--nic-mbps")?,
            "--io-concurrency" => {
                io_concurrency = parse_next_arg(&args, &mut i, "--io-concurrency")?;
            }
            "--prefetch-morsels" => {
                prefetch_morsels = parse_next_arg(&args, &mut i, "--prefetch-morsels")?;
            }
            "--coalesce-gap-kb" => {
                coalesce_gap_kb = parse_next_arg(&args, &mut i, "--coalesce-gap-kb")?;
            }
            "--stripe-mb" => stripe_mb = parse_next_arg(&args, &mut i, "--stripe-mb")?,
            "--io-mode" => {
                let v = next_arg(&args, &mut i, "--io-mode")?;
                io_mode = match v.to_ascii_lowercase().as_str() {
                    "naive" => IoBenchMode::Naive,
                    "optimized" => IoBenchMode::Optimized,
                    "both" => IoBenchMode::Both,
                    other => {
                        return Err(BenchError::internal(format!(
                            "Invalid --io-mode '{other}' (expected naive|optimized|both)"
                        ))
                        .into());
                    }
                };
            }
            other => return Err(BenchError::internal(format!("Unknown argument: {other}")).into()),
        }
        i += 1;
    }

    let resolved_dir = data_dir.unwrap_or_else(|| PathBuf::from(format!(".bench_data/ssb_sf{sf}")));
    let resolved_shards = shards.unwrap_or(if sf >= 50 { 16 } else { 1 }).max(1);
    Ok(Args {
        sf,
        threads,
        data_dir: resolved_dir,
        row_group_size,
        morsel_size,
        shards: resolved_shards,
        gen_only,
        regen,
        json_out,
        warmup,
        runs: runs.max(1),
        query_filter,
        object_store_sim,
        ttfb_ms,
        ttfb_jitter_ms,
        stream_mbps,
        nic_mbps,
        io_concurrency,
        prefetch_morsels,
        coalesce_gap_kb,
        stripe_mb,
        io_mode,
    })
}

#[derive(Serialize)]
struct ObjectStoreModeStats {
    median_ms: f64,
    runs_ms: Vec<f64>,
    get_requests: u64,
    bytes_requested: u64,
    bytes_transferred: u64,
    transferred_mb: f64,
    effective_mb_s: f64,
    coalesced_ranges: u64,
    striped_subrequests: u64,
    max_inflight: u64,
}

#[derive(Serialize)]
struct ObjectStoreQueryReport {
    id: String,
    rows: usize,
    exact_match: bool,
    naive: Option<ObjectStoreModeStats>,
    optimized: Option<ObjectStoreModeStats>,
    speedup: Option<f64>,
}

#[derive(Serialize)]
struct ObjectStoreSimReport {
    engine: String,
    sf: usize,
    threads: usize,
    morsel_size: usize,
    ttfb_ms: f64,
    ttfb_jitter_ms: f64,
    stream_mbps: f64,
    nic_mbps: f64,
    io_concurrency: usize,
    prefetch_morsels: usize,
    coalesce_gap_kb: usize,
    stripe_mb: usize,
    queries: Vec<ObjectStoreQueryReport>,
}

fn benchmark_session(ctx: &SessionContext) -> exn::Result<goose_dataframe::Session, BenchError> {
    goose_dataframe::Database::from_context(ctx.fork())
        .session(Default::default())
        .map_err(BenchError::from_dataframe)
}

fn collect_rows(
    session: &goose_dataframe::Session,
    sql: &str,
) -> exn::Result<Vec<Vec<ScalarValue>>, BenchError> {
    let stream = session
        .query(sql, &[])
        .map_err(BenchError::from_dataframe)?;
    let out_schema = Arc::new(stream.schema().clone());
    let (batches, _) = stream
        .collect_with_profile()
        .map_err(BenchError::from_dataframe)?;
    concat_batches_to_rows(out_schema, &batches).map_err(BenchError::from_vector)
}

fn run_single_mode(
    ctx: &SessionContext,
    store: &Arc<dyn ObjectStore>,
    sql: &str,
    warmup: usize,
    runs: usize,
) -> exn::Result<(ObjectStoreModeStats, Vec<Vec<ScalarValue>>), BenchError> {
    let session = benchmark_session(ctx)?;
    for _ in 0..warmup {
        let _ = collect_rows(&session, sql)?;
    }

    let mut samples: Vec<(f64, ObjectStoreMetricsSnapshot)> = Vec::with_capacity(runs);
    let mut last_rows = Vec::new();
    for r in 0..runs {
        if let Some(m) = store.metrics() {
            m.reset();
        }
        let t0 = Instant::now();
        let rows = collect_rows(&session, sql)?;
        let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let snap = store.metrics().map(|m| m.snapshot()).unwrap_or_default();
        samples.push((elapsed_ms, snap));
        if r == runs - 1 {
            last_rows = rows;
        }
    }

    let runs_ms: Vec<f64> = samples.iter().map(|(ms, _)| *ms).collect();
    samples.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap());
    let (median_ms, snap) = samples[samples.len() / 2];
    let transferred_mb = snap.bytes_transferred as f64 / 1_000_000.0;
    let effective_mb_s = if median_ms > 0.0 {
        transferred_mb / (median_ms / 1000.0)
    } else {
        0.0
    };

    Ok((
        ObjectStoreModeStats {
            median_ms,
            runs_ms,
            get_requests: snap.get_requests,
            bytes_requested: snap.bytes_requested,
            bytes_transferred: snap.bytes_transferred,
            transferred_mb,
            effective_mb_s,
            coalesced_ranges: snap.coalesced_ranges,
            striped_subrequests: snap.striped_subrequests,
            max_inflight: snap.max_inflight,
        },
        last_rows,
    ))
}

fn run_object_store_sim_benchmark(
    args: &Args,
    paths: &SsbPaths,
    cfg: &ExecutionConfig,
) -> exn::Result<(), BenchError> {
    let sim_cfg = SimulatedObjectStoreConfig {
        ttfb_ms: args.ttfb_ms,
        ttfb_jitter_ms: args.ttfb_jitter_ms,
        p99_tail_ms: 0.0,
        p99_prob: 0.0,
        per_stream_mb_s: args.stream_mbps,
        total_bandwidth_mb_s: args.nic_mbps,
        max_concurrency: args.io_concurrency.max(1),
        enable_cache: false,
    };
    let store: Arc<dyn ObjectStore> = Arc::new(SimulatedObjectStore::new(sim_cfg));

    let stripe_bytes = args.stripe_mb * 1024 * 1024;
    let coalesce = CoalesceOptions {
        max_gap_bytes: args.coalesce_gap_kb * 1024,
        max_coalesced_bytes: (8 * 1024 * 1024).max(stripe_bytes.saturating_mul(2)),
        stripe_size_bytes: stripe_bytes,
    };
    let naive_opts = ObjectStoreScanOptions {
        io_concurrency: args.io_concurrency,
        prefetch_morsels: args.prefetch_morsels,
        coalesce,
        mode: ObjectStoreScanMode::NaiveSerial,
        ..Default::default()
    };
    let opt_opts = ObjectStoreScanOptions {
        io_concurrency: args.io_concurrency,
        prefetch_morsels: args.prefetch_morsels,
        coalesce,
        mode: ObjectStoreScanMode::AsyncPrefetchCoalesced,
        ..Default::default()
    };

    // Open local reference context for exact result verification
    let mut ctx_local = SessionContext::with_config(cfg.clone());
    ctx_local
        .register_parquet("ddate", paths.ddate.clone())
        .map_err(BenchError::from_dataframe)?;
    ctx_local
        .register_parquet("customer", paths.customer.clone())
        .map_err(BenchError::from_dataframe)?;
    ctx_local
        .register_parquet("supplier", paths.supplier.clone())
        .map_err(BenchError::from_dataframe)?;
    ctx_local
        .register_parquet("part", paths.part.clone())
        .map_err(BenchError::from_dataframe)?;
    ctx_local
        .register_parquet("lineorder", paths.lineorder.clone())
        .map_err(BenchError::from_dataframe)?;

    // Open all 5 object-store tables once (footer metadata cached across modes)
    let tables: [(&str, Vec<PathBuf>); 5] = [
        ("ddate", paths.ddate.clone()),
        ("customer", paths.customer.clone()),
        ("supplier", paths.supplier.clone()),
        ("part", paths.part.clone()),
        ("lineorder", paths.lineorder.clone()),
    ];
    let mut ctx_naive = SessionContext::with_config(cfg.clone());
    let mut ctx_opt = SessionContext::with_config(cfg.clone());
    for (name, p) in &tables {
        let base_src = ParquetTableSource::open_with_object_store(
            *name,
            p.clone(),
            Arc::clone(&store),
            opt_opts.clone(),
        )
        .map_err(BenchError::from_io)?;
        ctx_naive.register_table(
            *name,
            Arc::new(base_src.with_object_store_options(naive_opts.clone())),
        );
        ctx_opt.register_table(*name, Arc::new(base_src));
    }

    println!(
        "\n=== SSB SF={} Object-Storage Simulation (ttfb={:.1}±{:.1}ms, stream={:.0}MB/s, nic={:.0}MB/s, io_conc={}, prefetch={}, gap={}KB, stripe={}MB, threads={}) ===",
        args.sf,
        args.ttfb_ms,
        args.ttfb_jitter_ms,
        args.stream_mbps,
        args.nic_mbps,
        args.io_concurrency,
        args.prefetch_morsels,
        args.coalesce_gap_kb,
        args.stripe_mb,
        args.threads
    );
    println!(
        "{:<5} | {:>9} | {:>9} | {:>7} | {:>6} | {:>6} | {:>7} | {:>7} | {:>8} | {:>8} | {:>5} | {:>4}",
        "Query",
        "Naive ms",
        "Opt ms",
        "Speedup",
        "N-GETs",
        "O-GETs",
        "N-MB",
        "O-MB",
        "N-MB/s",
        "O-MB/s",
        "MaxIF",
        "Chk"
    );
    println!("{}", "-".repeat(114));

    let mut total_naive_ms = 0.0f64;
    let mut total_opt_ms = 0.0f64;
    let mut total_naive_gets = 0u64;
    let mut total_opt_gets = 0u64;
    let mut total_naive_bytes = 0u64;
    let mut total_opt_bytes = 0u64;
    let mut peak_inflight = 0u64;
    let mut exact_matches = 0usize;
    let mut total_queries = 0usize;
    let mut reports = Vec::new();

    for q in SSB_QUERIES {
        if let Some(filter) = &args.query_filter
            && !filter.iter().any(|f| f.eq_ignore_ascii_case(q.id))
        {
            continue;
        }
        total_queries += 1;

        let local_rows = collect_rows(&benchmark_session(&ctx_local)?, q.sql)?;
        let mut exact_ok = true;

        let naive_res = if matches!(args.io_mode, IoBenchMode::Naive | IoBenchMode::Both) {
            let (st, rows) = run_single_mode(&ctx_naive, &store, q.sql, args.warmup, args.runs)?;
            if rows != local_rows {
                exact_ok = false;
                eprintln!(
                    "MISMATCH on {} (Naive vs Local): naive {} rows vs local {} rows",
                    q.id,
                    rows.len(),
                    local_rows.len()
                );
            }
            Some(st)
        } else {
            None
        };

        let opt_res = if matches!(args.io_mode, IoBenchMode::Optimized | IoBenchMode::Both) {
            let (st, rows) = run_single_mode(&ctx_opt, &store, q.sql, args.warmup, args.runs)?;
            if rows != local_rows {
                exact_ok = false;
                eprintln!(
                    "MISMATCH on {} (Optimized vs Local): opt {} rows vs local {} rows",
                    q.id,
                    rows.len(),
                    local_rows.len()
                );
            }
            Some(st)
        } else {
            None
        };

        if exact_ok {
            exact_matches += 1;
        }

        let speedup = match (&naive_res, &opt_res) {
            (Some(n), Some(o)) if o.median_ms > 0.0 => Some(n.median_ms / o.median_ms),
            _ => None,
        };

        if let Some(n) = &naive_res {
            total_naive_ms += n.median_ms;
            total_naive_gets += n.get_requests;
            total_naive_bytes += n.bytes_transferred;
        }
        if let Some(o) = &opt_res {
            total_opt_ms += o.median_ms;
            total_opt_gets += o.get_requests;
            total_opt_bytes += o.bytes_transferred;
            peak_inflight = peak_inflight.max(o.max_inflight);
        }

        let fmt_opt_f = |v: Option<f64>, w: usize, p: usize| match v {
            Some(x) => format!("{x:>w$.p$}"),
            None => format!("{:>w$}", "-"),
        };
        let fmt_opt_u = |v: Option<u64>, w: usize| match v {
            Some(x) => format!("{x:>w$}"),
            None => format!("{:>w$}", "-"),
        };

        println!(
            "{:<5} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {:>4}",
            q.id,
            fmt_opt_f(naive_res.as_ref().map(|x| x.median_ms), 9, 1),
            fmt_opt_f(opt_res.as_ref().map(|x| x.median_ms), 9, 1),
            match speedup {
                Some(s) => format!("{s:>6.2}x"),
                None => format!("{:>7}", "-"),
            },
            fmt_opt_u(naive_res.as_ref().map(|x| x.get_requests), 6),
            fmt_opt_u(opt_res.as_ref().map(|x| x.get_requests), 6),
            fmt_opt_f(naive_res.as_ref().map(|x| x.transferred_mb), 7, 1),
            fmt_opt_f(opt_res.as_ref().map(|x| x.transferred_mb), 7, 1),
            fmt_opt_f(naive_res.as_ref().map(|x| x.effective_mb_s), 8, 1),
            fmt_opt_f(opt_res.as_ref().map(|x| x.effective_mb_s), 8, 1),
            fmt_opt_u(
                opt_res
                    .as_ref()
                    .or(naive_res.as_ref())
                    .map(|x| x.max_inflight),
                5
            ),
            if exact_ok { "OK" } else { "FAIL" },
        );

        reports.push(ObjectStoreQueryReport {
            id: q.id.to_string(),
            rows: local_rows.len(),
            exact_match: exact_ok,
            naive: naive_res,
            optimized: opt_res,
            speedup,
        });
    }

    println!("{}", "-".repeat(114));
    let total_naive_mb = total_naive_bytes as f64 / 1_000_000.0;
    let total_opt_mb = total_opt_bytes as f64 / 1_000_000.0;
    let total_naive_mb_s = if total_naive_ms > 0.0 {
        total_naive_mb / (total_naive_ms / 1000.0)
    } else {
        0.0
    };
    let total_opt_mb_s = if total_opt_ms > 0.0 {
        total_opt_mb / (total_opt_ms / 1000.0)
    } else {
        0.0
    };
    let total_speedup = if total_naive_ms > 0.0 && total_opt_ms > 0.0 {
        format!("{:>6.2}x", total_naive_ms / total_opt_ms)
    } else {
        format!("{:>7}", "-")
    };
    println!(
        "{:<5} | {:>9.1} | {:>9.1} | {} | {:>6} | {:>6} | {:>7.1} | {:>7.1} | {:>8.1} | {:>8.1} | {:>5} | {}/{}",
        "TOTAL",
        total_naive_ms,
        total_opt_ms,
        total_speedup,
        total_naive_gets,
        total_opt_gets,
        total_naive_mb,
        total_opt_mb,
        total_naive_mb_s,
        total_opt_mb_s,
        peak_inflight,
        exact_matches,
        total_queries,
    );

    if let Some(json_path) = &args.json_out {
        if let Some(parent) = json_path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| {
                BenchError::internal(format!("Failed to create parent {}: {e}", parent.display()))
            })?;
        }
        let report = ObjectStoreSimReport {
            engine: "Goose".to_string(),
            sf: args.sf,
            threads: args.threads,
            morsel_size: args.morsel_size,
            ttfb_ms: args.ttfb_ms,
            ttfb_jitter_ms: args.ttfb_jitter_ms,
            stream_mbps: args.stream_mbps,
            nic_mbps: args.nic_mbps,
            io_concurrency: args.io_concurrency,
            prefetch_morsels: args.prefetch_morsels,
            coalesce_gap_kb: args.coalesce_gap_kb,
            stripe_mb: args.stripe_mb,
            queries: reports,
        };
        let payload = serde_json::to_string_pretty(&report)
            .map_err(|e| BenchError::internal(format!("Failed to serialize report: {e}")))?;
        std::fs::write(json_path, payload).map_err(|e| {
            BenchError::internal(format!("Failed to write {}: {e}", json_path.display()))
        })?;
        println!(
            "Wrote object-store simulation JSON report to {}",
            json_path.display()
        );
    }

    if exact_matches != total_queries {
        return Err(BenchError::internal(format!(
            "Object-store simulation correctness mismatch: {exact_matches}/{total_queries} matched"
        ))
        .into());
    }
    Ok(())
}

fn main() -> exn::Result<(), BenchError> {
    let args = parse_args()?;
    let paths = ensure_ssb_dataset(
        &args.data_dir,
        args.sf,
        args.row_group_size,
        args.shards,
        args.threads,
        args.regen,
    )?;
    if args.gen_only {
        return Ok(());
    }

    let cfg = ExecutionConfig::default()
        .with_num_drivers(args.threads)
        .with_morsel_size(args.morsel_size)
        .with_batch_size(4_096);

    if args.object_store_sim {
        return run_object_store_sim_benchmark(&args, &paths, &cfg);
    }

    let t_open = Instant::now();
    let mut ctx = SessionContext::with_config(cfg.clone());
    ctx.register_parquet("ddate", paths.ddate.clone())
        .map_err(BenchError::from_dataframe)?;
    ctx.register_parquet("customer", paths.customer.clone())
        .map_err(BenchError::from_dataframe)?;
    ctx.register_parquet("supplier", paths.supplier.clone())
        .map_err(BenchError::from_dataframe)?;
    ctx.register_parquet("part", paths.part.clone())
        .map_err(BenchError::from_dataframe)?;
    ctx.register_parquet("lineorder", paths.lineorder.clone())
        .map_err(BenchError::from_dataframe)?;
    println!(
        "Opened 5 Parquet tables in {:.2} ms",
        t_open.elapsed().as_secs_f64() * 1000.0
    );

    println!(
        "Running SSB SF={} benchmark (threads={}, morsel_size={}, batch_size={}, warmup={}, runs={})",
        args.sf, args.threads, args.morsel_size, cfg.batch_size, args.warmup, args.runs
    );

    let session = goose_dataframe::Database::from_context(ctx.fork())
        .session(Default::default())
        .map_err(BenchError::from_dataframe)?;
    let mut reports = Vec::new();
    for q in SSB_QUERIES {
        if let Some(filter) = &args.query_filter
            && !filter.iter().any(|f| f.eq_ignore_ascii_case(q.id))
        {
            continue;
        }

        let logical = ctx
            .query_logical_plan(q.sql)
            .map_err(BenchError::from_dataframe)?;
        let optimized = ctx
            .optimize_logical(&logical)
            .map_err(BenchError::from_dataframe)?;
        let opt_plan = optimized.display_tree();
        let phys_plan = ctx
            .physical_query_plan(&logical)
            .map_err(BenchError::from_dataframe)?
            .display_tree();
        let out_schema = Arc::new(optimized.schema());
        let columns: Vec<String> = out_schema.fields.iter().map(|f| f.name.clone()).collect();

        let mut warmup_ms = 0.0;
        for w in 0..args.warmup {
            let t0 = Instant::now();
            let _ = session
                .query(q.sql, &[])
                .map_err(BenchError::from_dataframe)?
                .collect_with_profile()
                .map_err(BenchError::from_dataframe)?;
            if w == 0 {
                warmup_ms = t0.elapsed().as_secs_f64() * 1000.0;
            }
        }

        let mut runs_ms = Vec::with_capacity(args.runs);
        let mut captured_batches = Vec::new();
        let mut captured_profile = None;
        for r in 0..args.runs {
            let t0 = Instant::now();
            let (batches, profile) = session
                .query(q.sql, &[])
                .map_err(BenchError::from_dataframe)?
                .collect_with_profile()
                .map_err(BenchError::from_dataframe)?;
            let elapsed = t0.elapsed().as_secs_f64() * 1000.0;
            runs_ms.push(elapsed);
            if r == args.runs - 1 {
                captured_batches = batches;
                captured_profile = Some(profile);
            }
        }

        let mut sorted_times = runs_ms.clone();
        sorted_times.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let median_ms = sorted_times[sorted_times.len() / 2];
        let mean_ms = runs_ms.iter().sum::<f64>() / (runs_ms.len() as f64);

        let combined = RowVector::concat(Arc::clone(&out_schema), &captured_batches)
            .map_err(BenchError::from_vector)?;
        let num_rows = combined.num_rows;
        let max_rows = 2000usize;
        let take_rows = num_rows.min(max_rows);
        let mut rows_json = Vec::with_capacity(take_rows);
        for r in 0..take_rows {
            let row_vals = combined.get_row(r);
            rows_json.push(row_vals.iter().map(scalar_to_json).collect());
        }

        let prof = captured_profile.unwrap();
        println!(
            "  {:<5} | median {:>8.2} ms | warmup {:>8.2} ms | rows {:>4} | runs {:?}",
            q.id,
            median_ms,
            warmup_ms,
            num_rows,
            runs_ms
                .iter()
                .map(|x| format!("{x:.1}"))
                .collect::<Vec<_>>()
        );

        reports.push(QueryReport {
            id: q.id.to_string(),
            sql: q.sql.trim().to_string(),
            warmup_ms,
            runs_ms,
            median_ms,
            mean_ms,
            num_rows,
            columns,
            rows: rows_json,
            truncated_rows: num_rows > max_rows,
            optimized_logical_plan: opt_plan,
            physical_plan: phys_plan,
            profile: JsonProfile::from_exec(&prof),
        });
    }

    if let Some(json_path) = &args.json_out {
        if let Some(parent) = json_path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| {
                BenchError::internal(format!("Failed to create parent {}: {e}", parent.display()))
            })?;
        }
        let report = SsbReport {
            engine: "Goose".to_string(),
            sf: args.sf,
            threads: args.threads,
            morsel_size: args.morsel_size,
            batch_size: cfg.batch_size,
            row_group_size: args.row_group_size,
            data_dir: args.data_dir.display().to_string(),
            queries: reports,
        };
        let payload = serde_json::to_string_pretty(&report)
            .map_err(|e| BenchError::internal(format!("Failed to serialize report: {e}")))?;
        std::fs::write(json_path, payload).map_err(|e| {
            BenchError::internal(format!("Failed to write {}: {e}", json_path.display()))
        })?;
        println!("Wrote JSON report to {}", json_path.display());
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shard_ranges_cover_the_rows_once() {
        for (rows, shards) in [(19, 4), (4, 7), (600_000_000, 50)] {
            let bounds: Vec<_> = (0..shards)
                .map(|s| shard_row_range(s, shards, rows))
                .collect();
            assert_eq!(bounds[0].0, 0);
            assert_eq!(bounds.last().unwrap().1, rows);
            assert!(bounds.windows(2).all(|pair| pair[0].1 == pair[1].0));
            assert!(
                bounds
                    .iter()
                    .all(|(start, end)| (end - start).abs_diff(rows / shards) <= 1)
            );
        }
    }

    #[test]
    fn interrupted_generation_is_not_reused() {
        let dir = std::env::temp_dir().join(format!("goose-ssb-incomplete-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        std::fs::write(dir.join(".ssb-incomplete"), "").unwrap();
        let result = ensure_ssb_dataset(&dir, 100, 8192, 50, 4, false);
        std::fs::remove_dir_all(&dir).unwrap();
        assert!(result.err().unwrap().message.contains("incomplete"));
    }
}
