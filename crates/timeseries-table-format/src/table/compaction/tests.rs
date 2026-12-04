use super::*;
use crate::{
    IndexValue,
    coverage::EntityIdentity,
    metadata::logical_schema::LogicalTimestampUnit,
    table::test_util::{make_table_meta_with_unit, utc_datetime},
};

const MIB: u64 = 1 << 20;

fn single(values: &[&str]) -> SegmentEntityLayout {
    SegmentEntityLayout::Single(
        EntityIdentity::try_new(values.iter().map(|&value| value.into()).collect()).unwrap(),
    )
}

fn segment(path: &str, minute: u32, size: u64) -> SegmentMeta {
    let time = IndexValue::Timestamp(utc_datetime(2025, 1, 1, 0, minute, 0));
    SegmentMeta {
        path: path.to_owned(),
        format: Default::default(),
        entity_layout: single(&["AAPL"]),
        index_min: time.clone(),
        index_max: time,
        row_count: 100,
        file_size: Some(size),
        coverage_path: None,
    }
}

fn snapshot(segments: impl IntoIterator<Item = SegmentMeta>) -> TableState {
    TableState {
        version: 7,
        table_meta: make_table_meta_with_unit(LogicalTimestampUnit::Millis),
        segments: segments.into_iter().map(|s| (s.path.clone(), s)).collect(),
        table_coverage: None,
    }
}

fn paths<'a>(group: &CompactionGroup<'a>) -> Vec<&'a str> {
    group.inputs.iter().map(|s| s.path.as_str()).collect()
}

#[test]
fn default_target_merges_and_splits_into_balanced_outputs() {
    for (files, size, expected) in [
        (1, 80 * MIB, None),
        (8, 100 * MIB, Some(1)),
        (24, 100 * MIB, Some(3)),
        (1, 1075 * MIB, None),
        (1, 2458 * MIB, Some(3)),
        (2, 600 * MIB, Some(1)),
    ] {
        let state = snapshot((0..files).map(|i| segment(&i.to_string(), i, size)));
        let plan = plan_compaction(&state, None).unwrap();
        assert_eq!(plan.len(), usize::from(expected.is_some()));
        if let Some(count) = expected {
            assert_eq!(plan[0].inputs.len(), files as usize);
            assert_eq!(plan[0].planned_output_count, count);
            let bytes = u64::from(files) * size;
            let outputs = snapshot((0..count).map(|i| {
                let size = bytes / count + u64::from(i < bytes % count);
                segment(&i.to_string(), i as u32, size)
            }));
            assert!(plan_compaction(&outputs, None).unwrap().is_empty());
        }
    }
}

#[test]
fn exact_thresholds_and_unknown_sizes_separate_adjacent_runs() {
    let mut unknown = segment("unknown", 4, 0);
    unknown.file_size = None;
    let state = snapshot([
        segment("first", 0, 74),
        segment("second", 1, 74),
        segment("at-lower-limit", 2, 75),
        segment("isolated", 3, 60),
        unknown,
        segment("third", 5, 15),
        segment("fourth", 6, 16),
        segment("at-upper-limit", 7, 180),
        segment("large", 8, 181),
        segment("trailing", 9, 5),
    ]);
    let plan = plan_compaction(&state, NonZeroU64::new(100)).unwrap();
    let groups: Vec<_> = plan
        .iter()
        .map(|g| (paths(g), g.planned_output_count))
        .collect();
    assert_eq!(
        groups,
        [
            (vec!["first", "second"], 1),
            (vec!["third", "fourth"], 1),
            (vec!["large"], 2),
        ]
    );
}

#[test]
fn groups_by_complete_identity_then_index_bounds_then_path() {
    let mut segments = [
        segment("early-b", 0, 10),
        segment("early-a", 0, 10),
        segment("wide", 0, 10),
        segment("late", 5, 10),
        segment("other-2", 2, 10),
        segment("other-1", 1, 10),
        segment("mixed", 3, 300),
        segment("no-entity", 4, 300),
    ];
    segments[2].index_max = segments[3].index_min.clone();
    for s in &mut segments[..4] {
        s.entity_layout = single(&["AAPL", "X"]);
    }
    for s in &mut segments[4..6] {
        s.entity_layout = single(&["AAPL", "Y"]);
    }
    segments[6].entity_layout = SegmentEntityLayout::Mixed;
    segments[7].entity_layout = SegmentEntityLayout::NotApplicable;

    let forward = snapshot(segments.clone());
    let reverse = snapshot(segments.into_iter().rev());
    let plan = plan_compaction(&forward, NonZeroU64::new(100)).unwrap();
    assert_eq!(
        plan,
        plan_compaction(&reverse, NonZeroU64::new(100)).unwrap()
    );
    assert_eq!(
        plan.iter().map(paths).collect::<Vec<_>>(),
        [
            vec!["early-a", "early-b", "wide", "late"],
            vec!["other-1", "other-2"],
        ]
    );
}

#[test]
fn split_outputs_and_live_files_merge_together_in_index_order_per_entity() {
    let mut mixed_1 = segment("mixed-1", 1, 20);
    let mut mixed_2 = segment("mixed-2", 3, 20);
    mixed_1.entity_layout = SegmentEntityLayout::Mixed;
    mixed_2.entity_layout = SegmentEntityLayout::Mixed;
    let state = snapshot([mixed_1, segment("live-a", 2, 10), mixed_2]);

    let mut b1 = segment("b1", 1, 10);
    let mut b2 = segment("b2", 3, 10);
    b1.entity_layout = single(&["MSFT"]);
    b2.entity_layout = b1.entity_layout.clone();
    let outputs = [b2, segment("a2", 3, 10), b1, segment("a1", 1, 10)];

    let plan = plan_compaction_with_split_outputs(&state, &outputs, None).unwrap();
    assert_eq!(
        plan.iter()
            .map(|g| (paths(g), g.planned_output_count))
            .collect::<Vec<_>>(),
        [(vec!["a1", "live-a", "a2"], 1), (vec!["b1", "b2"], 1)]
    );
}

#[test]
fn no_split_outputs_still_plans_compaction_of_live_files() {
    let state = snapshot([segment("first", 0, 10), segment("second", 1, 10)]);
    let plan = plan_compaction_with_split_outputs(&state, [], None).unwrap();
    assert_eq!(plan.len(), 1);
    assert_eq!(paths(&plan[0]), ["first", "second"]);
    assert_eq!(plan[0].planned_output_count, 1);
}

#[test]
fn byte_math_handles_large_totals_and_limits_splits_to_available_rows() {
    let state = snapshot((0..4).map(|i| segment(&i.to_string(), i, u64::MAX / 2)));
    let plan = plan_compaction(&state, Some(NonZeroU64::MAX)).unwrap();
    assert_eq!(plan.len(), 1);
    assert_eq!(plan[0].planned_output_count, 2);

    let mut two = segment("two-rows", 1, u64::MAX);
    two.row_count = 2;
    let mut one = segment("one-row", 2, u64::MAX);
    one.row_count = 1;
    let state = snapshot([one, two]);
    let plan = plan_compaction(&state, NonZeroU64::new(1)).unwrap();
    assert_eq!(plan.len(), 1);
    assert_eq!(paths(&plan[0]), ["two-rows"]);
    assert_eq!(plan[0].planned_output_count, 2);
}

#[test]
fn invalid_bounds_return_an_error_instead_of_a_partial_plan() {
    let mut bad = segment("invalid", 2, 300);
    bad.index_max = segment("earlier", 1, 0).index_min;
    let state = snapshot([segment("candidate", 0, 300), bad]);
    assert!(matches!(
        plan_compaction(&state, NonZeroU64::new(100)),
        Err(IndexValueError::InvalidBounds { .. })
    ));
}
