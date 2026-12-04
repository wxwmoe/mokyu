use super::{MAX_RANGE, ordered, visit_runs};
use std::ops::Range;

#[test]
fn sparse_reads_bound_total_overfetch() {
    let mib = 1024 * 1024;
    let plan = |members: &[(u8, Range<u64>)], cap| {
        let mut result = Vec::new();
        visit_runs(&ordered(members.iter().cloned()), cap, |_, span, _| {
            result.push(span)
        });
        result
    };
    let gap = 16 * 1024;
    let pair = [(0, 0..mib), (0, mib + gap..2 * mib + gap)];
    assert_eq!(plan(&pair, 0).len(), 2);
    assert_eq!(plan(&pair, 65536), [0..2 * mib + gap]);
    assert_eq!(plan(&[(0, 0..100), (0, 112..212)], 65536).len(), 2);
    assert_eq!(plan(&[(0, 0..mib), (1, mib..2 * mib)], 65536).len(), 2);
    assert_eq!(
        plan(&[(0, 0..MAX_RANGE), (0, MAX_RANGE..MAX_RANGE + 1)], 65536).len(),
        2
    );
    let wider = [
        (0, 0..mib),
        (0, mib + 40000..2 * mib + 40000),
        (0, 2 * mib + 80000..3 * mib + 80000),
    ];
    assert_eq!(plan(&wider, 65536).len(), 2);
}

#[test]
fn sparse_reads_keep_adjacent_members_together_at_the_range_limit() {
    use super::Window;
    let pack = uuid::Uuid::nil();
    let mib = 1024 * 1024;
    let after_gap = mib + 2048;
    let members = [
        (pack, 0..mib),
        (pack, after_gap..after_gap + 16 * mib),
        (pack, after_gap + 16 * mib..after_gap + MAX_RANGE),
    ];
    let window = Window::new(members);
    assert!(window.sparse.is_empty());
    let adjacent = &window.groups[&(pack, after_gap, after_gap + 16 * mib)];
    assert_eq!(adjacent.range, after_gap..after_gap + MAX_RANGE);
}
