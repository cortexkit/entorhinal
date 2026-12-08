//! Unified diffs with byte-preserving lines and fixed three-line context.

use std::collections::{HashMap, HashSet};
use std::fmt::Write;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Edit {
    Keep,
    Delete,
    Insert,
}

pub(super) fn unified(path: &str, old: Option<&str>, new: Option<&str>) -> String {
    let old_name = old.map_or_else(|| "/dev/null".to_owned(), |_| format!("a/{path}"));
    let new_name = new.map_or_else(|| "/dev/null".to_owned(), |_| format!("b/{path}"));
    let mut out = format!("--- {old_name}\n+++ {new_name}\n");
    let old: Vec<_> = old.unwrap_or_default().split_inclusive('\n').collect();
    let new: Vec<_> = new.unwrap_or_default().split_inclusive('\n').collect();
    let mut ids = HashMap::new();
    let (a, b) = (intern(&mut ids, &old), intern(&mut ids, &new));
    let shared_a: HashSet<_> = a.iter().copied().collect();
    let shared_b: HashSet<_> = b.iter().copied().collect();
    // Lines absent from the other side must be edits in every shortest script.
    // Removing them from the search avoids exhausting Myers' frontier on mostly
    // unrelated files, without changing the minimal edit count.
    let common_a: Vec<_> = a
        .iter()
        .copied()
        .filter(|id| shared_b.contains(id))
        .collect();
    let common_b: Vec<_> = b
        .iter()
        .copied()
        .filter(|id| shared_a.contains(id))
        .collect();
    let mut common = Vec::new();
    script(&common_a, &common_b, &mut common);
    let mut edits = Vec::new();
    let (mut i, mut j) = (0, 0);
    for edit in common {
        flush_unmatched(&a, &b, &shared_a, &shared_b, &mut i, &mut j, &mut edits);
        edits.push(edit);
        i += usize::from(edit != Edit::Insert);
        j += usize::from(edit != Edit::Delete);
    }
    flush_unmatched(&a, &b, &shared_a, &shared_b, &mut i, &mut j, &mut edits);

    let mut starts = Vec::with_capacity(edits.len() + 1);
    let (mut i, mut j) = (0, 0);
    let mut hunks: Vec<(usize, usize)> = Vec::new();
    for (index, edit) in edits.iter().enumerate() {
        starts.push((i, j));
        i += usize::from(*edit != Edit::Insert);
        j += usize::from(*edit != Edit::Delete);
        if *edit != Edit::Keep {
            let start = index.saturating_sub(3);
            let end = (index + 4).min(edits.len());
            if let Some((_, prev_end)) = hunks.last_mut().filter(|(_, prev_end)| start <= *prev_end)
            {
                *prev_end = end;
            } else {
                hunks.push((start, end));
            }
        }
    }
    starts.push((i, j));
    for (start, end) in hunks {
        let (old_start, new_start) = starts[start];
        let (old_count, new_count) = (starts[end].0 - old_start, starts[end].1 - new_start);
        let old_line = old_start + usize::from(old_count != 0);
        let new_line = new_start + usize::from(new_count != 0);
        writeln!(out, "@@ -{old_line},{old_count} +{new_line},{new_count} @@").unwrap();
        for (&edit, &(i, j)) in edits[start..end].iter().zip(&starts[start..end]) {
            let (mark, line) = match edit {
                Edit::Keep => (' ', old[i]),
                Edit::Delete => ('-', old[i]),
                Edit::Insert => ('+', new[j]),
            };
            out.push(mark);
            out.push_str(line);
            if !line.ends_with('\n') {
                out.push_str("\n\\ No newline at end of file\n");
            }
        }
    }
    out
}

fn intern<'a>(ids: &mut HashMap<&'a str, usize>, lines: &[&'a str]) -> Vec<usize> {
    lines
        .iter()
        .map(|&line| {
            let next = ids.len();
            *ids.entry(line).or_insert(next)
        })
        .collect()
}

fn flush_unmatched(
    a: &[usize],
    b: &[usize],
    shared_a: &HashSet<usize>,
    shared_b: &HashSet<usize>,
    i: &mut usize,
    j: &mut usize,
    edits: &mut Vec<Edit>,
) {
    while a.get(*i).is_some_and(|id| !shared_b.contains(id)) {
        edits.push(Edit::Delete);
        *i += 1;
    }
    while b.get(*j).is_some_and(|id| !shared_a.contains(id)) {
        edits.push(Edit::Insert);
        *j += 1;
    }
}

fn script(a: &[usize], b: &[usize], edits: &mut Vec<Edit>) {
    let prefix = a.iter().zip(b).take_while(|(a, b)| a == b).count();
    let (a, b) = (&a[prefix..], &b[prefix..]);
    edits.extend(std::iter::repeat_n(Edit::Keep, prefix));
    let suffix = a
        .iter()
        .rev()
        .zip(b.iter().rev())
        .take_while(|(a, b)| a == b)
        .count();
    let (a, b) = (&a[..a.len() - suffix], &b[..b.len() - suffix]);
    if b.is_empty() {
        edits.extend(std::iter::repeat_n(Edit::Delete, a.len()));
    } else if a.is_empty() {
        edits.extend(std::iter::repeat_n(Edit::Insert, b.len()));
    } else if let Some((x, y)) =
        bisect(a, b).filter(|&(x, y)| (x, y) != (0, 0) && (x, y) != (a.len(), b.len()))
    {
        script(&a[..x], &b[..y], edits);
        script(&a[x..], &b[y..], edits);
    } else {
        edits.extend(std::iter::repeat_n(Edit::Delete, a.len()));
        edits.extend(std::iter::repeat_n(Edit::Insert, b.len()));
    }
    edits.extend(std::iter::repeat_n(Edit::Keep, suffix));
}

/// Grow the forward and backward Myers frontiers until a shortest path meets.
/// Each recursion retains only the crossing, so no edit trace grows quadratically.
fn bisect(a: &[usize], b: &[usize]) -> Option<(usize, usize)> {
    let (n, m) = (a.len() as isize, b.len() as isize);
    let delta = n - m;
    let odd = delta % 2 != 0;
    let max = (n + m + 1) / 2;
    let index = |k| (max + 1 + k) as usize;
    let mut front = vec![-1; index(max + 1) + 1];
    let mut back = front.clone();
    front[index(1)] = 0;
    back[index(1)] = 0;
    for d in 0..=max {
        for k in (-d..=d).step_by(2) {
            let mut x = frontier(&front, d, k, index);
            let mut y = x - k;
            while x < n && y < m && a[x as usize] == b[y as usize] {
                x += 1;
                y += 1;
            }
            front[index(k)] = x;
            let other = delta - k;
            if odd && other.abs() < d && back[index(other)] >= 0 && x + back[index(other)] >= n {
                return Some((x as usize, y as usize));
            }
        }
        for k in (-d..=d).step_by(2) {
            let mut x = frontier(&back, d, k, index);
            let mut y = x - k;
            while x < n && y < m && a[(n - x - 1) as usize] == b[(m - y - 1) as usize] {
                x += 1;
                y += 1;
            }
            back[index(k)] = x;
            let other = delta - k;
            if !odd && other.abs() <= d && front[index(other)] >= 0 && x + front[index(other)] >= n
            {
                let x = front[index(other)];
                return Some((x as usize, (x - other) as usize));
            }
        }
    }
    None
}

fn frontier(trace: &[isize], d: isize, k: isize, index: impl Fn(isize) -> usize) -> isize {
    if k == -d || (k != d && trace[index(k - 1)] < trace[index(k + 1)]) {
        trace[index(k + 1)]
    } else {
        trace[index(k - 1)] + 1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_update_myers_script_is_minimal_on_repeated_lines() {
        fn distance(a: &[usize], b: &[usize]) -> usize {
            let mut row: Vec<_> = (0..=b.len()).collect();
            for (i, a) in a.iter().enumerate() {
                let mut diagonal = row[0];
                row[0] = i + 1;
                for (j, b) in b.iter().enumerate() {
                    let above = row[j + 1];
                    row[j + 1] = if a == b {
                        diagonal
                    } else {
                        1 + above.min(row[j])
                    };
                    diagonal = above;
                }
            }
            row[b.len()]
        }
        for i in 1usize..64 {
            for j in 1usize..64 {
                let seq = |x: usize| (0..x.ilog2()).map(|y| (x >> y) & 1).collect::<Vec<_>>();
                let (a, b) = (seq(i), seq(j));
                let mut edits = Vec::new();
                script(&a, &b, &mut edits);
                let (mut x, mut y, mut cost) = (0, 0, 0);
                for edit in edits {
                    match edit {
                        Edit::Keep => {
                            assert_eq!(a[x], b[y]);
                            x += 1;
                            y += 1;
                        }
                        Edit::Delete => {
                            x += 1;
                            cost += 1;
                        }
                        Edit::Insert => {
                            y += 1;
                            cost += 1;
                        }
                    }
                }
                assert_eq!(
                    (x, y, cost),
                    (a.len(), b.len(), distance(&a, &b)),
                    "{a:?}, {b:?}"
                );
            }
        }
    }

    #[test]
    fn catalog_update_unified_hunks_have_three_context_lines() {
        let old = "a\nb\nc\nd\nold\nf\ng\nh\ni\nj\nk\nl\nm\nlast\no\np\nq\nr\n";
        let new = old.replace("old", "new").replace("last", "final");
        assert_eq!(
            unified("hunks", Some(old), Some(&new)),
            concat!(
                "--- a/hunks\n+++ b/hunks\n",
                "@@ -2,7 +2,7 @@\n b\n c\n d\n-old\n+new\n f\n g\n h\n",
                "@@ -11,7 +11,7 @@\n k\n l\n m\n-last\n+final\n o\n p\n q\n",
            )
        );
    }
}
