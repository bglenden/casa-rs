// SPDX-License-Identifier: LGPL-3.0-or-later

use super::points::{Pixels, connected};

const UNASSIGNED: usize = usize::MAX;
const AMBIGUOUS: usize = usize::MAX - 1;

pub(super) fn levels(threshold: f32, maximum: f32, count: usize) -> Vec<f32> {
    if count < 2 {
        return vec![threshold; count];
    }
    let lo = f64::from(threshold);
    let hi = f64::from(maximum);
    let steps = (count - 1) as f64;
    let top = hi - (hi - lo) / (3. * steps);
    (0..count)
        .map(|i| (lo + (top - lo) * (i as f64 / steps)) as f32)
        .collect()
}

struct Seed {
    position: Vec<usize>,
    level: usize,
    live: bool,
}

pub(super) fn deblend(
    pixels: &Pixels,
    island: &[usize],
    offsets: &[[isize; 3]],
    levels: &[f32],
    min_range: usize,
    visited: &mut [bool],
) -> Vec<Vec<usize>> {
    let mut labels = vec![UNASSIGNED; island.len()];
    let mut ambiguous_group = vec![UNASSIGNED; island.len()];
    let mut tied_groups: Vec<Vec<usize>> = Vec::new();
    let mut seeds: Vec<Seed> = Vec::new();
    let mut order: Vec<usize> = Vec::new();
    let local = |point: usize| {
        island
            .binary_search(&point)
            .expect("connected inside the island")
    };

    for (level, &threshold) in levels.iter().enumerate().rev() {
        for &point in island {
            visited[point] = false;
        }
        let contours = connected(
            pixels,
            island.iter().copied(),
            offsets,
            |point| pixels.samples[point].value >= threshold,
            visited,
        );
        let mut existing = Vec::new();
        let mut merging = Vec::new();
        let mut new = Vec::new();
        for contour in contours {
            let group = contour
                .iter()
                .map(|&point| local(point))
                .collect::<Vec<_>>();
            let offspring = order
                .iter()
                .copied()
                .filter(|label| group.iter().any(|&point| labels[point] == *label))
                .collect::<Vec<_>>();
            match offspring.len() {
                0 => new.push(group),
                1 => existing.push((group, offspring[0])),
                _ => merging.push((group, offspring)),
            }
        }

        order.clear();
        if min_range > 1 {
            for (group, children) in &merging {
                for &child in children {
                    if seeds[child].level - level >= min_range {
                        continue;
                    }
                    let closest = children
                        .iter()
                        .copied()
                        .filter(|&other| other != child && seeds[other].live)
                        .min_by_key(|&other| {
                            distance(&seeds[child].position, &seeds[other].position)
                        });
                    let Some(closest) = closest else { break };
                    for &point in group {
                        if labels[point] == child {
                            labels[point] = closest;
                        }
                    }
                    seeds[child].live = false;
                }
            }
        }

        for (group, children) in merging {
            let live_children = children
                .into_iter()
                .filter(|&seed| seeds[seed].live)
                .collect::<Vec<_>>();
            if let [only] = live_children.as_slice() {
                for point in group {
                    labels[point] = *only;
                }
                order.push(*only);
                continue;
            }
            if live_children.is_empty() {
                continue;
            }
            // Search only this contour's labeled seeds so unrelated nearby
            // contours cannot orphan or hijack pixels inside this blend.
            let mut earlier = group
                .iter()
                .copied()
                .filter(|&point| labels[point] < AMBIGUOUS)
                .map(|point| LabeledPixel {
                    position: position(pixels, island[point]),
                    label: labels[point],
                    split_axis: 0,
                })
                .collect::<Vec<_>>();
            partition(&mut earlier, pixels.rank());
            let mut group_id = None;
            for point in group {
                if labels[point] == UNASSIGNED {
                    let mut nearest = Nearest {
                        key: (249, pixels.rank() + 1),
                        first: UNASSIGNED,
                        label: UNASSIGNED,
                    };
                    nearest.search(position(pixels, island[point]), &earlier);
                    if nearest.label == AMBIGUOUS {
                        let id = *group_id.get_or_insert_with(|| {
                            let id = tied_groups.len();
                            tied_groups.push(live_children.clone());
                            id
                        });
                        labels[point] = AMBIGUOUS;
                        ambiguous_group[point] = id;
                    } else if live_children.contains(&nearest.label) {
                        labels[point] = nearest.label;
                    }
                }
            }
            order.extend(live_children);
        }

        for (group, label) in existing {
            for point in group {
                labels[point] = label;
            }
            order.push(label);
        }
        for group in new {
            let mut position = vec![0u128; pixels.rank()];
            for &point in &group {
                for (sum, at) in position.iter_mut().zip(pixels.position(island[point])) {
                    *sum += at as u128;
                }
                labels[point] = seeds.len();
            }
            let position = position
                .into_iter()
                .map(|sum| (sum / group.len() as u128) as usize)
                .collect();
            order.push(seeds.len());
            seeds.push(Seed {
                position,
                level,
                live: true,
            });
        }
    }

    for (point, label) in labels.iter_mut().enumerate() {
        if *label == AMBIGUOUS {
            let pos = pixels.position(island[point]);
            let scoped = tied_groups.get(ambiguous_group[point]).and_then(|group| {
                group
                    .iter()
                    .copied()
                    .filter(|&seed| seeds[seed].live)
                    .min_by_key(|&seed| distance(&pos, &seeds[seed].position))
            });
            let resolved = scoped.or_else(|| {
                seeds
                    .iter()
                    .enumerate()
                    .filter(|(_, seed)| seed.live)
                    .min_by_key(|(_, seed)| distance(&pos, &seed.position))
                    .map(|(seed, _)| seed)
            });
            if let Some(seed) = resolved {
                *label = seed;
            }
        }
    }

    let mut by_seed = vec![Vec::new(); seeds.len()];
    for (&point, label) in island.iter().zip(labels) {
        if label < AMBIGUOUS {
            by_seed[label].push(point);
        }
    }
    order
        .into_iter()
        .map(|seed| std::mem::take(&mut by_seed[seed]))
        .filter(|region| !region.is_empty())
        .collect()
}

fn position(pixels: &Pixels, point: usize) -> [usize; 3] {
    let index = pixels.samples[point].index;
    std::array::from_fn(|axis| {
        if axis < pixels.rank() {
            pixels.coordinate(index, axis)
        } else {
            0
        }
    })
}

struct LabeledPixel {
    position: [usize; 3],
    label: usize,
    split_axis: usize,
}

// Store a balanced spatial tree in place. Splitting on the widest axis also
// prunes distant pixels on narrow strips and planar plateaus.
fn partition(points: &mut [LabeledPixel], rank: usize) {
    if points.len() < 2 {
        return;
    }
    let mut lower = [usize::MAX; 3];
    let mut upper = [0; 3];
    for point in points.iter() {
        for axis in 0..rank {
            lower[axis] = lower[axis].min(point.position[axis]);
            upper[axis] = upper[axis].max(point.position[axis]);
        }
    }
    let axis = (0..rank)
        .max_by_key(|&axis| upper[axis] - lower[axis])
        .expect("spatial decomposition has at least two axes");
    let (left, median, right) =
        points.select_nth_unstable_by_key(points.len() / 2, |point| point.position[axis]);
    median.split_axis = axis;
    partition(left, rank);
    partition(right, rank);
}

struct Nearest {
    key: (usize, usize),
    first: usize,
    label: usize,
}

impl Nearest {
    fn search(&mut self, position: [usize; 3], points: &[LabeledPixel]) {
        let (left, rest) = points.split_at(points.len() / 2);
        let Some((point, right)) = rest.split_first() else {
            return;
        };
        let delta =
            std::array::from_fn::<_, 3, _>(|axis| position[axis].abs_diff(point.position[axis]));
        let radius = delta[0].max(delta[1]).max(delta[2]);
        let axes = delta.into_iter().filter(|&distance| distance != 0).count();
        let candidate = (radius, axes);
        if candidate < self.key {
            self.key = candidate;
            self.first = point.label;
            self.label = point.label;
        } else if candidate == self.key && self.first != point.label {
            self.label = AMBIGUOUS;
        }
        let axis = point.split_axis;
        let (near, far) = if position[axis] < point.position[axis] {
            (left, right)
        } else {
            (right, left)
        };
        self.search(position, near);
        if delta[axis] <= self.key.0 {
            self.search(position, far);
        }
    }
}

fn distance(a: &[usize], b: &[usize]) -> u128 {
    a.iter().zip(b).fold(0u128, |sum, (&a, &b)| {
        let delta = a.abs_diff(b) as u128;
        sum.saturating_add(delta * delta)
    })
}

#[cfg(test)]
mod tests {
    use casa_coordinates::{CoordinateSystem, LinearCoordinate};
    use casa_images::PagedImage;
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    use super::super::super::read_window::PixelSections;
    use super::super::super::{SubimageOptions, SubimagePlan};
    use super::super::points::{Pixels, connected, neighborhood};
    use super::{deblend, levels};

    #[test]
    fn levels_at_f32_max_stay_finite_and_monotonic() {
        let lvls = levels(0.0, f32::MAX, 11);
        assert_eq!(lvls.len(), 11);
        assert!(lvls.iter().all(|v| v.is_finite()), "overflowed: {lvls:?}");
        assert!(lvls.windows(2).all(|pair| pair[0] <= pair[1]));
    }

    #[test]
    fn deblend_isolates_merging_contour_from_unrelated_nearby_contour() {
        // Two peaks A=(2,6), B=(8,6) merge at level 1 (value 4.0) with a rim pixel
        // at (5,3) (distance 3 from A/B). Unrelated contour C=(5,1) is only 2 pixels
        // away from (5,3) and only joins the island at level 0 (value 1.0).
        // Previously, C's pixels in the island-wide KD-tree beat A/B for (5,3),
        // leaving (5,3) UNASSIGNED at level 1 and misassigning it to C at level 0.
        let mut arr = ArrayD::zeros(IxDyn(&[12, 10]).f());
        // Bridge connecting C to A/B at level 0 (value 1.0)
        for y in 1..=6 {
            arr[IxDyn(&[5, y])] = 1.0;
        }
        // Unrelated strong peak C at (5, 1)
        arr[IxDyn(&[5, 1])] = 10.0;
        // Merging contour at level 1 (value 4.0): A=(2,6), B=(8,6), rim=(5,3..=6) and (4,3)
        for x in 2..=8 {
            arr[IxDyn(&[x, 6])] = 4.0;
        }
        for y in 3..=6 {
            arr[IxDyn(&[5, y])] = 4.0;
        }
        arr[IxDyn(&[4, 3])] = 4.0;
        arr[IxDyn(&[2, 6])] = 10.0;
        arr[IxDyn(&[8, 6])] = 10.0;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("blend.im");
        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(LinearCoordinate::new(
            2,
            vec!["x".into(), "y".into()],
            vec!["pix".into(); 2],
        ));
        let mut img = PagedImage::<f32>::create(vec![12, 10], coords, &path).unwrap();
        img.put_slice(&arr, &[0, 0]).unwrap();
        img.save().unwrap();

        let plan = SubimagePlan::new(
            &img,
            None,
            SubimageOptions {
                region: None,
                dropdeg: true,
                keepaxes: &[],
            },
        )
        .unwrap();
        let reader = PixelSections {
            image: &img,
            selection: &plan.selection,
            mask: None,
        };
        let pixels = Pixels::read(&reader, &plan, 1.0).unwrap();
        let offsets = neighborhood(2, 1);
        let mut visited = vec![false; pixels.samples.len()];
        let islands = connected(
            &pixels,
            0..pixels.samples.len(),
            &offsets,
            |_| true,
            &mut visited,
        );
        assert_eq!(islands.len(), 1);

        let comps = deblend(
            &pixels,
            &islands[0],
            &offsets,
            &[1.0, 4.0, 9.0],
            1,
            &mut visited,
        );
        let c_region = comps
            .iter()
            .find(|reg| reg.iter().any(|&pt| pixels.position(pt) == [5, 1]))
            .expect("C region");
        for coord in [[5, 3], [4, 3]] {
            assert!(
                !c_region.iter().any(|&pt| pixels.position(pt) == coord),
                "unrelated contour C hijacked pixel {coord:?} belonging to merging contour A+B"
            );
        }
        let total_assigned: usize = comps.iter().map(Vec::len).sum();
        assert_eq!(total_assigned, islands[0].len());

        // With min_range=2, A+B merge at level 1 into a single live survivor while C stays separate.
        let merged = deblend(
            &pixels,
            &islands[0],
            &offsets,
            &[1.0, 4.0, 9.0],
            2,
            &mut visited,
        );
        assert_eq!(merged.len(), 2);
        let c_merged = merged
            .iter()
            .find(|reg| reg.iter().any(|&pt| pixels.position(pt) == [5, 1]))
            .expect("C region");
        assert!(!c_merged.iter().any(|&pt| pixels.position(pt) == [5, 3]));
        assert_eq!(merged.iter().map(Vec::len).sum::<usize>(), islands[0].len());
    }
}
