// SPDX-License-Identifier: LGPL-3.0-or-later
//! Which order two stores keep one spectral window's channels in.
//!
//! A spectral window whose channels descend in frequency (negative channel
//! widths, as lower-sideband data are often stored) keeps that order in an
//! MSv2 and in casa-rs's own MSv4 conversion, which follow CASA's channel
//! numbering. XRADIO's converter writes every window in ascending frequency,
//! reversing the channel axis and making the widths positive. Both
//! conventions are allowed (#1014): the same window then holds the same
//! channels in opposite orders, and a [`Binding`](super::Binding) states
//! which, so a consumer carrying per-channel results from one store to the
//! other maps channel `c` to [`ChannelOrder::channel`].

use std::ops::Range;

use super::PartitionEntry;

/// How a partition's channels lie along another store's partition of the
/// same content ([`PartitionEntry::channel_order`],
/// [`Binding::channel_orders`](super::Binding::channel_orders)).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChannelOrder {
    /// Channel `c` is the other partition's channel `c`.
    Same,
    /// Channel `c` of `n` is the other partition's channel `n - 1 - c`.
    Reversed,
}

impl ChannelOrder {
    /// The other partition's channel holding channel `channel` of `count`.
    ///
    /// # Panics
    ///
    /// When `channel` is not below `count`.
    #[must_use]
    pub fn channel(self, channel: usize, count: usize) -> usize {
        assert!(channel < count, "channel {channel} of {count}");
        match self {
            Self::Same => channel,
            Self::Reversed => count - 1 - channel,
        }
    }

    /// The other partition's channels holding `channels` of `count`: the
    /// same channels, which run the other way along its axis when
    /// reversed.
    ///
    /// # Panics
    ///
    /// When `channels` does not lie within `count`.
    #[must_use]
    pub fn channels(self, channels: Range<usize>, count: usize) -> Range<usize> {
        assert!(
            channels.start <= channels.end && channels.end <= count,
            "channels {channels:?} of {count}"
        );
        match self {
            Self::Same => channels,
            Self::Reversed => count - channels.end..count - channels.start,
        }
    }
}

impl PartitionEntry {
    /// Whether `other` holds this partition's spectral and product content
    /// and in which channel order. Its frequency frame, correlation
    /// products (in order) and intents must be this partition's. Its
    /// channels are then in the same order when their frequencies and
    /// signed widths are this partition's, bit for bit
    /// ([`Self::same_content`]); reversed when its frequencies are this
    /// partition's in the reverse order and its widths have the same
    /// magnitudes in that order, bit for bit. XRADIO makes a descending
    /// window's widths positive as it reverses it, so a reversed window's
    /// widths may differ in sign; a window kept in its order must keep
    /// their sign too, as every producer does. The same order is
    /// preferred, so a partition of one channel, or of equal frequencies,
    /// is never reversed. `None` when the content differs.
    #[must_use]
    pub fn channel_order(&self, other: &Self) -> Option<ChannelOrder> {
        if self.frequency_frame != other.frequency_frame
            || self.correlations != other.correlations
            || self.intents != other.intents
            || self.frequencies_hz.len() != self.channel_widths_hz.len()
            || other.frequencies_hz.len() != other.channel_widths_hz.len()
        {
            return None;
        }
        let matches = |ours: &[f64], theirs: &[f64], reversed: bool, eq: fn(f64, f64) -> bool| {
            ours.len() == theirs.len()
                && if reversed {
                    ours.iter().rev().zip(theirs).all(|(&a, &b)| eq(a, b))
                } else {
                    ours.iter().zip(theirs).all(|(&a, &b)| eq(a, b))
                }
        };
        let exact = |a: f64, b: f64| a.is_finite() && b.is_finite() && a == b;
        let magnitude = |a: f64, b: f64| a.is_finite() && b.is_finite() && a.abs() == b.abs();
        if matches(&self.frequencies_hz, &other.frequencies_hz, false, exact) {
            if matches(
                &self.channel_widths_hz,
                &other.channel_widths_hz,
                false,
                exact,
            ) || (self.frequencies_hz.len() <= 1
                && matches(
                    &self.channel_widths_hz,
                    &other.channel_widths_hz,
                    false,
                    magnitude,
                ))
            {
                return Some(ChannelOrder::Same);
            }
            return None;
        }
        if matches(&self.frequencies_hz, &other.frequencies_hz, true, exact)
            && matches(
                &self.channel_widths_hz,
                &other.channel_widths_hz,
                true,
                magnitude,
            )
        {
            Some(ChannelOrder::Reversed)
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use casa_core::measures::frequency::FrequencyRef;

    use super::*;
    use crate::catalogue::tests::{observed, partition, session};
    use crate::catalogue::{BindingTolerance, PartitionId};

    /// `partition`'s three channels from 676 GHz at −1 MHz, and the same
    /// window as XRADIO writes it: ascending, its widths positive.
    fn descending_and_ascending() -> (PartitionEntry, PartitionEntry) {
        let mut descending = partition(0, &[0], &[0]);
        descending.frequencies_hz = vec![676.0e9, 676.0e9 - 1.0e6, 676.0e9 - 2.0e6];
        descending.channel_widths_hz = vec![-1.0e6; 3];
        let mut ascending = descending.clone();
        ascending.frequencies_hz.reverse();
        ascending.channel_widths_hz = vec![1.0e6; 3];
        (descending, ascending)
    }

    /// A window and its channels reversed bind either way, reversed; a
    /// window and itself in the same order; and anything else of the
    /// content not at all.
    #[test]
    fn a_window_binds_to_its_reversed_channels() {
        let (descending, ascending) = descending_and_ascending();
        assert_eq!(
            descending.channel_order(&ascending),
            Some(ChannelOrder::Reversed)
        );
        assert_eq!(
            ascending.channel_order(&descending),
            Some(ChannelOrder::Reversed)
        );
        assert_eq!(
            descending.channel_order(&descending),
            Some(ChannelOrder::Same)
        );
        let differs = |change: fn(&mut PartitionEntry)| {
            let mut other = ascending.clone();
            change(&mut other);
            descending.channel_order(&other)
        };
        assert_eq!(differs(|p| p.channel_widths_hz[0] = 2.0e6), None);
        assert_eq!(differs(|p| p.frequencies_hz[1] += 1.0), None);
        assert_eq!(differs(|p| p.frequency_frame = FrequencyRef::TOPO), None);
        assert_eq!(differs(|p| p.correlations.reverse()), None);
        assert_eq!(differs(|p| p.intents.push("CAL".to_string())), None);
        assert_eq!(differs(|p| p.frequencies_hz.truncate(2)), None);
        // One channel is the same channel either way: never reversed, even
        // when XRADIO flips a negative width positive.
        let mut one_neg = descending.clone();
        one_neg.frequencies_hz.truncate(1);
        one_neg.channel_widths_hz.truncate(1);
        let mut one_pos = one_neg.clone();
        one_pos.channel_widths_hz[0] = 1.0e6;
        assert_eq!(one_neg.channel_order(&one_neg), Some(ChannelOrder::Same));
        assert_eq!(one_neg.channel_order(&one_pos), Some(ChannelOrder::Same));
        // Equal-frequency multi-channel windows with opposite width signs do
        // not falsely report Reversed, and NaN never matches NaN.
        let mut equal_neg = partition(0, &[0], &[0]);
        equal_neg.frequencies_hz = vec![1.0e9, 1.0e9];
        equal_neg.channel_widths_hz = vec![-1.0e6, -1.0e6];
        let mut equal_pos = equal_neg.clone();
        equal_pos.channel_widths_hz = vec![1.0e6, 1.0e6];
        assert_eq!(equal_neg.channel_order(&equal_pos), None);
        let mut nan = one_pos.clone();
        nan.frequencies_hz[0] = f64::NAN;
        assert_eq!(nan.channel_order(&nan), None);
    }

    /// A catalogue binds to another holding its descending window
    /// ascending, either way round, and the binding records each
    /// partition's order. A catalogue holding the window both ways cannot
    /// tell which is meant, and the binding is refused.
    #[test]
    fn a_binding_records_each_partitions_channel_order() {
        let (descending, ascending) = descending_and_ascending();
        let other_window = partition(0, &[1], &[1]);
        let ours = observed(
            vec![session("p", None)],
            vec![descending.clone(), other_window.clone()],
        );
        let theirs = observed(
            vec![session("p", None)],
            vec![other_window.clone(), ascending.clone()],
        );
        // Each binding lists the orders of the catalogue bound from.
        for (a, b, orders) in [
            (&ours, &theirs, [ChannelOrder::Reversed, ChannelOrder::Same]),
            (&theirs, &ours, [ChannelOrder::Same, ChannelOrder::Reversed]),
        ] {
            let binding = a.bind_to(b, &BindingTolerance::EXACT).expect("binds");
            assert_eq!(binding.partitions, [PartitionId(1), PartitionId(0)]);
            assert_eq!(binding.channel_orders, orders);
        }
        let both = observed(vec![session("p", None)], vec![descending, ascending]);
        let refused = both
            .bind_to(&both, &BindingTolerance::EXACT)
            .expect_err("ambiguous");
        assert!(refused.to_string().contains("more than one"), "{refused}");
    }

    /// Channel `c` of `n` maps to `n - 1 - c` reversed; a range maps to the
    /// same channels, running the other way.
    #[test]
    fn channels_map_through_the_order() {
        assert_eq!(ChannelOrder::Same.channel(2, 64), 2);
        assert_eq!(ChannelOrder::Reversed.channel(0, 64), 63);
        assert_eq!(ChannelOrder::Reversed.channel(63, 64), 0);
        assert_eq!(ChannelOrder::Same.channels(2..6, 64), 2..6);
        assert_eq!(ChannelOrder::Reversed.channels(2..6, 64), 58..62);
        assert_eq!(ChannelOrder::Reversed.channels(0..64, 64), 0..64);
        assert_eq!(ChannelOrder::Reversed.channels(5..5, 8), 3..3);
        for order in [ChannelOrder::Same, ChannelOrder::Reversed] {
            let mapped = order.channels(2..6, 64);
            assert!((2..6).all(|channel| mapped.contains(&order.channel(channel, 64))));
            assert_eq!(mapped.len(), 4);
        }
    }
}
