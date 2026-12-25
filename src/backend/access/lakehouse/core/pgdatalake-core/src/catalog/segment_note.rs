//! The note a published snapshot carries about the ledger segments in it
//! (spec 15 §4.3.1).
//!
//! After a crash or a lost reply the publisher reads these notes to learn
//! which segments already landed. A note lists the segments and holds digests
//! of their content, because a rewound ledger issues an id again for other
//! rows (module 03). It stays in every later `metadata.json`, so it has a
//! budget, which limits a publish batch, as its data files do.
//!
//! Up to [`PLAIN_SEGMENTS`] segments the note lists each id and one digest per
//! segment. Above that it stores the ids as steps and one digest per
//! [`GROUP_SEGMENTS`] segments. Readers see one model for both and for notes
//! written before per-segment digests: groups of segments, each judged whole.

use std::collections::BTreeMap;

/// The ids of a plain note, comma-separated and ascending.
pub(crate) const SEGMENT_IDS_KEY: &str = "pgdatalake.segment-ids";

/// One digest per listed segment of a plain note, in its order (module 03, "A
/// ledger rewound under its identity"): the first 8 bytes, as 16 hex digits,
/// of SHA-256 over the segment's `(seg_id, octet_length(payload),
/// sha256(payload))` triple.
pub(crate) const SEGMENT_DIGESTS_KEY: &str = "pgdatalake.segment-digests";

/// The ids of a compact note: the first id, then the steps between ids, equal
/// steps in a row written once (`1001+1*3599+5`).
pub(crate) const SEGMENT_STEPS_KEY: &str = "pgdatalake.segment-steps";

/// One digest per [`GROUP_SEGMENTS`] segments of a compact note: the same 8
/// bytes over the triples of the group's segments in id order. The last group
/// may be shorter.
pub(crate) const SEGMENT_GROUP_DIGESTS_KEY: &str = "pgdatalake.segment-group-digests";

/// The most segments of a plain note: about 10 KB at the widest ids.
pub(crate) const PLAIN_SEGMENTS: usize = 256;

/// Segments under one digest of a compact note. A ledger restored to a point
/// before its last commits publishes again what is left of a group it lost a
/// segment of: at most one less than this.
pub(crate) const GROUP_SEGMENTS: usize = 16;

/// Budget of a compact note: its two values together.
const NOTE_BYTES: usize = 32 * 1024;

/// The most segments a compact note may list, whatever its size. Ids in steps
/// can cost next to nothing, and a reader expands them.
const MAX_SEGMENTS: usize = 65_536;

/// A digest and its separator.
const DIGEST_BYTES: usize = 17;

/// How many segments share one digest in a batch of `segments`.
#[must_use]
pub fn group_size(segments: usize) -> usize {
    if segments <= PLAIN_SEGMENTS {
        1
    } else {
        GROUP_SEGMENTS
    }
}

/// How many of `ids`, ascending, go into the next batch: as many as its note
/// has room for.
#[must_use]
pub fn batch_len(ids: &[i64]) -> usize {
    if ids.len() <= PLAIN_SEGMENTS {
        return ids.len();
    }
    let mut steps = StepWriter::default();
    for (taken, id) in ids.iter().enumerate() {
        steps.push(*id);
        let digests = (taken / GROUP_SEGMENTS + 1) * DIGEST_BYTES;
        if taken == MAX_SEGMENTS || steps.len() + digests > NOTE_BYTES {
            return taken;
        }
    }
    ids.len()
}

/// Segments judged together. `digest` is over all of them, as 16 hex digits or
/// the full 64; None when the note holds no evidence of their content.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct SegmentGroup {
    pub segments: Vec<i64>,
    pub digest: Option<String>,
}

/// Write the note of `ids`, ascending, and their `digests`, one per
/// [`group_size`] segments; an empty `digests` writes the ids alone.
pub(crate) fn write(summary: &mut BTreeMap<String, String>, ids: &[i64], digests: &[String]) {
    let (ids_key, ids_text, digests_key) = if ids.len() <= PLAIN_SEGMENTS {
        let text = ids.iter().map(i64::to_string).collect::<Vec<_>>().join(",");
        (SEGMENT_IDS_KEY, text, SEGMENT_DIGESTS_KEY)
    } else {
        let mut steps = StepWriter::default();
        for id in ids {
            steps.push(*id);
        }
        (SEGMENT_STEPS_KEY, steps.finish(), SEGMENT_GROUP_DIGESTS_KEY)
    };
    summary.insert(ids_key.into(), ids_text);
    if !digests.is_empty() {
        summary.insert(digests_key.into(), digests.join(","));
    }
}

/// The segments a snapshot's note lists. Empty when it has none or it does not
/// parse: such a snapshot carries nothing, which can only make a publisher
/// emit, never adopt.
#[must_use]
pub(crate) fn listed(summary: &BTreeMap<String, String>) -> Vec<i64> {
    match (summary.get(SEGMENT_IDS_KEY), summary.get(SEGMENT_STEPS_KEY)) {
        (Some(plain), _) => plain
            .split(',')
            .filter_map(|part| part.trim().parse::<i64>().ok())
            .collect(),
        (None, Some(steps)) => parse_steps(steps).unwrap_or_default(),
        (None, None) => Vec::new(),
    }
}

/// The note as groups. `whole` is the digest over every listed segment, which
/// judges a note without its own digests, or with malformed ones, as one group.
#[must_use]
pub(crate) fn groups(
    summary: &BTreeMap<String, String>,
    whole: Option<&String>,
) -> Vec<SegmentGroup> {
    let segments = listed(summary);
    let (key, size) = if summary.contains_key(SEGMENT_IDS_KEY) {
        (SEGMENT_DIGESTS_KEY, 1)
    } else {
        (SEGMENT_GROUP_DIGESTS_KEY, GROUP_SEGMENTS)
    };
    let expected = segments.len().div_ceil(size);
    match summary
        .get(key)
        .and_then(|text| parse_digests(text, expected))
    {
        Some(digests) => segments
            .chunks(size)
            .zip(digests)
            .map(|(chunk, digest)| SegmentGroup {
                segments: chunk.to_vec(),
                digest: Some(digest),
            })
            .collect(),
        None if segments.is_empty() => Vec::new(),
        None => vec![SegmentGroup {
            segments,
            digest: whole.filter(|d| is_digest(d, 64)).cloned(),
        }],
    }
}

/// `expected` comma-separated digests of 16 hex digits, else None.
#[must_use]
pub(crate) fn parse_digests(text: &str, expected: usize) -> Option<Vec<String>> {
    let digests: Vec<String> = text.split(',').map(|d| d.trim().to_owned()).collect();
    (digests.len() == expected && digests.iter().all(|d| is_digest(d, 16))).then_some(digests)
}

/// A caller compares as many digits as it is given, so a digest has its full
/// length or is none.
fn is_digest(text: &str, digits: usize) -> bool {
    text.len() == digits && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Builds the ids of a compact note one at a time and knows their length.
#[derive(Default)]
struct StepWriter {
    text: String,
    last: Option<i64>,
    /// The open run: a step and how often it repeats.
    run: Option<(i64, usize)>,
}

impl StepWriter {
    fn push(&mut self, id: i64) {
        let Some(last) = self.last.replace(id) else {
            self.text = id.to_string();
            return;
        };
        let step = id - last;
        self.run = match self.run {
            Some((open, count)) if open == step => Some((open, count + 1)),
            _ => {
                let closed = self.open_run();
                self.text.push_str(&closed);
                Some((step, 1))
            }
        };
    }

    fn open_run(&self) -> String {
        match self.run {
            None => String::new(),
            Some((step, 1)) => format!("+{step}"),
            Some((step, count)) => format!("+{step}*{count}"),
        }
    }

    fn len(&self) -> usize {
        self.text.len() + self.open_run().len()
    }

    fn finish(self) -> String {
        let open = self.open_run();
        self.text + &open
    }
}

/// The ids of [`SEGMENT_STEPS_KEY`], strictly: positive, ascending, within
/// `bigint` and [`MAX_SEGMENTS`]; None for anything else.
fn parse_steps(text: &str) -> Option<Vec<i64>> {
    let positive = |part: &str| -> Option<i64> {
        (!part.starts_with('0') && !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()))
            .then(|| part.parse::<i64>().ok())
            .flatten()
    };
    let mut parts = text.split('+');
    let mut id = positive(parts.next()?)?;
    let mut ids = vec![id];
    for part in parts {
        let (step, count) = match part.split_once('*') {
            Some((step, count)) => (positive(step)?, usize::try_from(positive(count)?).ok()?),
            None => (positive(part)?, 1),
        };
        if count > MAX_SEGMENTS - ids.len() {
            return None;
        }
        for _ in 0..count {
            id = id.checked_add(step)?;
            ids.push(id);
        }
    }
    Some(ids)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digests(count: usize) -> Vec<String> {
        (0..count).map(|i| format!("{i:016x}")).collect()
    }

    fn note(ids: &[i64], digests: &[String]) -> BTreeMap<String, String> {
        let mut summary = BTreeMap::new();
        write(&mut summary, ids, digests);
        summary
    }

    /// A batch of at most 256 segments keeps the note every library reads.
    #[test]
    fn a_small_batch_writes_the_plain_note() {
        let ids: Vec<i64> = (1..=256).collect();
        let summary = note(&ids, &digests(256));
        assert_eq!(summary.len(), 2);
        assert!(summary[SEGMENT_IDS_KEY].starts_with("1,2,3,"));
        assert_eq!(listed(&summary), ids);
        let groups = groups(&summary, None);
        assert_eq!(groups.len(), 256);
        assert_eq!(groups[255].segments, vec![256]);
        assert_eq!(groups[255].digest.as_deref(), Some("00000000000000ff"));
    }

    #[test]
    fn a_large_batch_round_trips_in_groups() {
        // two tables taking turns, a gap, and an uneven end
        let mut ids: Vec<i64> = (0..300).map(|i| 1_000_000 + 2 * i).collect();
        ids.extend([1_000_700, 1_000_701, 1_000_705]);
        let summary = note(&ids, &digests(19));
        assert_eq!(summary[SEGMENT_STEPS_KEY], "1000000+2*299+102+1+4");
        assert!(!summary.contains_key(SEGMENT_IDS_KEY));
        assert_eq!(listed(&summary), ids);
        let groups = groups(&summary, Some(&"ff".repeat(32)));
        assert_eq!(groups.len(), 19);
        assert_eq!(groups[0].segments, ids[..16]);
        assert_eq!(groups[18].segments, ids[288..]);
        assert_eq!(groups[18].digest.as_deref(), Some("0000000000000012"));
    }

    /// Notes older than their digests, or with malformed ones, are judged by
    /// the digest over the whole list; without that there is no evidence.
    #[test]
    fn a_note_without_its_digests_is_one_group() {
        let whole = "ab".repeat(32);
        for ids in [vec![2, 3], (1..=300).collect::<Vec<i64>>()] {
            let mut summary = note(&ids, &[]);
            let one = |digest: Option<String>| {
                vec![SegmentGroup {
                    segments: ids.clone(),
                    digest,
                }]
            };
            assert_eq!(groups(&summary, Some(&whole)), one(Some(whole.clone())));
            assert_eq!(groups(&summary, None), one(None));
            for short in ["", "ab", &whole[1..], "AB"] {
                assert_eq!(groups(&summary, Some(&short.to_owned())), one(None));
            }
            for key in [SEGMENT_DIGESTS_KEY, SEGMENT_GROUP_DIGESTS_KEY] {
                summary.insert(key.into(), "0011223344556677".into());
            }
            assert_eq!(groups(&summary, Some(&whole)), one(Some(whole.clone())));
        }
        assert_eq!(groups(&BTreeMap::new(), Some(&whole)), Vec::new());
    }

    #[test]
    fn malformed_steps_list_nothing() {
        for text in [
            "",
            "+1",
            "0",
            "01",
            "-1",
            "1+0",
            "1+-1",
            "1++1",
            "1+1*",
            "1+1*0",
            "1+*2",
            "1+1*2*3",
            "1 +1",
            "1+1*01",
            "9223372036854775807+1",
            "1+9223372036854775807",
            "1+1*65536",
            "1+1*99999999999999999999",
            "1,2",
        ] {
            let summary = BTreeMap::from([(SEGMENT_STEPS_KEY.to_owned(), text.to_owned())]);
            assert_eq!(listed(&summary), Vec::<i64>::new(), "{text}");
            assert_eq!(
                groups(&summary, Some(&"ab".repeat(32))),
                Vec::new(),
                "{text}"
            );
        }
        assert_eq!(parse_steps("1+1*65535").map(|ids| ids.len()), Some(65_536));
    }

    /// The batch is the longest prefix whose note fits, whatever the ids.
    #[test]
    fn a_batch_fills_its_note_and_no_more() {
        let contiguous: Vec<i64> = (1..=100_000).collect();
        let mut scattered = vec![1_000_000_000_000_000_000];
        for i in 1..20_000_i64 {
            scattered.push(scattered[scattered.len() - 1] + 1_000_000 + i);
        }
        for ids in [&contiguous, &scattered] {
            let taken = batch_len(ids);
            assert!(taken > PLAIN_SEGMENTS && taken < ids.len());
            let size = |count: usize| {
                let summary = note(&ids[..count], &digests(count.div_ceil(GROUP_SEGMENTS)));
                assert_eq!(listed(&summary), ids[..count]);
                summary.values().map(String::len).sum::<usize>() + 1
            };
            assert!(size(taken) <= NOTE_BYTES, "{}", size(taken));
            assert!(size(taken + 1) > NOTE_BYTES);
        }
        assert!(batch_len(&contiguous) > 18_000);
        assert_eq!(batch_len(&contiguous[..256]), 256);
        assert_eq!(batch_len(&contiguous[..3_600]), 3_600);
        assert_eq!(batch_len(&[]), 0);
    }
}
