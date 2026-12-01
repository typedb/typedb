/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::ops::RangeInclusive;

use itertools::Itertools;

#[derive(Debug, Copy, Clone, PartialEq, Eq, Ord, PartialOrd)]
pub struct PrefixID {
    pub(crate) byte: u8,
}

impl PrefixID {
    pub const LENGTH: usize = 1;
    pub const MAX: u8 = u8::MAX;

    pub const fn new(byte: u8) -> Self {
        PrefixID { byte }
    }
    pub const fn to_bytes(&self) -> [u8; PrefixID::LENGTH] {
        [self.byte]
    }
}

macro_rules! make_prefix_enum {
    ($($name:ident => $byte:literal = $hex:literal, $width:expr, $domain:expr);* $(;)?) => {
        // assert that $byte and $hex are the same literal
        $(const _: [(); $byte] = [(); $hex];)*

        #[derive(Copy, Clone, Debug, Hash, Eq, PartialEq, Ord, PartialOrd)]
        pub enum Prefix {
            $($name = $byte,)*
        }

        impl Prefix {
            pub const ALL: &'static [Prefix] = &[$(Self::$name,)*];

            const BY_PREFIX_ID: [Option<Prefix>; 1 << u8::BITS] = {
                let mut by_prefix_id = [None; 1 << u8::BITS];
                $(by_prefix_id[$byte] = Some(Self::$name);)*
                by_prefix_id
            };

            pub const fn prefix_id(&self) -> PrefixID {
                match self {
                    $(Self::$name => PrefixID::new($byte),)*
                }
            }

            pub const fn successor_prefix_id(&self) -> PrefixID {
                match self {
                    $(Self::$name => PrefixID::new($byte + 1),)*
                }
            }

            #[inline]
            pub fn from_prefix_id(prefix: PrefixID) -> Option<Self> {
                Self::BY_PREFIX_ID[prefix.byte as usize]
            }

            ///
            /// Return true if we expect all keys within this exact prefix to have the same width.
            /// Note: two different prefixes with fixed width are not necessarily the same fixed widths!
            ///
            pub const fn fixed_width_keys(&self) -> bool {
                let width = match self {
                    $(Self::$name => $width,)*
                };
                matches!(width, Width::Fixed)
            }

            pub const fn is_schema(&self) -> bool {
                let domain = match self {
                    $(Self::$name => $domain,)*
                };
                matches!(domain, Domain::Schema)
            }
        }
    };
}

enum Width {
    Fixed,
    Variable,
}

enum Domain {
    Schema,
    Data,
}

const _: () =
    assert!(Prefix::MIN_OBJECT_TYPE_PREFIX.prefix_id().byte < Prefix::MAX_OBJECT_TYPE_PREFIX.prefix_id().byte);

impl Prefix {
    pub const MIN_OBJECT_TYPE_PREFIX: Prefix = Prefix::VertexEntityType;
    pub const MAX_OBJECT_TYPE_PREFIX: Prefix = Prefix::VertexRelationType;

    pub fn schema_byte_ranges() -> Vec<RangeInclusive<u8>> {
        let mut ranges: Vec<RangeInclusive<u8>> = Vec::new();
        let mut current: Option<(u8, u8)> = None;
        for prefix in Self::ALL.iter().copied().sorted_by_key(|p| p.prefix_id()) {
            let byte = prefix.prefix_id().byte;
            if prefix.is_schema() {
                current = Some(match current {
                    Some((start, _)) => (start, byte),
                    None => (byte, byte),
                });
            } else if let Some((start, end)) = current.take() {
                ranges.push(start..=end);
            }
        }
        if let Some((start, end)) = current {
            ranges.push(start..=end);
        }
        ranges
    }
}

make_prefix_enum! {
    // Reserved: 0-9 = 0x00-0x09
    VertexEntityType => 10 = 0x0A, Width::Fixed, Domain::Schema;
    VertexRelationType => 11 = 0x0B, Width::Fixed, Domain::Schema;
    VertexAttributeType => 12 = 0x0C, Width::Fixed, Domain::Schema;
    VertexRoleType => 15 = 0x0F, Width::Fixed, Domain::Schema;
    DefinitionStruct => 20 = 0x14, Width::Fixed, Domain::Schema;
    DefinitionFunction => 21 = 0x15, Width::Fixed, Domain::Schema;

    // All objects are stored consecutively for iteration
    VertexEntity => 30 = 0x1E, Width::Fixed, Domain::Data;
    VertexRelation => 31 = 0x1F, Width::Fixed, Domain::Data;
    VertexAttribute => 32 = 0x20, Width::Variable, Domain::Data;

    RBACRole => 80 = 0x50, Width::Fixed, Domain::Schema;
    RBACAccess => 81 = 0x51, Width::Fixed, Domain::Schema;
    RBACAccessReverse => 82 = 0x52, Width::Fixed, Domain::Schema;

    EdgeSub => 100 = 0x64, Width::Fixed, Domain::Schema;
    EdgeSubReverse => 101 = 0x65, Width::Fixed, Domain::Schema;
    EdgeOwns => 102 = 0x66, Width::Fixed, Domain::Schema;
    EdgeOwnsReverse => 103 = 0x67, Width::Fixed, Domain::Schema;
    EdgePlays => 104 = 0x68, Width::Fixed, Domain::Schema;
    EdgePlaysReverse => 105 = 0x69, Width::Fixed, Domain::Schema;
    EdgeRelates => 106 = 0x6A, Width::Fixed, Domain::Schema;
    EdgeRelatesReverse => 107 = 0x6B, Width::Fixed, Domain::Schema;

    EdgeHas => 130 = 0x82, Width::Variable, Domain::Data;
    EdgeHasReverse => 131 = 0x83, Width::Variable, Domain::Data;
    EdgeLinks => 132 = 0x84, Width::Fixed, Domain::Data;
    EdgeLinksReverse => 133 = 0x85, Width::Fixed, Domain::Data;
    EdgeLinksIndex => 140 = 0x8C, Width::Fixed, Domain::Data;

    PropertyTypeVertex => 160 = 0xA0, Width::Fixed, Domain::Schema;
    PropertyTypeEdge => 162 = 0xA2, Width::Fixed, Domain::Schema;
    PropertyObjectVertex => 163 = 0xA3, Width::Fixed, Domain::Data;
    PropertyFunction => 164 = 0xA4, Width::Fixed, Domain::Schema;
    PropertyRBACRole => 165 = 0xA5, Width::Fixed, Domain::Schema;

    IndexLabelToType => 182 = 0xB6, Width::Variable, Domain::Schema;
    IndexNameToDefinitionStruct => 183 = 0xB7, Width::Variable, Domain::Schema;
    IndexNameToDefinitionFunction => 184 = 0xB8, Width::Variable, Domain::Schema;
    IndexNameToRBACRole => 185 = 0xB9, Width::Variable, Domain::Schema;

    IndexValueToStruct => 190 = 0xBE, Width::Variable, Domain::Data;
    // Reserved: 200-255 = 0xC8-0xFF
}
