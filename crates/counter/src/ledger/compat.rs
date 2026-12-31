use super::{Notice, Order};
use serde::de::value::{MapAccessDeserializer, SeqAccessDeserializer};
use serde::de::{DeserializeSeed, IntoDeserializer, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;

struct WithIdentity<S> {
    seq: S,
    index: usize,
    client: usize,
    time: usize,
}

impl<'de, S: SeqAccess<'de>> SeqAccess<'de> for WithIdentity<S> {
    type Error = S::Error;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, S::Error> {
        let index = self.index;
        self.index += 1;
        if index == self.client {
            return seed.deserialize(().into_deserializer()).map(Some);
        }
        if index == self.time {
            return seed.deserialize(0u64.into_deserializer()).map(Some);
        }
        self.seq.next_element_seed(seed)
    }
}

macro_rules! ledger_record {
    ($record:ident, $length:literal, $client:literal, $time:literal) => {
        impl Serialize for $record {
            fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                Self::serialize(self, s)
            }
        }

        impl<'de> Deserialize<'de> for $record {
            fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                struct Record;
                impl<'de> Visitor<'de> for Record {
                    type Value = $record;

                    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                        f.write_str(stringify!($record))
                    }

                    fn visit_map<M: MapAccess<'de>>(self, map: M) -> Result<Self::Value, M::Error> {
                        $record::deserialize(MapAccessDeserializer::new(map))
                    }

                    fn visit_seq<S: SeqAccess<'de>>(self, seq: S) -> Result<Self::Value, S::Error> {
                        if seq.size_hint() == Some($length) {
                            let old = WithIdentity {
                                seq,
                                index: 0,
                                client: $client,
                                time: $time,
                            };
                            $record::deserialize(SeqAccessDeserializer::new(old))
                        } else {
                            $record::deserialize(SeqAccessDeserializer::new(seq))
                        }
                    }
                }
                d.deserialize_any(Record)
            }
        }
    };
}

ledger_record!(Order, 14, 2, 15);
ledger_record!(Notice, 24, 6, 7);
