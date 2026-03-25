//! Strongly-typed ID newtypes used by the OpenCode API.
//!
//! Each ID validates a prefix at construction time.

use crate::Error;
use std::fmt;

macro_rules! id_newtype {
    ($name:ident, $pattern:expr) => {
        #[doc = concat!("Strongly-typed `", stringify!($name), "` wrapper.")]
        #[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
        #[repr(transparent)]
        pub struct $name(String);

        impl $name {
            /// Constructs an ID and validates its expected prefix.
            pub fn new(id: String) -> Result<Self, Error> {
                if id.starts_with($pattern) {
                    Ok(Self(id))
                } else {
                    Err(Error::invalid_id(stringify!($name), id))
                }
            }

            /// Returns the raw string value.
            pub fn as_str(&self) -> &str {
                &self.0
            }

            /// Consumes the ID and returns the raw inner string.
            pub fn into_inner(self) -> String {
                self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }

        impl serde::Serialize for $name {
            fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
            where
                S: serde::Serializer,
            {
                serializer.serialize_str(&self.0)
            }
        }

        impl<'de> serde::Deserialize<'de> for $name {
            fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                let raw = String::deserialize(deserializer)?;
                Self::new(raw).map_err(serde::de::Error::custom)
            }
        }
    };
}

id_newtype!(ProjectId, "prj");
id_newtype!(SessionId, "ses");
id_newtype!(MessageId, "msg");
id_newtype!(PartId, "prt");
id_newtype!(PermissionId, "per");
id_newtype!(QuestionId, "que");
id_newtype!(PtyId, "pty");
id_newtype!(ProviderId, "");
id_newtype!(WorkspaceId, "wrk");
