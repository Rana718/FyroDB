#[macro_export]
macro_rules! string_enum {
    (
        $(#[$meta:meta])*
        $vis:vis enum $name:ident {
            default = $default:ident;

            $($variant:ident => $value:literal),* $(,)?
        }
    ) => {
        $(#[$meta])*
        $vis enum $name {
            $($variant),*
        }

        impl $name {
            pub const COUNT: usize = 0 $(+ { let _ = stringify!($variant); 1 })*;

            pub fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $value),*
                }
            }

            pub fn from_bytes(value: &[u8]) -> Self {
                use std::sync::OnceLock;
                use foldhash::HashMap;
                use $crate::utils::util::upper_word;

                /// By the name as one word; the length tells a name from one with zeros after it.
                static MAP: OnceLock<HashMap<u128, (usize, $name)>> = OnceLock::new();
                let map = MAP.get_or_init(|| {
                    let names: &[(&str, $name)] = &[$(($value, $name::$variant)),*];
                    let word = |name: &str| upper_word(name.as_bytes()).expect("a short name");
                    names.iter().map(|&(name, id)| (word(name), (name.len(), id))).collect()
                });
                upper_word(value)
                    .and_then(|word| map.get(&word))
                    .filter(|(len, _)| *len == value.len())
                    .map_or(Self::$default, |(_, id)| *id)
            }
        }

        impl From<String> for $name {
            #[inline(always)]
            fn from(value: String) -> Self {
                Self::from_bytes(value.as_bytes())
            }
        }

        impl From<&str> for $name {
            #[inline(always)]
            fn from(value: &str) -> Self {
                Self::from_bytes(value.as_bytes())
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                self.as_str()
            }
        }
    };
}
