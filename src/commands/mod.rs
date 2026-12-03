macro_rules! commands {
    ($( $name:ident : $wire:literal $(, $arg:ident)* ; )*) => {
        impl crate::walsy::Walsy {
            $(
                #[allow(unused_mut)]
                pub async fn $name(&self $(, $arg: impl Into<serde_json::Value>)*)
                    -> Result<serde_json::Value, crate::error::WalsyError> {
                    let mut args = vec![serde_json::Value::String($wire.to_string())];
                    $(args.push($arg.into());)*
                    self.run_value(self.build(args)).await
                }
            )*
        }
        impl crate::pipeline::Pipeline {
            $(
                #[allow(unused_mut)]
                pub fn $name(&mut self $(, $arg: impl Into<serde_json::Value>)*) -> &mut Self {
                    let mut args = vec![serde_json::Value::String($wire.to_string())];
                    $(args.push($arg.into());)*
                    self.push(crate::command::Cmd::new(args, self.command_options()))
                }
            )*
        }
    };
}

pub mod array;
pub mod bit;
pub mod geo;
pub mod hashes;
pub mod hll;
pub mod json;
pub mod keys;
pub mod lists;
pub mod scripts;
pub mod server;
pub mod sets;
pub mod streams;
pub mod strings;
pub mod zsets;
