//! Rust port of the gateway's prompt tool schema module, `src/prompt-tool-schema.mjs`.

pub mod js;
pub mod limits;
pub mod port;

pub use limits::PromptToolLimits;
pub use port::{
    SchemaErr, compile_output_schema, compile_output_schema_detailed, compile_prompt_tools,
    compile_prompt_tools_with_limits,
};
