//! Configurable limits for prompt tool declaration compilation.

#![forbid(unsafe_code)]

use crate::port::{LIMIT_DECLARATION_BYTES, LIMIT_DECLARATION_NODES, LIMIT_TOOLS, SchemaErr};

/// Minimum allowed value for `max_tools`.
pub const MIN_MAX_TOOLS: usize = 1;
/// Maximum allowed value for `max_tools`.
pub const MAX_MAX_TOOLS: usize = 512;
/// Minimum allowed value for `max_declaration_bytes` (16 KiB).
pub const MIN_TOOL_DECLARATION_BYTES: usize = 16 * 1024;
/// Maximum allowed value for `max_declaration_bytes` (1 MiB).
pub const MAX_TOOL_DECLARATION_BYTES: usize = 1024 * 1024;
/// Upper ceiling for scaled aggregate JSON declaration nodes.
pub const MAX_TOOL_DECLARATION_NODES: usize = 32_768;

/// Configurable tool declaration limits for [`crate::compile_prompt_tools_with_limits`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PromptToolLimits {
    tools: usize,
    declaration_bytes: usize,
    declaration_nodes: usize,
}

impl Default for PromptToolLimits {
    fn default() -> Self {
        Self {
            tools: LIMIT_TOOLS,
            declaration_bytes: LIMIT_DECLARATION_BYTES,
            declaration_nodes: LIMIT_DECLARATION_NODES,
        }
    }
}

impl PromptToolLimits {
    /// Constructs validated prompt-tool limits and derives the scaled aggregate node ceiling.
    ///
    /// # Errors
    ///
    /// Returns [`SchemaErr`] with code `INVALID_MAX_TOOLS` if `max_tools` is outside `1..=512`,
    /// or `INVALID_MAX_TOOL_DECLARATION_BYTES` if `max_declaration_bytes` is outside
    /// `16_384..=1_048_576`.
    pub fn new(max_tools: usize, max_declaration_bytes: usize) -> Result<Self, SchemaErr> {
        if !(MIN_MAX_TOOLS..=MAX_MAX_TOOLS).contains(&max_tools) {
            return Err(SchemaErr::new(
                "INVALID_MAX_TOOLS",
                "INVALID_MAX_TOOLS",
                400,
                None,
            ));
        }
        if !(MIN_TOOL_DECLARATION_BYTES..=MAX_TOOL_DECLARATION_BYTES)
            .contains(&max_declaration_bytes)
        {
            return Err(SchemaErr::new(
                "INVALID_MAX_TOOL_DECLARATION_BYTES",
                "INVALID_MAX_TOOL_DECLARATION_BYTES",
                400,
                None,
            ));
        }
        let declaration_nodes = (max_declaration_bytes / 32).min(MAX_TOOL_DECLARATION_NODES);
        Ok(Self {
            tools: max_tools,
            declaration_bytes: max_declaration_bytes,
            declaration_nodes,
        })
    }

    /// Maximum number of tools allowed in one declaration array (`1..=512`).
    #[must_use]
    pub const fn max_tools(self) -> usize {
        self.tools
    }

    /// Maximum serialized byte size allowed for the declaration array (`16_384..=1_048_576`).
    #[must_use]
    pub const fn max_declaration_bytes(self) -> usize {
        self.declaration_bytes
    }

    /// Maximum aggregate JSON node count across the declaration array (`floor(bytes / 32).min(32_768)`).
    #[must_use]
    pub const fn max_declaration_nodes(self) -> usize {
        self.declaration_nodes
    }
}
