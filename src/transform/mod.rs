// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! JSON transformation pipeline

pub mod computed;
pub mod extractor;
pub mod field_mapping;
pub mod flatten;
pub mod mapping_builder;
pub mod remap_loader;
pub mod timestamp;
pub mod transformer;

pub use computed::{ComputedColumnCache, TableComputedColumns};
pub use extractor::{HeaderExtraction, HeaderExtractor};
pub use field_mapping::{FieldMappingRule, MappingAction, TableFieldMapping};
pub use flatten::flatten_value_owned;
pub use mapping_builder::{FieldMappingCache, MappingBuilder};
pub use remap_loader::BuiltinPreset;
pub use timestamp::{TimestampResult, TimestampValidator};
pub use transformer::{TransformResult, Transformer};
