//
// Copyright 2026 Tabsdata Inc.
//

use super::info::build_function_info;
use super::inputs::{DispatchPrefetch, resolve_input_tables};
use super::outputs::build_output_tables;
use td_database::access::{AccessMode, SeesProjectRows};
use td_database::domain::{Apiserver, DomainConnection};
use td_error::TdError;
use td_objects::dxo::physical_function_run::PhysicalFunctionRunToExecute;
use td_objects::dxo::worker_input::function::FunctionInput;
use td_storage::Storage;

/// One run's `FunctionInput`: its info, its input tables resolved to physical
/// versions and locations, and its output tables.
pub(crate) async fn build_function_input<S: SeesProjectRows, M: AccessMode>(
    conn: &mut DomainConnection<Apiserver, S, M>,
    storage: &Storage,
    f: &PhysicalFunctionRunToExecute,
    prefetch: &DispatchPrefetch,
) -> Result<FunctionInput, TdError> {
    let info = build_function_info(storage, f)?;
    let (system_input, input) = resolve_input_tables(conn, storage, f, prefetch).await?;
    let (system_output, output) = build_output_tables(storage, prefetch.output_tables_for(&f.id))?;

    Ok(FunctionInput {
        info,
        system_input,
        input,
        system_output,
        output,
    })
}
