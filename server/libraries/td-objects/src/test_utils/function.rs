//
// Copyright 2026 Tabsdata Inc.
//

use crate::dxo::function::FunctionRegister;
use crate::types::basic::{
    BundleId, ConnectionKind, Decorator, FunctionName, FunctionRuntimeValues, ReuseFrozen,
    TableNameDto,
};
use std::fmt::Debug;

impl FunctionRegister {
    pub fn transformer<N>(name: N, tables: &[&str]) -> Self
    where
        N: TryInto<FunctionName>,
        N::Error: Debug,
    {
        Self::declared(name, Decorator::Transformer, None, tables)
    }

    pub fn publisher<N>(name: N, connection: &str, tables: &[&str]) -> Self
    where
        N: TryInto<FunctionName>,
        N::Error: Debug,
    {
        let connection = ConnectionKind::try_from(connection).unwrap();
        Self::declared(name, Decorator::Publisher, Some(connection), tables)
    }

    fn declared<N>(
        name: N,
        decorator: Decorator,
        connection: Option<ConnectionKind>,
        tables: &[&str],
    ) -> Self
    where
        N: TryInto<FunctionName>,
        N::Error: Debug,
    {
        let tables = tables
            .iter()
            .map(|table| TableNameDto::try_from(*table).unwrap())
            .collect::<Vec<_>>();
        Self {
            name: name.try_into().unwrap(),
            description: "d".try_into().unwrap(),
            bundle_id: BundleId::default(),
            snippet: "s".try_into().unwrap(),
            decorator,
            connector: None,
            connection,
            base_path: None,
            dependencies: None,
            triggers: None,
            tables: (!tables.is_empty()).then_some(tables),
            table_types: None,
            parent_tables: None,
            runtime_values: FunctionRuntimeValues::try_from("rv").unwrap(),
            reuse_frozen_tables: ReuseFrozen::FALSE,
            enabled: None,
            workers: None,
            child_functions: None,
        }
    }
}
