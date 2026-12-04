/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */
use error::typedb_error;
use query::error::QueryError;

pub const SCHEMA: &str = include_str!("schema.tql");

fn is_valid_typeql_value(value: &str) -> bool {
    typeql::common::identifier::is_valid_label(value)
}

pub struct WrittenRowCount(usize);

impl std::ops::Deref for WrittenRowCount {
    type Target = usize;
    fn deref(&self) -> &usize {
        &self.0
    }
}

typedb_error! {
    pub SystemDBError(component = "System database", prefix = "SDB") {
        EmptyUpdate(1, "There is nothing to update"),
        IllegalQueryInput(2, "The specified input contains one or more illegal character(s)"),
        QueryFailed(3, "System database query could not be executed. The system database may not be fully initialised yet.", typedb_source: Box<QueryError>),
        UnexpectedParseFailed(4, "Parsing a system database query failed unexpectedly", typedb_source: typeql::Error),
    }
}

pub mod user_repository {
    use std::{collections::HashMap, sync::Arc};

    use answer::variable_value::VariableValue;
    use database::transaction::TransactionRead;
    use error::typedb_error;
    use storage::{durability_client::WALClient, snapshot::WriteSnapshot};
    use typeql::parse_query;
    use uuid::Uuid;

    use crate::{
        concepts::{Credential, PasswordHash, User},
        repositories::{SystemDBError, is_valid_typeql_value},
        util::{
            answer_util::get_string,
            query_util::{execute_read_pipeline, execute_write_pipeline},
            transaction_util::TxManagers,
        },
    };

    pub const MAX_USERNAME_LENGTH: usize = 255;

    pub fn list(tx: TransactionRead<WALClient>) -> Vec<User> {
        let unexpected_error_msg = "An unexpected error occurred when acquiring the list of users";
        let query_str = "match (user: $u, credentials: $c) isa user-credentials; $u has name $n;";
        let query = parse_query(query_str).expect(unexpected_error_msg);
        let (tx, result) = execute_read_pipeline(tx, query.into_structure().into_pipeline(), query_str);
        let rows = result.expect(unexpected_error_msg);
        let users = rows.iter().map(|row| User::new(get_string(&tx, row, "n"))).collect();
        users
    }

    pub fn get(tx: TransactionRead<WALClient>, username: &str) -> Result<Option<(User, Credential)>, SystemDBError> {
        if !is_valid_username(username) {
            return Err(SystemDBError::IllegalQueryInput {});
        }
        let unexpected_error_msg = "An unexpected error occurred when attempting to retrieve a user";
        let query_str = format!(
            "match
                (user: $u, credentials: $p) isa user-credentials;
                $u has name '{username}';
                $p has hash $h;"
        );
        let query = parse_query(&query_str).expect(unexpected_error_msg);
        let (tx, result) = execute_read_pipeline(tx, query.into_structure().into_pipeline(), &query_str);
        let mut rows: Vec<HashMap<String, VariableValue>> = match result {
            Ok(rows) => rows,
            Err(typedb_source) => return Err(SystemDBError::QueryFailed { typedb_source }),
        };
        if !rows.is_empty() {
            let row = rows.pop().expect(unexpected_error_msg);
            let hash = get_string(&tx, &row, "h");
            Ok(Some((
                User::new(username.to_string()),
                Credential::PasswordType { password_hash: PasswordHash::new(hash) },
            )))
        } else {
            Ok(None)
        }
    }

    pub fn create(
        snapshot: WriteSnapshot<WALClient>,
        tx_managers: &TxManagers,
        user: &User,
        credentials: &Credential,
        user_uuid: Uuid,
        credential_uuid: Uuid,
    ) -> (Result<(), SystemDBError>, Arc<WriteSnapshot<WALClient>>) {
        if !is_valid_username(&user.name) {
            return (Err(SystemDBError::IllegalQueryInput {}), Arc::new(snapshot));
        }
        let unexpected_error_msg = "An unexpected error occurred when attempting to create a new user";
        let (query, query_string) = match credentials {
            Credential::PasswordType { password_hash: PasswordHash { value: hash } } => {
                let query_string = format!(
                    "insert $u isa user, has uuid '{user_uuid}', has name '{name}';
                        $p isa password, has uuid '{cred_uuid}', has hash '{hash}';
                        (user: $u, credentials: $p) isa user-credentials;",
                    user_uuid = user_uuid,
                    cred_uuid = credential_uuid,
                    name = user.name,
                    hash = hash
                );
                (parse_query(query_string.as_str()).expect(unexpected_error_msg), query_string)
            }
        };
        let (_, snapshot) =
            execute_write_pipeline(snapshot, tx_managers, query.into_structure().into_pipeline(), &query_string);
        (Ok(()), snapshot)
    }

    // TODO: support updating user's username
    pub fn update(
        snapshot: WriteSnapshot<WALClient>,
        tx_managers: &TxManagers,
        username: &str,
        _user: &Option<User>,
        credential: &Option<Credential>,
    ) -> (Result<(), SystemDBError>, Arc<WriteSnapshot<WALClient>>) {
        let unexpected_error_msg = "An unexpected error occurred when attempting to update a user";
        match credential {
            Some(Credential::PasswordType { password_hash: PasswordHash { value: hash } }) => {
                let query_string = format!(
                    "match (user: $u, credentials: $p) isa user-credentials; $u has name '{username}'; $p has hash $h; delete has $h of $p; insert $p has hash '{password_hash}';",
                    username = username,
                    password_hash = hash
                );
                let query = parse_query(&query_string).expect(unexpected_error_msg);
                let (_, snapshot) = execute_write_pipeline(
                    snapshot,
                    tx_managers,
                    query.into_structure().into_pipeline(),
                    &query_string,
                );
                (Ok(()), snapshot)
            }
            None => (Err(SystemDBError::EmptyUpdate {}), Arc::new(snapshot)),
        }
    }

    pub fn delete(
        snapshot: WriteSnapshot<WALClient>,
        tx_managers: &TxManagers,
        username: &str,
    ) -> (Result<(), SystemDBError>, Arc<WriteSnapshot<WALClient>>) {
        if !is_valid_username(username) {
            return (Err(SystemDBError::IllegalQueryInput {}), Arc::new(snapshot));
        }
        let unexpected_error_msg = "An unexpected error occurred when attempting to delete a user";
        let query_string = format!(
            "match $uc isa user-credentials, links (user: $u, credentials: $c);
                $u isa user, has name '{username}';
                delete $u; $c; $uc;",
            username = username
        );
        let query = parse_query(&query_string).expect(unexpected_error_msg);
        let (result, snapshot) =
            execute_write_pipeline(snapshot, tx_managers, query.into_structure().into_pipeline(), &query_string);
        match result {
            Ok(_) => (Ok(()), snapshot),
            Err(typedb_source) => (Err(SystemDBError::QueryFailed { typedb_source }), snapshot),
        }
    }

    pub fn is_valid_username(username: &str) -> bool {
        username.len() <= MAX_USERNAME_LENGTH && is_valid_typeql_value(username)
    }
}

pub mod rbac_repository {
    use std::{
        borrow::Cow,
        collections::{HashMap, HashSet},
        sync::Arc,
    };

    use answer::variable_value::VariableValue;
    use database::{database::DatabaseUid, transaction::TransactionRead};
    use encoding::{graph::rbac::RBACRoleId, value::value::Value};
    use query::given_rows::{GivenRowEntry, GivenRowsSimple};
    use storage::{durability_client::WALClient, snapshot::WriteSnapshot};
    use typeql::parse_query;

    use crate::{
        concepts::{DatabasePermission, Grantee, SchemaDefinedRole, SystemPermission},
        repositories::{SystemDBError, WrittenRowCount, is_valid_typeql_value},
        util::{
            query_util::{execute_read_pipeline_with_given, execute_write_pipeline_with_given},
            transaction_util::TxManagers,
        },
    };

    // Constants for variables. V: Value, T: Type, I: Instance
    const V_GRANTEE_NAME: &'static str = "grantee-name-value";
    const V_DATABASE_ID: &'static str = "database-id-value";
    const V_ROLE_ID: &'static str = "role-id-value";
    const V_PERMISSION_LABEL: &'static str = "permission-type-label";

    const T_PERMISSION_TYPE: &'static str = "permission-type";

    const I_GRANTEE: &'static str = "grantee";
    const I_GRANTED_PERMISSION: &'static str = "granted-permission";
    const I_GRANTED_ROLE: &'static str = "granted-role";

    macro_rules! return_packed_on_err {
        ($expr:expr, $snapshot:expr) => {
            match $expr {
                Ok(val) => val,
                Err(err) => return (Err(err), ::std::sync::Arc::new($snapshot)),
            }
        };
    }
    pub fn grantee_exists(tx: TransactionRead<WALClient>, grantee: &Grantee) -> Result<bool, SystemDBError> {
        let grantee_type = check_valid_value(grantee.type_to_typeql_value_string())?;
        let grantee_name = check_valid_value(grantee.name_to_typeql_value_string())?;
        let query_string = format!(
            r#"
            given ${V_GRANTEE_NAME}: string;
            match
                ${I_GRANTEE} isa! {grantee_type},
                    has name == ${V_GRANTEE_NAME};
            limit 1;
            "#,
        );
        let given_rows = given_rows_from([(V_GRANTEE_NAME, string_entry(grantee_name))]);
        let row_count = execute_read_permission_query(tx, query_string, given_rows)?.len();
        Ok(row_count > 0)
    }

    pub fn list_system_permissions(
        tx: TransactionRead<WALClient>,
        grantee: &Grantee,
    ) -> Result<HashSet<SystemPermission>, SystemDBError> {
        let grantee_type = grantee.type_to_typeql_value_string();
        let grantee_name = check_valid_value(grantee.name_to_typeql_value_string())?;
        let given_rows = given_rows_from([(V_GRANTEE_NAME, string_entry(grantee_name.clone()))]);
        let query_string = format!(
            r#"
            given ${V_GRANTEE_NAME}: string;
            match
                ${I_GRANTEE} isa! {grantee_type},
                    has name == ${V_GRANTEE_NAME};
                ${I_GRANTED_PERMISSION} isa system-permission,
                    links (grantee: ${I_GRANTEE});
            match
                ${I_GRANTED_PERMISSION} isa! ${T_PERMISSION_TYPE};
                let ${V_PERMISSION_LABEL} = label(${T_PERMISSION_TYPE});
            select ${V_PERMISSION_LABEL};
        "#
        );
        let rows = execute_read_permission_query(tx, query_string, given_rows)?;
        Ok(rows.into_iter().filter_map(try_system_permission_from_row).collect())
    }

    pub fn list_database_permissions(
        tx: TransactionRead<WALClient>,
        grantee: &Grantee,
        database_id: &DatabaseUid,
    ) -> Result<HashSet<DatabasePermission>, SystemDBError> {
        let grantee_type = grantee.type_to_typeql_value_string();
        let grantee_name = check_valid_value(grantee.name_to_typeql_value_string())?;
        let given_rows = given_rows_from([
            (V_GRANTEE_NAME, string_entry(grantee_name.clone())),
            (V_DATABASE_ID, integer_entry(database_id.as_u64() as i64)),
        ]);
        let query_string = format!(
            r#"
            given ${V_GRANTEE_NAME}: string, ${V_DATABASE_ID}: integer;
            match
                ${I_GRANTEE} isa! {grantee_type},
                    has name == ${V_GRANTEE_NAME};
                ${I_GRANTED_PERMISSION} isa database-permission,
                    links (grantee: ${I_GRANTEE}),
                    has database-id == ${V_DATABASE_ID};
            match
                ${I_GRANTED_PERMISSION} isa! ${T_PERMISSION_TYPE};
                let ${V_PERMISSION_LABEL} = label(${T_PERMISSION_TYPE});
            select ${V_PERMISSION_LABEL}, ${V_DATABASE_ID};
        "#
        );
        let rows = execute_read_permission_query(tx, query_string, given_rows)?;
        Ok(rows.into_iter().filter_map(try_database_permission_from_row).collect())
    }

    pub fn list_database_roles(
        tx: TransactionRead<WALClient>,
        grantee: &Grantee,
        database: &DatabaseUid,
    ) -> Result<HashSet<SchemaDefinedRole>, SystemDBError> {
        let grantee_type = grantee.type_to_typeql_value_string();
        let grantee_name = check_valid_value(grantee.name_to_typeql_value_string())?;
        let given_rows = given_rows_from([
            (V_GRANTEE_NAME, string_entry(grantee_name.clone())),
            (V_DATABASE_ID, integer_entry(database.as_u64() as i64)),
        ]);
        let query_string = format!(
            r#"
            given ${V_GRANTEE_NAME}: string, ${V_DATABASE_ID}: integer;
            match
                ${I_GRANTEE} isa! {grantee_type},
                    has name == ${V_GRANTEE_NAME};
                ${I_GRANTED_ROLE} isa! role-assignment,
                    links (grantee: ${I_GRANTEE}),
                    has database-id == ${V_DATABASE_ID},
                    has role-id $role-id;
            match
                let ${V_ROLE_ID} = $role-id;
            select ${V_DATABASE_ID}, ${V_ROLE_ID};
        "#
        );
        let rows = execute_read_permission_query(tx, query_string, given_rows)?;
        Ok(rows.into_iter().map(granted_role_from_row).collect())
    }

    pub fn grant_system_permission(
        snapshot: WriteSnapshot<WALClient>,
        tx_managers: &TxManagers,
        grantee: &Grantee,
        granted_permission: &SystemPermission,
    ) -> (Result<WrittenRowCount, SystemDBError>, Arc<WriteSnapshot<WALClient>>) {
        let permission_type = granted_permission.to_typeql_label();
        let grantee_type = grantee.type_to_typeql_value_string();
        let grantee_name = return_packed_on_err!(check_valid_value(grantee.name_to_typeql_value_string()), snapshot);
        let given_rows = given_rows_from([(V_GRANTEE_NAME, string_entry(grantee_name.clone()))]);
        let query_string = format!(
            r#"
            given ${V_GRANTEE_NAME}: string;
            match
                ${I_GRANTEE} isa! {grantee_type}, has name == ${V_GRANTEE_NAME};
            put
                ${I_GRANTED_PERMISSION} isa! {permission_type}, links (grantee: ${I_GRANTEE});
        "#
        );
        execute_write_permission_query(snapshot, tx_managers, query_string, given_rows)
    }

    pub fn grant_database_permission(
        snapshot: WriteSnapshot<WALClient>,
        tx_managers: &TxManagers,
        grantee: &Grantee,
        database: &DatabaseUid,
        granted_permission: &DatabasePermission,
    ) -> (Result<WrittenRowCount, SystemDBError>, Arc<WriteSnapshot<WALClient>>) {
        let permission_type = granted_permission.to_typeql_label();
        let grantee_type = grantee.type_to_typeql_value_string();
        let grantee_name = return_packed_on_err!(check_valid_value(grantee.name_to_typeql_value_string()), snapshot);
        let given_rows = given_rows_from([
            (V_GRANTEE_NAME, string_entry(grantee_name.clone())),
            (V_DATABASE_ID, integer_entry(database.as_u64() as i64)),
        ]);
        let query_string = format!(
            r#"
            given ${V_GRANTEE_NAME}: string, ${V_DATABASE_ID}: integer;
            match
                ${I_GRANTEE} isa! {grantee_type}, has name == ${V_GRANTEE_NAME};
            put
                ${I_GRANTED_PERMISSION} isa! {permission_type}, links (grantee: ${I_GRANTEE});
                ${I_GRANTED_PERMISSION} has database-id == ${V_DATABASE_ID};
        "#
        );
        execute_write_permission_query(snapshot, tx_managers, query_string, given_rows)
    }

    pub fn grant_role(
        snapshot: WriteSnapshot<WALClient>,
        tx_managers: &TxManagers,
        grantee: &Grantee,
        role: &SchemaDefinedRole,
    ) -> (Result<WrittenRowCount, SystemDBError>, Arc<WriteSnapshot<WALClient>>) {
        let grantee_type = grantee.type_to_typeql_value_string();
        let grantee_name = return_packed_on_err!(check_valid_value(grantee.name_to_typeql_value_string()), snapshot);
        let given_rows = given_rows_from([
            (V_GRANTEE_NAME, string_entry(grantee_name.clone())),
            (V_DATABASE_ID, integer_entry(role.database.as_u64() as i64)),
            (V_ROLE_ID, integer_entry(role.role_id.as_u64() as i64)),
        ]);
        let query_string = format!(
            r#"
            given
                ${V_GRANTEE_NAME}: string,
                ${V_DATABASE_ID}: integer,
                ${V_ROLE_ID}: integer;
            match
                ${I_GRANTEE} isa! {grantee_type}, has name == ${V_GRANTEE_NAME};
            put
                ${I_GRANTED_ROLE} isa role-assignment,
                    links (grantee: ${I_GRANTEE}),
                    has database-id == ${V_DATABASE_ID},
                    has role-id == ${V_ROLE_ID};
        "#
        );
        execute_write_permission_query(snapshot, tx_managers, query_string, given_rows)
    }

    pub fn revoke_system_permission(
        snapshot: WriteSnapshot<WALClient>,
        tx_managers: &TxManagers,
        grantee: &Grantee,
        permission: &SystemPermission,
    ) -> (Result<WrittenRowCount, SystemDBError>, Arc<WriteSnapshot<WALClient>>) {
        let permission_type = permission.to_typeql_label();
        let grantee_type = grantee.type_to_typeql_value_string();
        let grantee_name = return_packed_on_err!(check_valid_value(grantee.name_to_typeql_value_string()), snapshot);
        let given_rows = given_rows_from([(V_GRANTEE_NAME, string_entry(grantee_name.clone()))]);
        let query_string = format!(
            r#"
            given ${V_GRANTEE_NAME}: string;
            match
                ${I_GRANTEE} isa! {grantee_type}, has name == ${V_GRANTEE_NAME};
                ${I_GRANTED_PERMISSION} isa! {permission_type}, links (grantee: ${I_GRANTEE});
            delete
                ${I_GRANTED_PERMISSION};
        "#
        );
        execute_write_permission_query(snapshot, tx_managers, query_string, given_rows)
    }

    pub fn revoke_database_permission(
        snapshot: WriteSnapshot<WALClient>,
        tx_managers: &TxManagers,
        grantee: &Grantee,
        database: &DatabaseUid,
        permission: &DatabasePermission,
    ) -> (Result<WrittenRowCount, SystemDBError>, Arc<WriteSnapshot<WALClient>>) {
        let permission_type = permission.to_typeql_label();
        let grantee_type = grantee.type_to_typeql_value_string();
        let grantee_name = return_packed_on_err!(check_valid_value(grantee.name_to_typeql_value_string()), snapshot);
        let given_rows = given_rows_from([
            (V_GRANTEE_NAME, string_entry(grantee_name.clone())),
            (V_DATABASE_ID, integer_entry(database.as_u64() as i64)),
        ]);
        let query_string = format!(
            r#"
            given ${V_GRANTEE_NAME}: string, ${V_DATABASE_ID}: integer;
            match
                ${I_GRANTEE} isa! {grantee_type}, has name == ${V_GRANTEE_NAME};
                ${I_GRANTED_PERMISSION} isa! {permission_type}, links (grantee: ${I_GRANTEE});
                ${I_GRANTED_PERMISSION} has database-id == ${V_DATABASE_ID};
            delete
                ${I_GRANTED_PERMISSION};
        "#
        );
        execute_write_permission_query(snapshot, tx_managers, query_string, given_rows)
    }

    pub fn revoke_role(
        snapshot: WriteSnapshot<WALClient>,
        tx_managers: &TxManagers,
        grantee: &Grantee,
        role: &SchemaDefinedRole,
    ) -> (Result<WrittenRowCount, SystemDBError>, Arc<WriteSnapshot<WALClient>>) {
        let grantee_type = grantee.type_to_typeql_value_string();
        let grantee_name = return_packed_on_err!(check_valid_value(grantee.name_to_typeql_value_string()), snapshot);
        let given_rows = given_rows_from([
            (V_GRANTEE_NAME, string_entry(grantee_name.clone())),
            (V_DATABASE_ID, integer_entry(role.database.as_u64() as i64)),
            (V_ROLE_ID, integer_entry(role.role_id.as_u64() as i64)),
        ]);
        let query_string = format!(
            r#"
            given
                ${V_GRANTEE_NAME}: string,
                ${V_DATABASE_ID}: integer,
                ${V_ROLE_ID}: integer;
            match
                ${I_GRANTEE} isa! {grantee_type},
                    has name == ${V_GRANTEE_NAME};
                ${I_GRANTED_ROLE} isa role-assignment,
                    links (grantee: ${I_GRANTEE}),
                    has database-id == ${V_DATABASE_ID},
                    has role-id == ${V_ROLE_ID};
            delete
                ${I_GRANTED_ROLE};
        "#
        );
        execute_write_permission_query(snapshot, tx_managers, query_string, given_rows)
    }

    // Shared helpers
    fn execute_read_permission_query(
        tx: TransactionRead<WALClient>,
        query_string: String,
        given_rows: GivenRowsSimple,
    ) -> Result<Vec<HashMap<String, VariableValue<'static>>>, SystemDBError> {
        let query = parse_query(query_string.as_str())
            .map_err(|typedb_source| SystemDBError::UnexpectedParseFailed { typedb_source })?;
        let as_pipeline = query.into_structure().into_pipeline();
        let (_tx, result) = execute_read_pipeline_with_given(tx, as_pipeline, &query_string, Some(given_rows));
        result.map_err(|typedb_source| SystemDBError::QueryFailed { typedb_source })
    }

    fn execute_write_permission_query(
        snapshot: WriteSnapshot<WALClient>,
        tx_managers: &TxManagers,
        query_string: String,
        given_rows: GivenRowsSimple,
    ) -> (Result<WrittenRowCount, SystemDBError>, Arc<WriteSnapshot<WALClient>>) {
        let query = match parse_query(query_string.as_str()) {
            Ok(query) => query,
            Err(typedb_source) => {
                return (Err(SystemDBError::UnexpectedParseFailed { typedb_source }), Arc::new(snapshot));
            }
        };
        let (result, snapshot) = execute_write_pipeline_with_given(
            snapshot,
            tx_managers,
            query.into_structure().into_pipeline(),
            query_string.as_str(),
            Some(given_rows),
        );
        match result {
            Ok(rows) => (Ok(WrittenRowCount(rows.len())), snapshot),
            Err(typedb_source) => (Err(SystemDBError::QueryFailed { typedb_source }), snapshot),
        }
    }

    // Value processing helpers
    fn check_valid_value<T: AsRef<str>>(value: T) -> Result<T, SystemDBError> {
        match is_valid_typeql_value(value.as_ref()) {
            true => Ok(value),
            false => Err(SystemDBError::IllegalQueryInput {}),
        }
    }

    fn given_rows_from<const ROW_WIDTH: usize>(given_row: [(&str, GivenRowEntry); ROW_WIDTH]) -> GivenRowsSimple {
        GivenRowsSimple {
            variables: given_row.iter().map(|(var, _)| (*var).to_owned()).collect(),
            rows: vec![given_row.into_iter().map(|(_, entry)| entry).collect()],
        }
    }

    fn integer_entry(value: i64) -> GivenRowEntry {
        GivenRowEntry::Value(Value::Integer(value))
    }

    fn string_entry(value: String) -> GivenRowEntry {
        GivenRowEntry::Value(Value::String(Cow::Owned(value)))
    }

    fn try_system_permission_from_row(row: HashMap<String, VariableValue>) -> Option<SystemPermission> {
        let entry = row.get(V_PERMISSION_LABEL).expect("Expected permission label value");
        SystemPermission::try_from_typeql_label(entry.as_value().unwrap_string_ref())
    }

    fn try_database_permission_from_row(row: HashMap<String, VariableValue>) -> Option<DatabasePermission> {
        let entry = row.get(V_PERMISSION_LABEL).expect("Expected permission label value");
        DatabasePermission::try_from_typeql_label(entry.as_value().unwrap_string_ref())
    }

    fn granted_role_from_row(row: HashMap<String, VariableValue>) -> SchemaDefinedRole {
        let database_id_value = row.get(V_DATABASE_ID).expect("Expected database id value");
        let role_id_value = row.get(V_ROLE_ID).expect("Expected role id value");

        let database = DatabaseUid::new(database_id_value.as_value().to_owned().unwrap_integer() as u64);
        let role_id = RBACRoleId::new(role_id_value.as_value().to_owned().unwrap_integer() as u64);
        SchemaDefinedRole { database, role_id }
    }
}
