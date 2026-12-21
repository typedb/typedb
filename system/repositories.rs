/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */
use std::borrow::Cow;

use encoding::value::value::Value;
use error::typedb_error;
use query::{
    error::QueryError,
    given_rows::{GivenRowEntry, GivenRowsSimple},
};

pub const SCHEMA: &str = include_str!("schema.tql");

fn is_valid_typeql_value(value: &str) -> bool {
    typeql::common::identifier::is_valid_label(value)
}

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
    use storage::{durability_client::WALClient, snapshot::WriteSnapshot};
    use typeql::parse_query;
    use uuid::Uuid;

    use crate::{
        concepts::{Credential, PasswordHash, User},
        repositories::{SystemDBError, WrittenRowCount, given_rows_from, is_valid_typeql_value, string_entry},
        util::{
            answer_util::get_string,
            query_util::{execute_read_pipeline, execute_read_pipeline_with_given, execute_write_pipeline_with_given},
            transaction_util::TxnManagers,
        },
    };

    pub const MAX_USERNAME_LENGTH: usize = 255;

    const V_USER_NAME: &str = "user-name-value";
    const V_HASH: &str = "hash-value";
    const V_USER_UUID: &str = "user-uuid-value";
    const V_CRED_UUID: &str = "cred-uuid-value";

    const I_USER: &str = "user";

    pub fn list(tx: TransactionRead<WALClient>) -> Vec<User> {
        let unexpected_error_msg = "An unexpected error occurred when acquiring the list of users";
        let query_str = "match (user: $u, credentials: $c) isa user-credentials; $u has name $n;";
        let query = parse_query(query_str).expect(unexpected_error_msg);
        let (tx, result) = execute_read_pipeline(tx, query.into_structure().into_pipeline(), query_str);
        let rows = result.expect(unexpected_error_msg);
        rows.iter().map(|row| User::new(get_string(&tx, row, "n"))).collect()
    }

    pub fn get(tx: TransactionRead<WALClient>, username: &str) -> Result<Option<(User, Credential)>, SystemDBError> {
        if !is_valid_username(username) {
            return Err(SystemDBError::IllegalQueryInput {});
        }
        let given_rows = given_rows_from([(V_USER_NAME, string_entry(username.to_owned()))]);
        let query_str = format!(
            r#"
            given ${V_USER_NAME}: string;
            match
                (user: $u, credentials: $p) isa user-credentials;
                $u has name == ${V_USER_NAME};
                $p has hash $h;
            "#
        );
        let query = parse_query(&query_str).expect("Unexpected parse error in user get");
        let (tx, result) =
            execute_read_pipeline_with_given(tx, query.into_structure().into_pipeline(), &query_str, Some(given_rows));
        let mut rows: Vec<HashMap<String, VariableValue>> =
            result.map_err(|typedb_source| SystemDBError::QueryFailed { typedb_source })?;
        if !rows.is_empty() {
            let row = rows.pop().unwrap();
            let hash = get_string(&tx, &row, "h");
            Ok(Some((
                User::new(username.to_string()),
                Credential::PasswordType { password_hash: PasswordHash::new(hash) },
            )))
        } else {
            Ok(None)
        }
    }

    pub fn exists(tx: TransactionRead<WALClient>, username: &str) -> Result<bool, SystemDBError> {
        let given_rows = given_rows_from([(V_USER_NAME, string_entry(username.to_owned()))]);
        let query_str = format!(
            r#"
            given ${V_USER_NAME}: string;
            match ${I_USER} isa user, has name == ${V_USER_NAME};
            "#
        );
        let query = parse_query(query_str.as_str()).expect("Unexpected parse error in user-exists check");
        let (_tx, result) =
            execute_read_pipeline_with_given(tx, query.into_structure().into_pipeline(), &query_str, Some(given_rows));
        let rows = result.map_err(|typedb_source| SystemDBError::QueryFailed { typedb_source })?;
        Ok(!rows.is_empty())
    }

    pub fn create(
        snapshot: WriteSnapshot<WALClient>,
        txn_managers: &TxnManagers,
        user: &User,
        credentials: &Credential,
        user_uuid: Uuid,
        credential_uuid: Uuid,
    ) -> (Result<(), SystemDBError>, Arc<WriteSnapshot<WALClient>>) {
        if !is_valid_username(&user.name) {
            return (Err(SystemDBError::IllegalQueryInput {}), Arc::new(snapshot));
        }
        let username = user.name.as_str();
        let Credential::PasswordType { password_hash: PasswordHash { value: hash } } = credentials;
        let given_rows = given_rows_from([
            (V_USER_NAME, string_entry(username.to_owned())),
            (V_HASH, string_entry(hash.to_owned())),
            (V_USER_UUID, string_entry(user_uuid.to_string())),
            (V_CRED_UUID, string_entry(credential_uuid.to_string())),
        ]);
        let query_string = format!(
            r#"
            given ${V_USER_NAME}: string, ${V_HASH}: string, ${V_USER_UUID}: string, ${V_CRED_UUID}: string;
            insert
                $u isa user, has uuid == ${V_USER_UUID}, has name == ${V_USER_NAME};
                $p isa password, has uuid == ${V_CRED_UUID}, has hash == ${V_HASH};
                (user: $u, credentials: $p) isa user-credentials;
            "#
        );
        let query = parse_query(query_string.as_str()).expect("Unexpected parse error in user create");
        let (_, snapshot) = execute_write_pipeline_with_given(
            snapshot,
            txn_managers,
            query.into_structure().into_pipeline(),
            &query_string,
            Some(given_rows),
        );
        (Ok(()), snapshot)
    }

    // TODO: support updating user's username
    pub fn update(
        snapshot: WriteSnapshot<WALClient>,
        txn_managers: &TxnManagers,
        username: &str,
        _user: &Option<User>,
        credential: &Option<Credential>,
    ) -> (Result<(), SystemDBError>, Arc<WriteSnapshot<WALClient>>) {
        match credential {
            Some(Credential::PasswordType { password_hash: PasswordHash { value: hash } }) => {
                if !is_valid_username(username) {
                    return (Err(SystemDBError::IllegalQueryInput {}), Arc::new(snapshot));
                }
                let given_rows = given_rows_from([
                    (V_USER_NAME, string_entry(username.to_owned())),
                    (V_HASH, string_entry(hash.to_owned())),
                ]);
                let query_string = format!(
                    r#"
                    given ${V_USER_NAME}: string, ${V_HASH}: string;
                    match
                        (user: $u, credentials: $p) isa user-credentials;
                        $u has name == ${V_USER_NAME};
                        $p has hash $h;
                    delete has $h of $p;
                    insert $p has hash == ${V_HASH};
                    "#
                );
                let query = parse_query(&query_string).expect("Unexpected parse error in user update");
                let (_, snapshot) = execute_write_pipeline_with_given(
                    snapshot,
                    txn_managers,
                    query.into_structure().into_pipeline(),
                    &query_string,
                    Some(given_rows),
                );
                (Ok(()), snapshot)
            }
            None => (Err(SystemDBError::EmptyUpdate {}), Arc::new(snapshot)),
        }
    }

    /// Deletes the user's permissions, role-assignments & group memberships, so that the user itself can be deleted.
    pub fn delete_all_user_relations(
        snapshot: WriteSnapshot<WALClient>,
        txn_managers: &TxnManagers,
        username: &str,
    ) -> (Result<WrittenRowCount, SystemDBError>, Arc<WriteSnapshot<WALClient>>) {
        if !is_valid_username(username) {
            return (Err(SystemDBError::IllegalQueryInput {}), Arc::new(snapshot));
        }
        let given_rows = given_rows_from([(V_USER_NAME, string_entry(username.to_owned()))]);
        let query_string = format!(
            r#"
            given ${V_USER_NAME}: string;
            match
                ${I_USER} isa user, has name == ${V_USER_NAME};
                {{ $relation isa abstract-permission, links (grantee: ${I_USER}); }} or
                {{ $relation isa role-assignment, links (grantee: ${I_USER}); }} or
                {{ $relation isa group-membership, links (user: ${I_USER}); }};
            delete $relation;
            "#
        );
        let query = parse_query(&query_string).expect("Unexpected parse error in user relations delete");
        let (result, snapshot) = execute_write_pipeline_with_given(
            snapshot,
            txn_managers,
            query.into_structure().into_pipeline(),
            &query_string,
            Some(given_rows),
        );
        match result {
            Ok(rows) => (Ok(WrittenRowCount(rows.len())), snapshot),
            Err(typedb_source) => (Err(SystemDBError::QueryFailed { typedb_source }), snapshot),
        }
    }

    pub fn delete(
        snapshot: WriteSnapshot<WALClient>,
        txn_managers: &TxnManagers,
        username: &str,
    ) -> (Result<(), SystemDBError>, Arc<WriteSnapshot<WALClient>>) {
        if !is_valid_username(username) {
            return (Err(SystemDBError::IllegalQueryInput {}), Arc::new(snapshot));
        }
        let given_rows = given_rows_from([(V_USER_NAME, string_entry(username.to_owned()))]);
        let query_string = format!(
            r#"
            given ${V_USER_NAME}: string;
            match
                $uc isa user-credentials, links (user: $u, credentials: $c);
                $u isa user, has name == ${V_USER_NAME};
            delete $u; $c; $uc;
            "#
        );
        let query = parse_query(&query_string).expect("Unexpected parse error in user delete");
        let (result, snapshot) = execute_write_pipeline_with_given(
            snapshot,
            txn_managers,
            query.into_structure().into_pipeline(),
            &query_string,
            Some(given_rows),
        );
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
        collections::{HashMap, HashSet},
        sync::Arc,
    };

    use answer::variable_value::VariableValue;
    use database::{database::DatabaseId, transaction::TransactionRead};
    use encoding::graph::rbac::RBACRoleId;
    use query::given_rows::GivenRowsSimple;
    use storage::{durability_client::WALClient, snapshot::WriteSnapshot};
    use typeql::parse_query;

    use crate::{
        concepts::{DatabasePermission, DatabaseRBACRole, Grantee, SystemPermission},
        repositories::{
            SystemDBError, WrittenRowCount, check_valid_value, given_rows_from, integer_entry, string_entry,
        },
        util::{
            query_util::{execute_read_pipeline_with_given, execute_write_pipeline_with_given},
            transaction_util::TxnManagers,
        },
    };

    // Constants for variables. V: Value, T: Type, I: Instance
    const V_GRANTEE_NAME: &'static str = "grantee-name-value";
    const V_DATABASE_ID: &'static str = "database-id-value";
    const V_ROLE_ID: &'static str = "role-id-value";
    const V_PERMISSION_LABEL: &'static str = "permission-type-label";

    const T_PERMISSION_TYPE: &'static str = "permission-type";

    const I_EXACT_GRANTEE: &'static str = "exact-grantee";
    const I_EXTENDED_GRANTEE: &'static str = "extended-grantee";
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

    fn grantee_exists_query(grantee: &Grantee) -> Result<(String, GivenRowsSimple), SystemDBError> {
        let grantee_type = check_valid_value(grantee.type_to_typeql_value_string())?;
        let grantee_name = check_valid_value(grantee.name_to_typeql_value_string())?;
        let query_string = format!(
            r#"
            given ${V_GRANTEE_NAME}: string;
            match
                ${I_EXACT_GRANTEE} isa! {grantee_type},
                    has name == ${V_GRANTEE_NAME};
            limit 1;
            "#,
        );
        Ok((query_string, given_rows_from([(V_GRANTEE_NAME, string_entry(grantee_name))])))
    }

    /// Returns the transaction so that the main operation can reuse it.
    pub fn grantee_exists(
        tx: TransactionRead<WALClient>,
        grantee: &Grantee,
    ) -> (TransactionRead<WALClient>, Result<bool, SystemDBError>) {
        let (query_string, given_rows) = match grantee_exists_query(grantee) {
            Ok(query) => query,
            Err(err) => return (tx, Err(err)),
        };
        let query = match parse_query(query_string.as_str()) {
            Ok(query) => query,
            Err(typedb_source) => return (tx, Err(SystemDBError::UnexpectedParseFailed { typedb_source })),
        };
        let (tx, result) =
            execute_read_pipeline_with_given(tx, query.into_structure().into_pipeline(), &query_string, Some(given_rows));
        (tx, result.map(|rows| !rows.is_empty()).map_err(|typedb_source| SystemDBError::QueryFailed { typedb_source }))
    }

    pub fn grantee_exists_in_write(
        snapshot: WriteSnapshot<WALClient>,
        txn_managers: &TxnManagers,
        grantee: &Grantee,
    ) -> (Result<bool, SystemDBError>, Arc<WriteSnapshot<WALClient>>) {
        let (query_string, given_rows) = return_packed_on_err!(grantee_exists_query(grantee), snapshot);
        let (result, snapshot) = execute_write_permission_query(snapshot, txn_managers, query_string, given_rows);
        (result.map(|row_count| *row_count > 0), snapshot)
    }

    pub fn list_server_permissions(
        tx: TransactionRead<WALClient>,
        grantee: &Grantee,
    ) -> Result<HashSet<SystemPermission>, SystemDBError> {
        let grantee_name = check_valid_value(grantee.name_to_typeql_value_string())?;
        let given_rows = given_rows_from([(V_GRANTEE_NAME, string_entry(grantee_name.clone()))]);
        let match_extended_grantee_pattern = match_extended_grantee(grantee);
        let query_string = format!(
            r#"
            given ${V_GRANTEE_NAME}: string;
            match
                {match_extended_grantee_pattern}
                ${I_GRANTED_PERMISSION} isa server-permission,
                    links (grantee: ${I_EXTENDED_GRANTEE});
            match
                ${I_GRANTED_PERMISSION} isa! ${T_PERMISSION_TYPE};
                let ${V_PERMISSION_LABEL} = label(${T_PERMISSION_TYPE});
            select ${V_PERMISSION_LABEL};
        "#
        );
        let rows = execute_read_permission_query(tx, query_string, given_rows)?;
        Ok(rows.into_iter().filter_map(try_server_permission_from_row).collect())
    }

    pub fn list_database_permissions(
        tx: TransactionRead<WALClient>,
        grantee: &Grantee,
        database_id: &DatabaseId,
    ) -> Result<HashSet<DatabasePermission>, SystemDBError> {
        let grantee_name = check_valid_value(grantee.name_to_typeql_value_string())?;
        let given_rows = given_rows_from([
            (V_GRANTEE_NAME, string_entry(grantee_name.clone())),
            (V_DATABASE_ID, integer_entry(database_id.as_u64() as i64)),
        ]);
        let match_extended_grantee_pattern = match_extended_grantee(grantee);
        let query_string = format!(
            r#"
            given ${V_GRANTEE_NAME}: string, ${V_DATABASE_ID}: integer;
            match
                {match_extended_grantee_pattern}
                ${I_GRANTED_PERMISSION} isa database-permission,
                    links (grantee: ${I_EXTENDED_GRANTEE}),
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
        database: &DatabaseId,
    ) -> Result<HashSet<DatabaseRBACRole>, SystemDBError> {
        let grantee_name = check_valid_value(grantee.name_to_typeql_value_string())?;
        let given_rows = given_rows_from([
            (V_GRANTEE_NAME, string_entry(grantee_name.clone())),
            (V_DATABASE_ID, integer_entry(database.as_u64() as i64)),
        ]);
        let match_extended_grantee_pattern = match_extended_grantee(grantee);
        let query_string = format!(
            r#"
            given ${V_GRANTEE_NAME}: string, ${V_DATABASE_ID}: integer;
            match
                {match_extended_grantee_pattern}
                ${I_GRANTED_ROLE} isa! role-assignment,
                    links (grantee: ${I_EXTENDED_GRANTEE}),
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

    pub fn grant_server_permission(
        snapshot: WriteSnapshot<WALClient>,
        txn_managers: &TxnManagers,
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
                ${I_EXACT_GRANTEE} isa! {grantee_type}, has name == ${V_GRANTEE_NAME};
            put
                ${I_GRANTED_PERMISSION} isa! {permission_type}, links (grantee: ${I_EXACT_GRANTEE});
        "#
        );
        execute_write_permission_query(snapshot, txn_managers, query_string, given_rows)
    }

    pub fn grant_database_permission(
        snapshot: WriteSnapshot<WALClient>,
        txn_managers: &TxnManagers,
        grantee: &Grantee,
        database: &DatabaseId,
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
                ${I_EXACT_GRANTEE} isa! {grantee_type}, has name == ${V_GRANTEE_NAME};
            put
                ${I_GRANTED_PERMISSION} isa! {permission_type}, links (grantee: ${I_EXACT_GRANTEE});
                ${I_GRANTED_PERMISSION} has database-id == ${V_DATABASE_ID};
        "#
        );
        execute_write_permission_query(snapshot, txn_managers, query_string, given_rows)
    }

    pub fn grant_role(
        snapshot: WriteSnapshot<WALClient>,
        txn_managers: &TxnManagers,
        grantee: &Grantee,
        role: &DatabaseRBACRole,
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
                ${I_EXACT_GRANTEE} isa! {grantee_type}, has name == ${V_GRANTEE_NAME};
            put
                ${I_GRANTED_ROLE} isa role-assignment,
                    links (grantee: ${I_EXACT_GRANTEE}),
                    has database-id == ${V_DATABASE_ID},
                    has role-id == ${V_ROLE_ID};
        "#
        );
        execute_write_permission_query(snapshot, txn_managers, query_string, given_rows)
    }

    /// Deletes every permission & role-assignment on the database, e.g. after the database has been deleted.
    pub fn delete_all_database_relations(
        snapshot: WriteSnapshot<WALClient>,
        txn_managers: &TxnManagers,
        database: &DatabaseId,
    ) -> (Result<WrittenRowCount, SystemDBError>, Arc<WriteSnapshot<WALClient>>) {
        let given_rows = given_rows_from([(V_DATABASE_ID, integer_entry(database.as_u64() as i64))]);
        let query_string = format!(
            r#"
            given ${V_DATABASE_ID}: integer;
            match
                {{ ${I_GRANTED_PERMISSION} isa database-permission, has database-id == ${V_DATABASE_ID}; }} or
                {{ ${I_GRANTED_PERMISSION} isa role-assignment, has database-id == ${V_DATABASE_ID}; }};
            delete
                ${I_GRANTED_PERMISSION};
        "#
        );
        execute_write_permission_query(snapshot, txn_managers, query_string, given_rows)
    }

    pub fn revoke_server_permission(
        snapshot: WriteSnapshot<WALClient>,
        txn_managers: &TxnManagers,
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
                ${I_EXACT_GRANTEE} isa! {grantee_type}, has name == ${V_GRANTEE_NAME};
                ${I_GRANTED_PERMISSION} isa! {permission_type}, links (grantee: ${I_EXACT_GRANTEE});
            delete
                ${I_GRANTED_PERMISSION};
        "#
        );
        execute_write_permission_query(snapshot, txn_managers, query_string, given_rows)
    }

    pub fn revoke_database_permission(
        snapshot: WriteSnapshot<WALClient>,
        txn_managers: &TxnManagers,
        grantee: &Grantee,
        database: &DatabaseId,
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
                ${I_EXACT_GRANTEE} isa! {grantee_type}, has name == ${V_GRANTEE_NAME};
                ${I_GRANTED_PERMISSION} isa! {permission_type}, links (grantee: ${I_EXACT_GRANTEE});
                ${I_GRANTED_PERMISSION} has database-id == ${V_DATABASE_ID};
            delete
                ${I_GRANTED_PERMISSION};
        "#
        );
        execute_write_permission_query(snapshot, txn_managers, query_string, given_rows)
    }

    pub fn revoke_role(
        snapshot: WriteSnapshot<WALClient>,
        txn_managers: &TxnManagers,
        grantee: &Grantee,
        role: &DatabaseRBACRole,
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
                ${I_EXACT_GRANTEE} isa! {grantee_type},
                    has name == ${V_GRANTEE_NAME};
                ${I_GRANTED_ROLE} isa role-assignment,
                    links (grantee: ${I_EXACT_GRANTEE}),
                    has database-id == ${V_DATABASE_ID},
                    has role-id == ${V_ROLE_ID};
            delete
                ${I_GRANTED_ROLE};
        "#
        );
        execute_write_permission_query(snapshot, txn_managers, query_string, given_rows)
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
        txn_managers: &TxnManagers,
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
            txn_managers,
            query.into_structure().into_pipeline(),
            query_string.as_str(),
            Some(given_rows),
        );
        match result {
            Ok(rows) => (Ok(WrittenRowCount(rows.len())), snapshot),
            Err(typedb_source) => (Err(SystemDBError::QueryFailed { typedb_source }), snapshot),
        }
    }

    fn try_server_permission_from_row(row: HashMap<String, VariableValue>) -> Option<SystemPermission> {
        let entry = row.get(V_PERMISSION_LABEL).expect("Expected permission label value");
        SystemPermission::try_from_typeql_label(entry.as_value().unwrap_string_ref())
    }

    fn try_database_permission_from_row(row: HashMap<String, VariableValue>) -> Option<DatabasePermission> {
        let entry = row.get(V_PERMISSION_LABEL).expect("Expected permission label value");
        DatabasePermission::try_from_typeql_label(entry.as_value().unwrap_string_ref())
    }

    fn granted_role_from_row(row: HashMap<String, VariableValue>) -> DatabaseRBACRole {
        let database_id_value = row.get(V_DATABASE_ID).expect("Expected database id value");
        let role_id_value = row.get(V_ROLE_ID).expect("Expected role id value");

        let database = DatabaseId::new(database_id_value.as_value().to_owned().unwrap_integer() as u64);
        let role_id = RBACRoleId::new(role_id_value.as_value().to_owned().unwrap_integer() as u64);
        DatabaseRBACRole { database, role_id }
    }

    fn match_extended_grantee(grantee: &Grantee) -> String {
        let grantee_type = grantee.type_to_typeql_value_string();
        match grantee {
            Grantee::User(_) => {
                format!(
                    r#"
                    {{ ${I_EXTENDED_GRANTEE} isa! {grantee_type}, has name == ${V_GRANTEE_NAME}; }} or
                    {{
                      ${I_EXACT_GRANTEE} isa! {grantee_type}, has name == ${V_GRANTEE_NAME};
                      $_ isa group-membership, links (group: ${I_EXTENDED_GRANTEE}, user: ${I_EXACT_GRANTEE});
                    }};
            "#
                )
            }
            Grantee::UserGroup(_) => {
                format!(
                    r#"
                    {{ ${I_EXTENDED_GRANTEE} isa! {grantee_type}, has name == ${V_GRANTEE_NAME}; }}
            "#
                )
            }
        }
    }
}

pub mod user_group_repository {
    use std::sync::Arc;

    use database::transaction::TransactionRead;
    use query::given_rows::GivenRowsSimple;
    use storage::{durability_client::WALClient, snapshot::WriteSnapshot};
    use typeql::parse_query;

    use crate::{
        concepts::{User, UserGroup},
        repositories::{SystemDBError, WrittenRowCount, check_valid_value, given_rows_from, string_entry},
        util::{
            answer_util::get_string,
            query_util::{execute_read_pipeline, execute_read_pipeline_with_given, execute_write_pipeline_with_given},
            transaction_util::TxnManagers,
        },
    };

    const V_GROUP_NAME: &str = "group-name-value";
    const V_USER_NAME: &str = "user-name-value";
    const I_GROUP: &str = "group";
    const I_USER: &str = "user";
    const I_MEMBERSHIP: &str = "membership";

    pub fn list(tx: TransactionRead<WALClient>) -> Vec<UserGroup> {
        let unexpected_error_msg = "An unexpected error occurred when acquiring the list of user groups";
        let query_str = "match $group isa user-group, has name $n;";
        let query = parse_query(query_str).expect(unexpected_error_msg);
        let (tx, result) = execute_read_pipeline(tx, query.into_structure().into_pipeline(), query_str);
        let rows = result.expect(unexpected_error_msg);
        rows.iter().map(|row| UserGroup { name: get_string(&tx, row, "n") }).collect()
    }

    pub fn get(tx: TransactionRead<WALClient>, group_name: &str) -> Result<Option<UserGroup>, SystemDBError> {
        let group_name = check_valid_value(group_name)?;
        let given_rows = given_rows_from([(V_GROUP_NAME, string_entry(group_name.to_owned()))]);
        let query_str = format!(
            r#"
            given ${V_GROUP_NAME}: string;
            match ${I_GROUP} isa user-group, has name == ${V_GROUP_NAME};
            "#
        );
        let query = parse_query(query_str.as_str()).expect("Unexpected parse error in user-group get");
        let (_tx, result) =
            execute_read_pipeline_with_given(tx, query.into_structure().into_pipeline(), &query_str, Some(given_rows));
        let rows = result.map_err(|typedb_source| SystemDBError::QueryFailed { typedb_source })?;
        if rows.is_empty() { Ok(None) } else { Ok(Some(UserGroup { name: group_name.to_owned() })) }
    }

    pub fn create(
        snapshot: WriteSnapshot<WALClient>,
        txn_managers: &TxnManagers,
        group_name: &str,
    ) -> (Result<(), SystemDBError>, Arc<WriteSnapshot<WALClient>>) {
        let group_name = match check_valid_value(group_name.to_owned()) {
            Ok(v) => v,
            Err(e) => return (Err(e), Arc::new(snapshot)),
        };
        let given_rows = given_rows_from([(V_GROUP_NAME, string_entry(group_name))]);
        let query_string = format!(
            r#"
            given ${V_GROUP_NAME}: string;
            insert ${I_GROUP} isa user-group, has name == ${V_GROUP_NAME};
            "#
        );
        let query = parse_query(query_string.as_str()).expect("Unexpected parse error in user-group create");
        let (result, snapshot) = execute_write_pipeline_with_given(
            snapshot,
            txn_managers,
            query.into_structure().into_pipeline(),
            &query_string,
            Some(given_rows),
        );
        match result {
            Ok(_) => (Ok(()), snapshot),
            Err(typedb_source) => (Err(SystemDBError::QueryFailed { typedb_source }), snapshot),
        }
    }

    /// Deletes the group's permissions, role-assignments & memberships, so that the group itself can be deleted.
    pub fn delete_all_group_relations(
        snapshot: WriteSnapshot<WALClient>,
        txn_managers: &TxnManagers,
        group_name: &str,
    ) -> (Result<WrittenRowCount, SystemDBError>, Arc<WriteSnapshot<WALClient>>) {
        let group_name = match check_valid_value(group_name.to_owned()) {
            Ok(v) => v,
            Err(e) => return (Err(e), Arc::new(snapshot)),
        };
        let given_rows = given_rows_from([(V_GROUP_NAME, string_entry(group_name))]);
        let query_string = format!(
            r#"
            given ${V_GROUP_NAME}: string;
            match
                ${I_GROUP} isa user-group, has name == ${V_GROUP_NAME};
                {{ $relation isa abstract-permission, links (grantee: ${I_GROUP}); }} or
                {{ $relation isa role-assignment, links (grantee: ${I_GROUP}); }} or
                {{ $relation isa group-membership, links (group: ${I_GROUP}); }};
            delete $relation;
            "#
        );
        execute_write_group_query(snapshot, txn_managers, query_string, given_rows)
    }

    pub fn delete_group(
        snapshot: WriteSnapshot<WALClient>,
        txn_managers: &TxnManagers,
        group_name: &str,
    ) -> (Result<(), SystemDBError>, Arc<WriteSnapshot<WALClient>>) {
        let group_name = match check_valid_value(group_name.to_owned()) {
            Ok(v) => v,
            Err(e) => return (Err(e), Arc::new(snapshot)),
        };
        let given_rows = given_rows_from([(V_GROUP_NAME, string_entry(group_name))]);
        let query_string = format!(
            r#"
            given ${V_GROUP_NAME}: string;
            match ${I_GROUP} isa user-group, has name == ${V_GROUP_NAME};
            delete ${I_GROUP};
            "#
        );
        let (result, snapshot) = execute_write_group_query(snapshot, txn_managers, query_string, given_rows);
        (result.map(|_| ()), snapshot)
    }

    pub fn add_member(
        snapshot: WriteSnapshot<WALClient>,
        txn_managers: &TxnManagers,
        group_name: &str,
        username: &str,
    ) -> (Result<WrittenRowCount, SystemDBError>, Arc<WriteSnapshot<WALClient>>) {
        let group_name = match check_valid_value(group_name.to_owned()) {
            Ok(v) => v,
            Err(e) => return (Err(e), Arc::new(snapshot)),
        };
        let username = match check_valid_value(username.to_owned()) {
            Ok(v) => v,
            Err(e) => return (Err(e), Arc::new(snapshot)),
        };
        let given_rows =
            given_rows_from([(V_GROUP_NAME, string_entry(group_name)), (V_USER_NAME, string_entry(username))]);
        let query_string = format!(
            r#"
            given ${V_GROUP_NAME}: string, ${V_USER_NAME}: string;
            match
                ${I_GROUP} isa user-group, has name == ${V_GROUP_NAME};
                ${I_USER} isa user, has name == ${V_USER_NAME};
            put ${I_MEMBERSHIP} isa group-membership, links (group: ${I_GROUP}, user: ${I_USER});
            "#
        );
        execute_write_group_query(snapshot, txn_managers, query_string, given_rows)
    }

    pub fn remove_member(
        snapshot: WriteSnapshot<WALClient>,
        txn_managers: &TxnManagers,
        group_name: &str,
        username: &str,
    ) -> (Result<WrittenRowCount, SystemDBError>, Arc<WriteSnapshot<WALClient>>) {
        let group_name = match check_valid_value(group_name.to_owned()) {
            Ok(v) => v,
            Err(e) => return (Err(e), Arc::new(snapshot)),
        };
        let username = match check_valid_value(username.to_owned()) {
            Ok(v) => v,
            Err(e) => return (Err(e), Arc::new(snapshot)),
        };
        let given_rows =
            given_rows_from([(V_GROUP_NAME, string_entry(group_name)), (V_USER_NAME, string_entry(username))]);
        let query_string = format!(
            r#"
            given ${V_GROUP_NAME}: string, ${V_USER_NAME}: string;
            match
                ${I_GROUP} isa user-group, has name == ${V_GROUP_NAME};
                ${I_USER} isa user, has name == ${V_USER_NAME};
                ${I_MEMBERSHIP} isa group-membership, links (group: ${I_GROUP}, user: ${I_USER});
            delete ${I_MEMBERSHIP};
            "#
        );
        execute_write_group_query(snapshot, txn_managers, query_string, given_rows)
    }

    pub fn list_members(tx: TransactionRead<WALClient>, group_name: &str) -> Result<Vec<User>, SystemDBError> {
        let group_name = check_valid_value(group_name)?;
        let given_rows = given_rows_from([(V_GROUP_NAME, string_entry(group_name.to_owned()))]);
        let query_str = format!(
            r#"
            given ${V_GROUP_NAME}: string;
            match
                ${I_GROUP} isa user-group, has name == ${V_GROUP_NAME};
                ${I_MEMBERSHIP} isa group-membership, links (group: ${I_GROUP}, user: ${I_USER});
                ${I_USER} has name $n;
            select $n;
            "#
        );
        let query = parse_query(query_str.as_str()).expect("Unexpected parse error in list-members");
        let (tx, result) =
            execute_read_pipeline_with_given(tx, query.into_structure().into_pipeline(), &query_str, Some(given_rows));
        let rows = result.map_err(|typedb_source| SystemDBError::QueryFailed { typedb_source })?;
        Ok(rows.iter().map(|row| User::new(get_string(&tx, row, "n"))).collect())
    }

    pub fn list_membership(tx: TransactionRead<WALClient>, username: &str) -> Result<Vec<UserGroup>, SystemDBError> {
        let username = check_valid_value(username)?;
        let given_rows = given_rows_from([(V_USER_NAME, string_entry(username.to_owned()))]);
        let query_str = format!(
            r#"
            given ${V_USER_NAME}: string;
            match
                ${I_USER} isa user, has name == ${V_USER_NAME};
                ${I_MEMBERSHIP} isa group-membership, links (group: ${I_GROUP}, user: ${I_USER});
                ${I_GROUP} has name $n;
            select $n;
            "#
        );
        let query = parse_query(query_str.as_str()).expect("Unexpected parse error in list-membership");
        let (tx, result) =
            execute_read_pipeline_with_given(tx, query.into_structure().into_pipeline(), &query_str, Some(given_rows));
        let rows = result.map_err(|typedb_source| SystemDBError::QueryFailed { typedb_source })?;
        Ok(rows.iter().map(|row| UserGroup { name: get_string(&tx, row, "n") }).collect())
    }

    fn execute_write_group_query(
        snapshot: WriteSnapshot<WALClient>,
        txn_managers: &TxnManagers,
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
            txn_managers,
            query.into_structure().into_pipeline(),
            query_string.as_str(),
            Some(given_rows),
        );
        match result {
            Ok(rows) => (Ok(WrittenRowCount(rows.len())), snapshot),
            Err(typedb_source) => (Err(SystemDBError::QueryFailed { typedb_source }), snapshot),
        }
    }
}
