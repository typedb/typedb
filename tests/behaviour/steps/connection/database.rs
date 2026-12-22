/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use cucumber::gherkin::Step;
use futures::future::join_all;
use macro_rules_attribute::apply;
use params;
use server::{authentication::Accessor, state::ServerState};

use crate::{Context, generic_step, util};

async fn server_create_database(
    state: &'_ ServerState,
    accessor: &Accessor,
    name: String,
    may_error: params::MayError,
) {
    let server_accessor =
        state.users().accessor_server_permissions(accessor).await.expect("Failed to get server accessor");
    may_error.check(state.databases().create(&server_accessor, &name).await);
}

async fn server_delete_database(
    state: &'_ ServerState,
    accessor: &Accessor,
    name: String,
    may_error: params::MayError,
) {
    let server_accessor =
        state.users().accessor_server_permissions(accessor).await.expect("Failed to get server accessor");
    may_error.check(state.databases().delete(&server_accessor, &name, state.users()).await);
}

#[apply(generic_step)]
#[step(expr = "connection create database: {word}{may_error}")]
pub async fn connection_create_database(context: &mut Context, name: String, may_error: params::MayError) {
    server_create_database(&context.server_state(), context.active_connection().unwrap(), name, may_error).await;
}

#[apply(generic_step)]
#[step(expr = "connection create database with empty name{may_error}")]
pub async fn connection_create_database_with_an_empty_name(context: &mut Context, may_error: params::MayError) {
    connection_create_database(context, "".to_string(), may_error).await
}

#[apply(generic_step)]
#[step(regex = "connection create database(s):")]
pub async fn connection_create_databases(context: &mut Context, step: &Step) {
    let state = context.server_state();
    for name in util::iter_table(step) {
        server_create_database(&state, context.active_connection().unwrap(), name.into(), params::MayError::False)
            .await;
    }
}

#[apply(generic_step)]
#[step(regex = "connection create database(s) in parallel:")]
pub async fn connection_create_databases_in_parallel(context: &mut Context, step: &Step) {
    let state = context.server_state();
    join_all(util::iter_table(step).map(|name| {
        server_create_database(&state, context.active_connection().unwrap(), name.into(), params::MayError::False)
    }))
    .await;
}

#[cucumber::given(expr = "connection reset database: {word}")]
pub async fn connection_reset_database(context: &mut Context, name: String) {
    if context.transaction().is_some() {
        context.close_active_transaction();
    }
    let state = context.server_state();
    let accessor = context.active_connection().unwrap();
    let server_accessor =
        state.users().accessor_server_permissions(accessor).await.expect("Failed to get server accessor");
    if state.databases().contains(&name).await.unwrap() {
        state.databases().delete(&server_accessor, &name, state.users()).await.unwrap();
    }
    state.databases().create(&server_accessor, &name).await.unwrap();
}

#[cucumber::when(expr = "connection delete database: {word}{may_error}")]
#[cucumber::then(expr = "connection delete database: {word}{may_error}")]
pub async fn connection_delete_database(context: &mut Context, name: String, may_error: params::MayError) {
    server_delete_database(&context.server_state(), context.active_connection().unwrap(), name, may_error).await;
}

#[cucumber::when(regex = "connection delete database(s):")]
async fn connection_delete_databases(context: &mut Context, step: &Step) {
    let state = context.server_state();
    let accessor = context.active_connection().unwrap();
    for name in util::iter_table(step) {
        server_delete_database(&state, accessor, name.into(), params::MayError::False).await;
    }
}

#[cucumber::when(regex = "connection delete database(s) in parallel:")]
async fn connection_delete_databases_in_parallel(context: &mut Context, step: &Step) {
    let state = context.server_state();
    let accessor = context.active_connection().unwrap();
    join_all(
        util::iter_table(step)
            .map(|name| server_delete_database(&state, accessor, name.into(), params::MayError::False)),
    )
    .await;
}

#[cucumber::given(expr = "connection has database: {word}")]
#[cucumber::then(expr = "connection has database: {word}")]
async fn connection_has_database(context: &mut Context, name: String) {
    assert!(
        context.server_state().databases().contains(&name).await.unwrap(),
        "Connection doesn't contain database {name}.",
    );
}

#[cucumber::then(regex = "connection has database(s):")]
async fn connection_has_databases(context: &mut Context, step: &Step) {
    for name in util::iter_table(step).map(str::to_owned) {
        connection_has_database(context, name).await;
    }
}

#[cucumber::then(expr = "connection does not have database: {word}")]
async fn connection_does_not_have_database(context: &mut Context, name: String) {
    assert!(
        !context.server_state().databases().contains(&name).await.unwrap(),
        "Connection should not contain database {name}.",
    );
}

#[cucumber::then(regex = "connection does not have database(s):")]
async fn connection_does_not_have_databases(context: &mut Context, step: &Step) {
    for name in util::iter_table(step).map(str::to_owned) {
        connection_does_not_have_database(context, name).await;
    }
}
