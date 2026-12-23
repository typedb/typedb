/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{convert::Infallible, fmt, str::FromStr};

use cucumber::Parameter;
use server::service::http::message::permission::PermissionPayload;

use crate::message::ConceptResponse;

#[derive(Clone, Debug, Default, Parameter)]
#[param(name = "var", regex = r".*")]
pub struct Var {
    pub name: String,
}

impl FromStr for Var {
    type Err = Infallible;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        Ok(Self { name: name.to_owned() })
    }
}

#[derive(Debug, Parameter)]
#[param(name = "is_or_not", regex = "(is|is not)")]
pub(crate) enum IsOrNot {
    Is,
    IsNot,
}

impl IsOrNot {
    pub fn check(&self, real_is: bool) {
        match self {
            Self::Is => {
                assert!(real_is)
            }
            Self::IsNot => {
                assert!(!real_is)
            }
        };
    }

    pub fn check_none<T: fmt::Debug>(&self, value: &Option<T>) {
        match self {
            Self::Is => {
                assert!(matches!(value, None), "expected to be none")
            }
            Self::IsNot => {
                assert!(matches!(value, Some(_)), "expected to be NOT none")
            }
        };
    }

    pub fn compare<T: PartialEq + fmt::Debug>(&self, left: T, right: T) {
        match self {
            Self::Is => {
                assert_eq!(left, right, "Expected '{left:?}' is '{right:?}'")
            }
            Self::IsNot => {
                assert_ne!(left, right, "Expected '{left:?}' is not '{right:?}'")
            }
        };
    }

    pub fn is(&self) -> bool {
        match self {
            IsOrNot::Is => true,
            IsOrNot::IsNot => false,
        }
    }
}

impl FromStr for IsOrNot {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(match s {
            "is" => Self::Is,
            "is not" => Self::IsNot,
            invalid => return Err(format!("Invalid `IsOrNot`: {invalid}")),
        })
    }
}

#[derive(Debug, Parameter)]
#[param(name = "is_by_var_index", regex = "(| by index of variable)")]
pub(crate) enum IsByVarIndex {
    Is,
    IsNot,
}

impl FromStr for IsByVarIndex {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(match s {
            " by index of variable" => Self::Is,
            "" => Self::IsNot,
            invalid => return Err(format!("Invalid `IsByVarIndex`: {invalid}")),
        })
    }
}

#[derive(Debug, Clone, Copy, Parameter)]
#[param(name = "query_answer_type", regex = "(ok|concept rows|concept documents)")]
pub(crate) enum QueryAnswerType {
    Ok,
    ConceptRows,
    ConceptDocuments,
}

impl FromStr for QueryAnswerType {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(match s {
            "ok" => Self::Ok,
            "concept rows" => Self::ConceptRows,
            "concept documents" => Self::ConceptDocuments,
            invalid => return Err(format!("Invalid `QueryAnswerType`: {invalid}")),
        })
    }
}

impl fmt::Display for QueryAnswerType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            QueryAnswerType::Ok => write!(f, "Ok"),
            QueryAnswerType::ConceptRows => write!(f, "ConceptRows"),
            QueryAnswerType::ConceptDocuments => write!(f, "ConceptTrees"),
        }
    }
}

#[derive(Debug, Clone, Copy, Parameter)]
#[param(name = "query_type", regex = "(read|write|schema)")]
pub(crate) enum QueryType {
    Read,
    Write,
    Schema,
}

impl FromStr for QueryType {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(match s {
            "read" => Self::Read,
            "write" => Self::Write,
            "schema" => Self::Schema,
            invalid => return Err(format!("Invalid `QueryType`: {invalid}")),
        })
    }
}

impl fmt::Display for QueryType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            QueryType::Read => write!(f, "Read"),
            QueryType::Write => write!(f, "Write"),
            QueryType::Schema => write!(f, "Schema"),
        }
    }
}

impl Into<server::service::QueryType> for QueryType {
    fn into(self) -> server::service::QueryType {
        match self {
            QueryType::Read => server::service::QueryType::Read,
            QueryType::Write => server::service::QueryType::Write,
            QueryType::Schema => server::service::QueryType::Schema,
        }
    }
}

#[derive(Debug, Parameter)]
#[param(
    name = "concept_kind",
    regex = "(concept|variable|type|instance|entity type|relation type|attribute type|role type|entity|relation|attribute|value)"
)]
pub(crate) enum ConceptKind {
    Concept,
    Type,
    Instance,
    EntityType,
    RelationType,
    AttributeType,
    RoleType,
    Entity,
    Relation,
    Attribute,
    Value,
}

impl ConceptKind {
    pub(crate) fn matches_concept(&self, concept: &ConceptResponse) -> bool {
        match self {
            ConceptKind::Concept => true,
            ConceptKind::Type => match concept {
                ConceptResponse::EntityType(_)
                | ConceptResponse::RelationType(_)
                | ConceptResponse::AttributeType(_)
                | ConceptResponse::RoleType(_) => true,
                _ => false,
            },
            ConceptKind::Instance => match concept {
                ConceptResponse::Entity(_) | ConceptResponse::Relation(_) | ConceptResponse::Attribute(_) => true,
                _ => false,
            },
            ConceptKind::EntityType => matches!(concept, ConceptResponse::EntityType(_)),
            ConceptKind::RelationType => matches!(concept, ConceptResponse::RelationType(_)),
            ConceptKind::AttributeType => matches!(concept, ConceptResponse::AttributeType(_)),
            ConceptKind::RoleType => matches!(concept, ConceptResponse::RoleType(_)),
            ConceptKind::Entity => matches!(concept, ConceptResponse::Entity(_)),
            ConceptKind::Relation => matches!(concept, ConceptResponse::Relation(_)),
            ConceptKind::Attribute => matches!(concept, ConceptResponse::Attribute(_)),
            ConceptKind::Value => matches!(concept, ConceptResponse::Value(_)),
        }
    }
}

impl FromStr for ConceptKind {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(match s {
            "concept" | "variable" => Self::Concept,
            "type" => Self::Type,
            "instance" => Self::Instance,
            "entity type" => Self::EntityType,
            "relation type" => Self::RelationType,
            "attribute type" => Self::AttributeType,
            "role type" => Self::RoleType,
            "entity" => Self::Entity,
            "relation" => Self::Relation,
            "attribute" => Self::Attribute,
            "value" => Self::Value,
            invalid => return Err(format!("Invalid `ConceptKind`: {invalid}")),
        })
    }
}

impl fmt::Display for ConceptKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Concept => write!(f, "Concept"),
            Self::Type => write!(f, "Type"),
            Self::Instance => write!(f, "Instance"),
            Self::EntityType => write!(f, "EntityType"),
            Self::RelationType => write!(f, "RelationType"),
            Self::AttributeType => write!(f, "AttributeType"),
            Self::RoleType => write!(f, "RoleType"),
            Self::Entity => write!(f, "Entity"),
            Self::Relation => write!(f, "Relation"),
            Self::Attribute => write!(f, "Attribute"),
            Self::Value => write!(f, "Value"),
        }
    }
}

#[derive(Debug, Clone, Copy, Parameter)]
#[param(name = "with_commit", regex = "(| with commit)")]
pub(crate) enum WithCommit {
    False,
    True,
}

impl WithCommit {
    pub fn to_bool(&self) -> bool {
        match self {
            WithCommit::False => false,
            WithCommit::True => true,
        }
    }
}

impl FromStr for WithCommit {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(match s {
            "" => Self::False,
            " with commit" => Self::True,
            invalid => return Err(format!("Invalid `WithCommit`: {invalid}")),
        })
    }
}

impl fmt::Display for WithCommit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WithCommit::False => write!(f, ""),
            WithCommit::True => write!(f, "with commit"),
        }
    }
}

#[derive(Debug, Clone, Copy, Parameter)]
#[param(name = "token_mode", regex = "(|with a wrong token, )")]
pub(crate) enum TokenMode {
    Saved,
    Wrong,
}

impl FromStr for TokenMode {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(match s {
            "" => Self::Saved,
            "with a wrong token, " => Self::Wrong,
            invalid => return Err(format!("Invalid `TokenMode`: {invalid}")),
        })
    }
}

impl fmt::Display for TokenMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TokenMode::Saved => write!(f, "with a saved token"),
            TokenMode::Wrong => write!(f, "with a wrong token"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Parameter)]
#[param(name = "variable_list", regex = r"(\$[a-zA-Z0-9\-_]+(, \$[a-zA-Z0-9\-_]+)*)")]
pub struct VariableList(pub Vec<String>);

impl FromStr for VariableList {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self(s.split(",").map(|s| s.replace("$", "").replace(" ", "")).collect()))
    }
}

/// Parses a permission string of the form `manage-users`, `manage-databases`, `manage-permissions`,
/// or `<permission>:<database>` (e.g. `transaction-read:mydb`).
#[derive(Debug, Clone, Parameter)]
#[param(name = "permission", regex = r"[a-z0-9_\-\:]+")]
pub struct BDDPermission(pub PermissionPayload);

impl FromStr for BDDPermission {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let payload = match s.split_once(':') {
            None => match s {
                "super-admin" => PermissionPayload::SuperAdmin,
                "ce-admin" => PermissionPayload::CeAdmin,
                "manage-users" => PermissionPayload::ManageUsers,
                "manage-databases" => PermissionPayload::ManageDatabases,
                "manage-permissions" => PermissionPayload::ManagePermissions,
                other => return Err(format!("Unknown server permission: {other}")),
            },
            Some((kind, database)) => {
                let database = database.to_owned();
                match kind {
                    "transaction-read" => PermissionPayload::TxRead { database },
                    "transaction-write" => PermissionPayload::TxWrite { database },
                    "transaction-schema" => PermissionPayload::TxSchema { database },
                    "manage-roles" => PermissionPayload::ManageRoles { database },
                    other => return Err(format!("Unknown database permission: {other}")),
                }
            }
        };
        Ok(Self(payload))
    }
}

#[derive(Debug, Clone, PartialEq, Parameter)]
#[param(name = "with_given", regex = "(| with given rows)")]
pub enum WithGiven {
    False,
    True,
}

impl FromStr for WithGiven {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(match s {
            " with given rows" => Self::True,
            "" => Self::False,
            invalid => return Err(format!("Invalid `WithGiven`: {invalid}")),
        })
    }
}
