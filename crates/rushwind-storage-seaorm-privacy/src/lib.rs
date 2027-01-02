//! Typed-entity tenant privacy for SeaORM — the enforcement layer every
//! repository *should* be able to forget it has.
//!
//! The reference backend enforces tenancy inside its typed ORM: a schema
//! mixin attaches a privacy policy to every tenant-scoped entity, and the
//! generated client evaluates that policy on **every** query and mutation —
//! a missing viewer is an error, never a silently dropped predicate. This
//! crate is that counterpart for typed SeaORM access:
//!
//! 1. **Declare** — a [`PrivacyRegistry`] names the tenant-scoped entities
//!    at startup (`PrivacyRegistry::new().tenant::<E>()`). An entity not in
//!    the registry is global: every viewer passes, no predicate applies.
//!    Registration validates the entity actually carries the conventional
//!    `tenant_id` column.
//! 2. **Guard** — the builder functions here resolve the viewer's
//!    [`Tenancy`] against the registry before producing the SeaORM query:
//!
//!    | viewer tenancy          | global table | tenant-scoped table |
//!    |-------------------------|--------------|---------------------|
//!    | [`Tenancy::Unidentified`] | passes (no axis applies) | **[`PrivacyError::MissingViewer`]** — fail closed |
//!    | [`Tenancy::Platform`]     | passes | passes |
//!    | [`Tenancy::Tenant(id)`]   | passes | every statement conjoins `tenant_id = id`; creates are force-stamped |
//!
//! 3. **Compose** — the guards are plain builders over the standard
//!    SeaORM faces ([`Select`], [`DeleteMany`], [`UpdateMany`]), generic
//!    over [`ConnectionTrait`] so the same call works on a connection pool
//!    or inside a transaction. Listing envelopes, cursors, soft-delete
//!    filters and the rest stay the caller's business — only the tenant
//!    axis is taken away from application code.
//!
//! Rows outside the viewer's tenancy are reported exactly like missing
//! rows ([`PrivacyError::Invisible`]), the same shape the storage
//! contract uses. A viewer with no tenancy on a tenant-scoped table is a
//! programming error, not an authorization failure — hence the hard
//! error instead of an empty result.

use rushwind_storage::Viewer;
use sea_orm::{EntityTrait, IdenStatic, Iterable, PrimaryKeyToColumn};

pub mod guard;
pub mod registry;

pub use guard::{
    delete_by_id_scoped, delete_many_scoped, ensure_visible, find_all_scoped, find_by_id_scoped,
    find_one_scoped, insert_guarded, stamp, stamp_value, tenant_condition, update_many_scoped,
    GuardError, PrivacyError,
};
pub use registry::PrivacyRegistry;

/// The entity's conventional tenant column, when the entity carries one.
/// The registry refuses to register an entity without it, so every
/// registered table resolves this to `Some`.
pub(crate) fn tenant_column<E: EntityTrait>() -> Option<E::Column> {
    <E::Column as Iterable>::iter().find(|c| c.as_str() == Viewer::TENANT_COLUMN)
}

/// The entity's single integer primary-key column. The typed repositories
/// this crate guards are single-`id` tables; a composite primary key has
/// no single `i64` address to scope by and is rejected here.
pub(crate) fn primary_key_column<E: EntityTrait>() -> Option<E::Column> {
    let mut pks = E::PrimaryKey::iter().map(|pk| pk.into_column());
    let pk = pks.next()?;
    debug_assert!(pks.next().is_none(), "single primary key expected");
    Some(pk)
}
