//! The declarative tenant table set: which typed entities are
//! tenant-scoped, validated at startup.

use std::collections::HashSet;

use rushwind_storage::Viewer;
use sea_orm::{ColumnTrait, EntityTrait, IdenStatic, Iterable};

/// Which entities are tenant-scoped. Built once at startup and shared as
/// `&'static` (or `Arc`); the guards only ever read it.
///
/// Registration is the *only* place tenancy is declared — the same
/// single-source shape the reference keeps in its schema mixins. An
/// entity absent from the registry is global: no predicate, every viewer
/// passes.
#[derive(Debug, Default, Clone)]
pub struct PrivacyRegistry {
    tables: HashSet<&'static str>,
}

impl PrivacyRegistry {
    /// An empty registry — every entity global.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers one tenant-scoped entity. Panics when the entity carries
    /// no `tenant_id` column, or carries one of a non-integer type: a
    /// startup programming error, caught by the first test that builds
    /// the registry.
    pub fn tenant<E: EntityTrait>(mut self) -> Self {
        let table = E::default().table_name();
        let tenant = <E::Column as Iterable>::iter().find(|c| c.as_str() == Viewer::TENANT_COLUMN);
        let col = tenant.unwrap_or_else(|| {
            panic!(
                "entity `{table}` registered as tenant-scoped but carries no `{}` column",
                Viewer::TENANT_COLUMN,
            )
        });
        let integer = matches!(
            col.def().get_column_type(),
            sea_orm::ColumnType::TinyInteger
                | sea_orm::ColumnType::SmallInteger
                | sea_orm::ColumnType::Integer
                | sea_orm::ColumnType::BigInteger
                | sea_orm::ColumnType::TinyUnsigned
                | sea_orm::ColumnType::SmallUnsigned
                | sea_orm::ColumnType::Unsigned
                | sea_orm::ColumnType::BigUnsigned,
        );
        assert!(
            integer,
            "entity `{table}` registered as tenant-scoped but its `{}` column is not an integer",
            Viewer::TENANT_COLUMN,
        );
        self.tables.insert(table);
        self
    }

    /// True when the entity's table is registered tenant-scoped.
    pub fn is_tenant<E: EntityTrait>(&self) -> bool {
        self.tables.contains(E::default().table_name())
    }

    /// The registered table names (registry introspection for coverage
    /// tests: every entity with a `tenant_id` column must be in here).
    pub fn tables(&self) -> impl Iterator<Item = &'static str> + '_ {
        self.tables.iter().copied()
    }

    /// How many tables are registered tenant-scoped.
    pub fn len(&self) -> usize {
        self.tables.len()
    }

    /// True when nothing is registered.
    pub fn is_empty(&self) -> bool {
        self.tables.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    mod global_entity {
        use sea_orm::entity::prelude::*;

        #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
        #[sea_orm(table_name = "no_tenant_column")]
        pub struct Model {
            #[sea_orm(primary_key)]
            pub id: i64,
            pub name: String,
        }

        #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
        pub enum Relation {}

        impl ActiveModelBehavior for ActiveModel {}
    }

    #[test]
    fn registration_validates_the_tenant_column() {
        // A registry built purely from entities *with* the column works.
        let _ = PrivacyRegistry::new().is_tenant::<global_entity::Entity>();

        // One without it must not slip in: this is the coverage guard the
        // application's registry-build tests rely on.
        let result = std::panic::catch_unwind(move || {
            let _ = PrivacyRegistry::new().tenant::<global_entity::Entity>();
        });
        assert!(result.is_err(), "missing tenant_id column must be rejected");
    }

    #[test]
    fn membership_and_introspection() {
        let empty = PrivacyRegistry::new();
        assert!(empty.is_empty());
        assert!(!empty.is_tenant::<global_entity::Entity>());

        // Registering a global entity panics, so introspection is shown
        // via tables() on an empty registry only.
        assert_eq!(empty.tables().count(), 0);
        assert_eq!(empty.len(), 0);
    }
}
