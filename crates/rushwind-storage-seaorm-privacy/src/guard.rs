//! The query guards: resolve the viewer's tenancy against the registry,
//! then hand back a standard SeaORM statement builder with the tenant
//! predicate already conjoined (or an error — never a naked statement).
//!
//! The builders are synchronous and IO-free; the async conveniences
//! ([`insert_guarded`], [`ensure_visible`]) wrap exactly one execution so
//! the caller keeps the usual SeaORM await points and error mapping.

use rushwind_storage::{Tenancy, Viewer};
use sea_orm::{
    ActiveModelBehavior, ActiveModelTrait, ColumnTrait, Condition, ConnectionTrait, DbErr,
    DeleteMany, EntityTrait, IntoActiveModel, QueryFilter, Select, UpdateMany, Value,
};

use crate::registry::PrivacyRegistry;
use crate::{primary_key_column, tenant_column};

/// Why a guard refused to produce a statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PrivacyError {
    /// A registered tenant-scoped table was reached by a viewer with no
    /// tenancy at all. Fail closed: this is a programming error (the
    /// request chain forgot to attach its identity), never an empty
    /// result.
    MissingViewer { table: &'static str },
    /// The addressed row exists but lives outside the viewer's tenancy.
    /// Report exactly like a missing row.
    Invisible,
}

impl std::fmt::Display for PrivacyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MissingViewer { table } => write!(
                f,
                "missing viewer identity: the table `{table}` is tenant-scoped \
                 and the query carries no tenant",
            ),
            Self::Invisible => write!(f, "the row is not visible in this tenancy"),
        }
    }
}

impl std::error::Error for PrivacyError {}

/// The two failure shapes the async conveniences fold together: a guard
/// refusal and the underlying SeaORM execution error.
#[derive(Debug)]
pub enum GuardError {
    Privacy(PrivacyError),
    Db(DbErr),
}

impl From<PrivacyError> for GuardError {
    fn from(e: PrivacyError) -> Self {
        Self::Privacy(e)
    }
}

impl From<DbErr> for GuardError {
    fn from(e: DbErr) -> Self {
        Self::Db(e)
    }
}

impl std::fmt::Display for GuardError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Privacy(e) => e.fmt(f),
            Self::Db(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for GuardError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Privacy(e) => Some(e),
            Self::Db(e) => Some(e),
        }
    }
}

/// The tenant predicate for one entity, or `None` when the statement
/// passes without one: a global table, or a platform/system viewer on
/// any table. A registered table reached by an unidentified viewer is
/// the fail-closed error — this function is the single point every other
/// guard derives from.
pub fn tenant_condition<E: EntityTrait>(
    registry: &PrivacyRegistry,
    viewer: &Viewer,
) -> Result<Option<Condition>, PrivacyError> {
    if !registry.is_tenant::<E>() {
        return Ok(None);
    }
    match viewer.tenancy {
        Tenancy::Unidentified => Err(PrivacyError::MissingViewer {
            table: E::default().table_name(),
        }),
        Tenancy::Platform => Ok(None),
        Tenancy::Tenant(tid) => {
            let Some(col) = tenant_column::<E>() else {
                // Unreachable for registry-validated entities; fail closed
                // rather than invent a pass-through.
                return Err(PrivacyError::MissingViewer {
                    table: E::default().table_name(),
                });
            };
            Ok(Some(Condition::all().add(col.eq(tid))))
        }
    }
}

/// A `SELECT` over the whole table, scoped. Compose further filters with
/// `.filter(...)` (every later filter ANDs) and finish with `.all(db)` /
/// `.one(db)` / `.count(db)` as usual.
pub fn find_all_scoped<E: EntityTrait>(
    registry: &PrivacyRegistry,
    viewer: &Viewer,
) -> Result<Select<E>, PrivacyError> {
    let select = E::find();
    match tenant_condition::<E>(registry, viewer)? {
        Some(cond) => Ok(select.filter(cond)),
        None => Ok(select),
    }
}

/// A `SELECT` restricted by the caller's filter, scoped. The caller's
/// filter and the tenant predicate AND together.
pub fn find_one_scoped<E: EntityTrait>(
    registry: &PrivacyRegistry,
    viewer: &Viewer,
    filter: Condition,
) -> Result<Select<E>, PrivacyError> {
    let select = E::find().filter(filter);
    match tenant_condition::<E>(registry, viewer)? {
        Some(cond) => Ok(select.filter(cond)),
        None => Ok(select),
    }
}

/// A `SELECT` by primary-key address, scoped: a row of another tenant
/// resolves to `Ok(None)` downstream, exactly like an absent row.
pub fn find_by_id_scoped<E: EntityTrait>(
    registry: &PrivacyRegistry,
    viewer: &Viewer,
    id: i64,
) -> Result<Select<E>, PrivacyError> {
    let Some(pk) = primary_key_column::<E>() else {
        return Err(PrivacyError::MissingViewer {
            table: E::default().table_name(),
        });
    };
    find_one_scoped(registry, viewer, Condition::all().add(pk.eq(id)))
}

/// A `DELETE ... WHERE <caller filter>` scoped. The caller's filter and
/// the tenant predicate AND together, so a tenant actor cannot delete
/// outside its tenancy even when the filter names foreign ids.
pub fn delete_many_scoped<E: EntityTrait>(
    registry: &PrivacyRegistry,
    viewer: &Viewer,
    filter: Condition,
) -> Result<DeleteMany<E>, PrivacyError> {
    let cond = match tenant_condition::<E>(registry, viewer)? {
        Some(tenant) => filter.add(tenant),
        None => filter,
    };
    Ok(E::delete_many().filter(cond))
}

/// A `DELETE` by primary-key address, scoped: a foreign-tenant id
/// affects zero rows.
pub fn delete_by_id_scoped<E: EntityTrait>(
    registry: &PrivacyRegistry,
    viewer: &Viewer,
    id: i64,
) -> Result<DeleteMany<E>, PrivacyError> {
    let Some(pk) = primary_key_column::<E>() else {
        return Err(PrivacyError::MissingViewer {
            table: E::default().table_name(),
        });
    };
    delete_many_scoped(registry, viewer, Condition::all().add(pk.eq(id)))
}

/// An `UPDATE ... WHERE <caller filter>` scoped. The caller adds the
/// column expressions (`UpdateMany::col_expr` family) and executes.
pub fn update_many_scoped<E: EntityTrait>(
    registry: &PrivacyRegistry,
    viewer: &Viewer,
    filter: Condition,
) -> Result<UpdateMany<E>, PrivacyError> {
    let cond = match tenant_condition::<E>(registry, viewer)? {
        Some(tenant) => filter.add(tenant),
        None => filter,
    };
    Ok(E::update_many().filter(cond))
}

/// The tenant value a create must carry for this viewer:
///
/// * global table, or platform/system viewer — `None`: whatever the
///   payload set stands (the platform addresses tenants explicitly);
/// * tenant viewer — `Some(Value)`: the forced stamp, overriding any
///   payload value (a tenant actor cannot create into another tenant by
///   writing the column itself);
/// * no tenancy on a tenant-scoped table — the fail-closed error.
///
/// For call sites that assemble the `ActiveModel` inline and set the
/// one field themselves; [`stamp`] does the same on a whole model.
pub fn stamp_value<E: EntityTrait>(
    registry: &PrivacyRegistry,
    viewer: &Viewer,
) -> Result<Option<Value>, PrivacyError> {
    if !registry.is_tenant::<E>() {
        return Ok(None);
    }
    match viewer.tenancy {
        Tenancy::Unidentified => Err(PrivacyError::MissingViewer {
            table: E::default().table_name(),
        }),
        Tenancy::Platform => Ok(None),
        Tenancy::Tenant(tid) => Ok(Some(tid.into())),
    }
}

/// Force-stamps a create model in place: a tenant viewer's tenant id
/// overrides whatever the payload carried; a platform/system viewer
/// leaves the payload's explicit value untouched; an unidentified viewer
/// on a tenant-scoped table is the fail-closed error. Global tables pass
/// through untouched.
pub fn stamp<E, A>(
    registry: &PrivacyRegistry,
    viewer: &Viewer,
    model: &mut A,
) -> Result<(), PrivacyError>
where
    E: EntityTrait,
    A: ActiveModelTrait<Entity = E>,
{
    let Some(value) = stamp_value::<E>(registry, viewer)? else {
        return Ok(());
    };
    let Some(col) = tenant_column::<E>() else {
        return Err(PrivacyError::MissingViewer {
            table: E::default().table_name(),
        });
    };
    // The registry validated the column as an integer, so the integer
    // stamp always sets cleanly; a mismatch would mean the registry was
    // bypassed, and a loud panic beats a silent unstamp.
    model
        .try_set(col, value)
        .expect("registry-validated integer tenant column accepts an integer stamp");
    Ok(())
}

/// Stamps and inserts in one call: the create face of the guard. Runs
/// inside whatever connection/transaction is passed — batching callers
/// keep their own atomicity.
pub async fn insert_guarded<E, A, C>(
    registry: &PrivacyRegistry,
    viewer: &Viewer,
    db: &C,
    mut model: A,
) -> Result<E::Model, GuardError>
where
    E: EntityTrait,
    E::Model: IntoActiveModel<A>,
    A: ActiveModelTrait<Entity = E> + ActiveModelBehavior + Send,
    C: ConnectionTrait,
{
    stamp::<E, A>(registry, viewer, &mut model).map_err(GuardError::Privacy)?;
    Ok(model.insert(db).await?)
}

/// The visibility pre-check for the fetch-then-`ActiveModel::update`
/// write shape: the row by primary-key address, scoped. `None` — absent
/// *or* another tenant's row — is [`PrivacyError::Invisible`], reported
/// exactly like a missing row.
pub async fn ensure_visible<E: EntityTrait, C: ConnectionTrait>(
    registry: &PrivacyRegistry,
    viewer: &Viewer,
    db: &C,
    id: i64,
) -> Result<E::Model, GuardError> {
    let select = find_by_id_scoped::<E>(registry, viewer, id).map_err(GuardError::Privacy)?;
    select
        .one(db)
        .await?
        .ok_or(GuardError::Privacy(PrivacyError::Invisible))
}
