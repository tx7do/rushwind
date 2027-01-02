//! The typed privacy guards' behavioral suite: fail-closed, predicate
//! conjoin on every read/mutation face, create force-stamping, platform
//! pass-through, transactional composition, and the global-table
//! pass-through — all on an in-memory SQLite, no live backend needed.

use sea_orm::sea_query::Expr;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, Database, DatabaseConnection, EntityTrait,
    PaginatorTrait, Set, TransactionTrait,
};

use rushwind_storage::{Tenancy, Viewer};
use rushwind_storage_seaorm_privacy::{
    delete_by_id_scoped, ensure_visible, find_all_scoped, find_by_id_scoped, find_one_scoped,
    insert_guarded, stamp, stamp_value, tenant_condition, update_many_scoped, PrivacyError,
    PrivacyRegistry,
};

mod tasks {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "guard_tasks")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i64,
        pub tenant_id: Option<i64>,
        pub name: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

mod widgets {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "guard_widgets")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i64,
        pub name: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

fn tenant_registry() -> PrivacyRegistry {
    PrivacyRegistry::new().tenant::<tasks::Entity>()
}

/// A fresh ActiveModel with every column unset (the trait method
/// disambiguates from `std::default::Default`).
fn fresh<E: EntityTrait>() -> E::ActiveModel
where
    E::ActiveModel: ActiveModelTrait<Entity = E>,
{
    ActiveModelTrait::default()
}

async fn db() -> DatabaseConnection {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    let backend = db.get_database_backend();
    let schema = sea_orm::Schema::new(backend);
    for table in [
        schema.create_table_from_entity(tasks::Entity),
        schema.create_table_from_entity(widgets::Entity),
    ] {
        db.execute_raw(backend.build(&table)).await.unwrap();
    }
    db
}

/// Two rows: one in tenant 1, one in tenant 2 — inserted by the system
/// viewer (the background-job shape).
async fn seed(db: &DatabaseConnection) -> (i64, i64) {
    let reg = tenant_registry();
    let system = Viewer::system();
    let row = |name: &str, tid: i64| {
        let mut model = fresh::<tasks::Entity>();
        model.name = Set(name.to_string());
        model.tenant_id = Set(Some(tid));
        model
    };
    let first = insert_guarded::<tasks::Entity, _, _>(&reg, &system, db, row("first", 1))
        .await
        .unwrap();
    let second = insert_guarded::<tasks::Entity, _, _>(&reg, &system, db, row("second", 2))
        .await
        .unwrap();
    (first.id, second.id)
}

#[tokio::test]
async fn tenant_predicate_scopes_every_read() {
    let db = db().await;
    let (first, second) = seed(&db).await;
    let reg = tenant_registry();
    let tenant_one = Viewer::tenant(1);

    let rows = find_all_scoped::<tasks::Entity>(&reg, &tenant_one)
        .unwrap()
        .all(&db)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].id, first);

    assert!(
        find_by_id_scoped::<tasks::Entity>(&reg, &tenant_one, second)
            .unwrap()
            .one(&db)
            .await
            .unwrap()
            .is_none(),
        "another tenant's row reads as absent",
    );
    let scoped = find_one_scoped::<tasks::Entity>(
        &reg,
        &tenant_one,
        sea_orm::Condition::all().add(tasks::Column::Name.eq("second")),
    )
    .unwrap()
    .one(&db)
    .await
    .unwrap();
    assert!(scoped.is_none());

    let count = find_all_scoped::<tasks::Entity>(&reg, &tenant_one)
        .unwrap()
        .count(&db)
        .await
        .unwrap();
    assert_eq!(count, 1);
}

#[tokio::test]
async fn missing_viewer_fails_closed_on_tenant_tables() {
    let db = db().await;
    seed(&db).await;
    let reg = tenant_registry();
    let unidentified = Viewer::default();

    let err = tenant_condition::<tasks::Entity>(&reg, &unidentified).unwrap_err();
    assert!(
        matches!(err, PrivacyError::MissingViewer { table } if table == "guard_tasks"),
        "the fail-closed error names the table",
    );
    assert!(find_all_scoped::<tasks::Entity>(&reg, &unidentified).is_err());
    assert!(find_by_id_scoped::<tasks::Entity>(&reg, &unidentified, 1).is_err());
    assert!(delete_by_id_scoped::<tasks::Entity>(&reg, &unidentified, 1).is_err(),);
    assert!(
        update_many_scoped::<tasks::Entity>(&reg, &unidentified, sea_orm::Condition::all(),)
            .is_err()
    );
    assert!(stamp_value::<tasks::Entity>(&reg, &unidentified).is_err());
    let mut model = fresh::<tasks::Entity>();
    assert!(stamp::<tasks::Entity, _>(&reg, &unidentified, &mut model).is_err());
    let err = ensure_visible::<tasks::Entity, _>(&reg, &unidentified, &db, 1)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        rushwind_storage_seaorm_privacy::GuardError::Privacy(PrivacyError::MissingViewer { .. })
    ));
}

#[tokio::test]
async fn platform_and_system_viewers_pass() {
    let db = db().await;
    seed(&db).await;
    let reg = tenant_registry();
    for viewer in [Viewer::system(), Viewer::all()] {
        let rows = find_all_scoped::<tasks::Entity>(&reg, &viewer)
            .unwrap()
            .all(&db)
            .await
            .unwrap();
        assert_eq!(rows.len(), 2, "platform/system sees every tenant");
        assert_eq!(viewer.tenancy, Tenancy::Platform);
    }
}

#[tokio::test]
async fn create_force_stamp_overrides_the_payload() {
    let db = db().await;
    let reg = tenant_registry();
    let tenant_seven = Viewer::tenant(7);

    let mut model = fresh::<tasks::Entity>();
    model.name = Set("stamped".to_string());
    model.tenant_id = Set(Some(99));
    stamp::<tasks::Entity, _>(&reg, &tenant_seven, &mut model).unwrap();
    assert_eq!(
        model.tenant_id,
        Set(Some(7)),
        "the payload cannot cross tenants"
    );

    let row = insert_guarded::<tasks::Entity, _, _>(&reg, &tenant_seven, &db, model)
        .await
        .unwrap();
    assert_eq!(row.tenant_id, Some(7));
}

#[tokio::test]
async fn platform_create_respects_the_explicit_value() {
    let reg = tenant_registry();
    let platform = Viewer::all();

    let mut addressed = fresh::<tasks::Entity>();
    addressed.name = Set("addressed".to_string());
    addressed.tenant_id = Set(Some(3));
    stamp::<tasks::Entity, _>(&reg, &platform, &mut addressed).unwrap();
    assert_eq!(
        addressed.tenant_id,
        Set(Some(3)),
        "the platform addresses tenants explicitly"
    );

    let mut unstamped = fresh::<tasks::Entity>();
    unstamped.name = Set("unstamped".to_string());
    stamp::<tasks::Entity, _>(&reg, &platform, &mut unstamped).unwrap();
    assert_eq!(unstamped.tenant_id, sea_orm::ActiveValue::NotSet);
}

#[tokio::test]
async fn cross_tenant_delete_affects_nothing() {
    let db = db().await;
    let (first, second) = seed(&db).await;
    let reg = tenant_registry();
    let tenant_one = Viewer::tenant(1);

    let res = delete_by_id_scoped::<tasks::Entity>(&reg, &tenant_one, second)
        .unwrap()
        .exec(&db)
        .await
        .unwrap();
    assert_eq!(res.rows_affected, 0, "another tenant's row is undeletable");

    let res = delete_by_id_scoped::<tasks::Entity>(&reg, &tenant_one, first)
        .unwrap()
        .exec(&db)
        .await
        .unwrap();
    assert_eq!(res.rows_affected, 1);
}

#[tokio::test]
async fn update_many_scoped_conjoins_the_tenant_predicate() {
    let db = db().await;
    seed(&db).await;
    let reg = tenant_registry();
    let tenant_one = Viewer::tenant(1);

    let res = update_many_scoped::<tasks::Entity>(&reg, &tenant_one, sea_orm::Condition::all())
        .unwrap()
        .col_expr(tasks::Column::Name, Expr::value("renamed"))
        .exec(&db)
        .await
        .unwrap();
    assert_eq!(res.rows_affected, 1, "only the viewer's tenant updates");

    let rows = find_all_scoped::<tasks::Entity>(&reg, &Viewer::system())
        .unwrap()
        .all(&db)
        .await
        .unwrap();
    let renamed: Vec<_> = rows.iter().filter(|r| r.name == "renamed").collect();
    assert_eq!(renamed.len(), 1);
    assert_eq!(renamed[0].tenant_id, Some(1));
}

#[tokio::test]
async fn ensure_visible_reports_cross_tenant_like_missing() {
    let db = db().await;
    let (first, second) = seed(&db).await;
    let reg = tenant_registry();
    let tenant_one = Viewer::tenant(1);

    let row = ensure_visible::<tasks::Entity, _>(&reg, &tenant_one, &db, first)
        .await
        .unwrap();
    assert_eq!(row.id, first);

    let err = ensure_visible::<tasks::Entity, _>(&reg, &tenant_one, &db, second)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        rushwind_storage_seaorm_privacy::GuardError::Privacy(PrivacyError::Invisible),
    ));
}

#[tokio::test]
async fn guards_run_inside_transactions() {
    let db = db().await;
    let reg = tenant_registry();
    let tenant_one = Viewer::tenant(1);

    let txn = db.begin().await.unwrap();
    let mut model = fresh::<tasks::Entity>();
    model.name = Set("in-txn".to_string());
    insert_guarded::<tasks::Entity, _, _>(&reg, &tenant_one, &txn, model)
        .await
        .unwrap();
    txn.commit().await.unwrap();

    let count = find_all_scoped::<tasks::Entity>(&reg, &tenant_one)
        .unwrap()
        .count(&db)
        .await
        .unwrap();
    assert_eq!(count, 1);

    let txn = db.begin().await.unwrap();
    let mut model = fresh::<tasks::Entity>();
    model.name = Set("rolled-back".to_string());
    insert_guarded::<tasks::Entity, _, _>(&reg, &tenant_one, &txn, model)
        .await
        .unwrap();
    txn.rollback().await.unwrap();

    let count = find_all_scoped::<tasks::Entity>(&reg, &tenant_one)
        .unwrap()
        .count(&db)
        .await
        .unwrap();
    assert_eq!(count, 1, "the rolled-back create is gone");
}

#[tokio::test]
async fn global_tables_pass_any_viewer() {
    let db = db().await;

    let reg = tenant_registry();
    let unidentified = Viewer::default();
    let mut model = fresh::<widgets::Entity>();
    model.name = Set("global".to_string());
    model.insert(&db).await.unwrap();

    let rows = find_all_scoped::<widgets::Entity>(&reg, &unidentified)
        .unwrap()
        .all(&db)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1, "no tenancy axis applies to a global table");
    assert!(tenant_condition::<widgets::Entity>(&reg, &unidentified)
        .unwrap()
        .is_none(),);
}

#[tokio::test]
async fn absent_primary_key_reads_as_none() {
    let db = db().await;
    seed(&db).await;
    let reg = tenant_registry();
    let row = find_by_id_scoped::<tasks::Entity>(&reg, &Viewer::system(), 999)
        .unwrap()
        .one(&db)
        .await
        .unwrap();
    assert!(row.is_none());
}
