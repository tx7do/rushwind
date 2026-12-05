//! Noop engine for the Rust authorization contract.
//!
//! [`is_authorized`](NoopAuthz::is_authorized) returns `true` for
//! everything; the list filters return the **empty list** —
//! deliberately asymmetric: the boolean says "no objection"
//! while the filters volunteer nothing.
//!
//! A permit-all engine is a placeholder, not a policy: mount it where
//! authorization is deferred, and remember that list endpoints backed
//! by it render empty until a real engine takes over.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

use rushwind_authz::{
    Action, AuthzError, Engine, Pairs, PolicyMap, Project, Projects, Resource, RoleMap, Subject,
    Subjects,
};

/// The allow-everything authorization engine.
pub struct NoopAuthz;

impl NoopAuthz {
    /// Creates the engine.
    pub fn new() -> Self {
        Self
    }
}

impl Default for NoopAuthz {
    fn default() -> Self {
        Self::new()
    }
}

impl Engine for NoopAuthz {
    fn name(&self) -> String {
        "noop".to_string()
    }

    fn is_authorized(
        &self,
        _subject: Subject,
        _action: Action,
        _resource: Resource,
        _project: Project,
    ) -> Result<bool, AuthzError> {
        Ok(true)
    }

    /// Everything is allowed, so every project survives the filter —
    /// the input comes back untouched.
    fn projects_authorized(
        &self,
        _subjects: Subjects,
        _action: Action,
        _resource: Resource,
        projects: Projects,
    ) -> Result<Projects, AuthzError> {
        Ok(projects)
    }

    /// Same shape as [`projects_authorized`](Self::projects_authorized):
    /// every pair survives.
    fn filter_authorized_pairs(
        &self,
        _subjects: Subjects,
        pairs: Pairs,
    ) -> Result<Pairs, AuthzError> {
        Ok(pairs)
    }

    /// No input to echo and no project axis to enumerate, so the
    /// answer stays empty — the same shape the ACL and RBAC engines
    /// give.
    fn filter_authorized_projects(&self, _subjects: Subjects) -> Result<Projects, AuthzError> {
        Ok(vec![])
    }

    fn set_policies(&self, _policies: PolicyMap, _roles: RoleMap) -> Result<(), AuthzError> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rushwind_authz::{Action, Pair, Project, Resource, Subject};

    #[test]
    fn the_engine_name_is_noop() {
        let engine: Box<dyn Engine> = Box::new(NoopAuthz::new());
        assert_eq!(engine.name(), "noop");
    }

    #[test]
    fn every_check_passes() {
        let engine = NoopAuthz::new();
        assert!(engine
            .is_authorized(
                Subject::from("anyone"),
                Action::from("anything"),
                Resource::from("everything"),
                Project::from("")
            )
            .unwrap());
    }

    #[test]
    fn the_filters_pass_everything_through() {
        let engine = NoopAuthz::new();
        let projects: Projects = ["p1", "p2"].iter().map(|p| Project::from(*p)).collect();
        assert_eq!(
            engine
                .projects_authorized(
                    vec![Subject::from("anyone")],
                    Action::from("x"),
                    Resource::from("y"),
                    projects.clone()
                )
                .unwrap()
                .len(),
            2
        );
        let pairs = vec![Pair {
            action: Action::from("x"),
            resource: Resource::from("y"),
        }];
        assert_eq!(
            engine
                .filter_authorized_pairs(vec![Subject::from("anyone")], pairs)
                .unwrap()
                .len(),
            1
        );
        // No input to echo, so the project enumeration stays empty.
        assert!(engine
            .filter_authorized_projects(vec![Subject::from("anyone")])
            .unwrap()
            .is_empty());
    }

    #[test]
    fn policy_installs_are_accepted_and_ignored() {
        let engine = NoopAuthz::new();
        engine
            .set_policies(PolicyMap::new(), RoleMap::new())
            .unwrap();
        assert!(engine
            .is_authorized(
                Subject::from("anyone"),
                Action::from("anything"),
                Resource::from("everything"),
                Project::from("")
            )
            .unwrap());
    }
}
